package bench

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// HostNoise is CPU used on the host by processes that are not part of the
// experiment: everything except the Docker VM and this process (the
// generator). The generator shares the machine with the system under test;
// so, it turns out, does everything else the user has open.
type HostNoise struct {
	Cores    float64 `json:"cores"`
	Top      string  `json:"top_process"`
	TopCores float64 `json:"top_process_cores"`
}

// NoiseLimit is the host CPU, outside the experiment, above which a
// latency number is not trusted.
const NoiseLimit = 0.5

// WaitForQuietHost waits up to limit for a window of quietWindow in which
// the host used no more than NoiseLimit outside the experiment, measured the
// same way as during a run.
func WaitForQuietHost(ctx context.Context, limit time.Duration) (HostNoise, error) {
	deadline := time.Now().Add(limit)
	for {
		n, err := noiseOver(ctx, quietWindow)
		if err != nil || n.Cores <= NoiseLimit {
			return n, err
		}
		if time.Now().After(deadline) {
			return n, fmt.Errorf("host stayed busy outside the experiment for %v: %.2f cores, mostly %s (%.2f cores)",
				limit, n.Cores, n.Top, n.TopCores)
		}
	}
}

const quietWindow = 3 * time.Second

func noiseOver(ctx context.Context, d time.Duration) (HostNoise, error) {
	before, err := SampleCPUTimes(ctx)
	if err != nil {
		return HostNoise{}, err
	}
	start := time.Now()
	select {
	case <-time.After(d):
	case <-ctx.Done():
		return HostNoise{}, ctx.Err()
	}
	after, err := SampleCPUTimes(ctx)
	if err != nil {
		return HostNoise{}, err
	}
	return after.NoiseSince(before, time.Since(start)), nil
}

// SampleHostNoise reads ps's decaying CPU average: a single sample, for a
// record of what was running, not for gating a measurement.
func SampleHostNoise(ctx context.Context) (HostNoise, error) {
	var n HostNoise
	err := eachProcess(ctx, "pcpu", func(_ int, comm, value string) error {
		pcpu, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return err
		}
		n.add(comm, pcpu/100)
		return nil
	})
	return n, err
}

// CPUTimes is the cumulative CPU time of each process outside the
// experiment. Two samples bracket a run exactly, where the decaying average
// would blur it into whatever ran before.
type CPUTimes map[int]processTime

type processTime struct {
	comm string
	cpu  time.Duration
}

func SampleCPUTimes(ctx context.Context) (CPUTimes, error) {
	t := CPUTimes{}
	err := eachProcess(ctx, "time", func(pid int, comm, value string) error {
		cpu, err := parseCPUTime(value)
		if err != nil {
			return err
		}
		t[pid] = processTime{comm, cpu}
		return nil
	})
	return t, err
}

// NoiseSince is the CPU used outside the experiment between before and t,
// over wall. A process that exited in between is missed; one that started
// is counted in full.
func (t CPUTimes) NoiseSince(before CPUTimes, wall time.Duration) HostNoise {
	var n HostNoise
	for pid, p := range t {
		used := p.cpu
		if b, ok := before[pid]; ok && b.comm == p.comm {
			used -= b.cpu
		}
		n.add(p.comm, used.Seconds()/wall.Seconds())
	}
	return n
}

func (n *HostNoise) add(comm string, cores float64) {
	n.Cores += cores
	if cores > n.TopCores {
		n.Top, n.TopCores = filepath.Base(comm), cores
	}
}

// eachProcess calls f for every process outside the experiment: not the
// Docker VM, not Docker's port forwarder (every request to a container
// passes through it, so it works in proportion to the load), not the docker
// CLI the harness runs to sample containers, not this process or the one
// that started it, and not ps itself.
func eachProcess(ctx context.Context, column string, f func(pid int, comm, value string) error) error {
	out, err := exec.CommandContext(ctx, "ps", "-Ao", "pid=,"+column+"=,comm=").Output()
	if err != nil {
		return err
	}
	self, parent := os.Getpid(), os.Getppid()
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil {
			return fmt.Errorf("ps line %q: %w", line, err)
		}
		comm := strings.Join(fields[2:], " ")
		name := filepath.Base(comm)
		if pid == self || pid == parent || name == "ps" || name == "docker" || name == "com.docker.backend" ||
			strings.Contains(comm, "com.apple.Virtualization.VirtualMachine") {
			continue
		}
		if err := f(pid, comm, fields[1]); err != nil {
			return fmt.Errorf("ps line %q: %w", line, err)
		}
	}
	return nil
}

// parseCPUTime reads ps's TIME column: [hours:]minutes:seconds.hundredths,
// with minutes unbounded when hours are absent.
func parseCPUTime(s string) (time.Duration, error) {
	var total float64
	for _, part := range strings.Split(s, ":") {
		v, err := strconv.ParseFloat(part, 64)
		if err != nil {
			return 0, fmt.Errorf("cpu time %q: %w", s, err)
		}
		total = total*60 + v
	}
	return time.Duration(total * float64(time.Second)), nil
}

// AllowBattery, set to 1, lets a measurement run on battery or in Low
// Power Mode. Without it the guard refuses: every Phase 4-6 run before
// this check started on battery, and on battery the knees cannot be told
// apart from what the power source did to the CPU.
const AllowBattery = "ALLOW_BATTERY"

// PowerState is what the machine draws from and whether Low Power Mode,
// which caps CPU frequency on Apple silicon, is on.
type PowerState struct {
	Source       string `json:"source"`
	LowPowerMode bool   `json:"low_power_mode"`
}

// OnMains reports whether a measurement taken now is one on mains power at
// full speed.
func (p PowerState) OnMains() bool {
	return strings.Contains(p.Source, "AC Power") && !p.LowPowerMode
}

// ReadPower asks pmset for the power source and the Low Power Mode setting.
func ReadPower(ctx context.Context) (PowerState, error) {
	batt, err := exec.CommandContext(ctx, "pmset", "-g", "batt").Output()
	if err != nil {
		return PowerState{}, fmt.Errorf("pmset -g batt: %w", err)
	}
	settings, err := exec.CommandContext(ctx, "pmset", "-g").Output()
	if err != nil {
		return PowerState{}, fmt.Errorf("pmset -g: %w", err)
	}
	return parsePower(string(batt), string(settings)), nil
}

// parsePower reads pmset's output: the first line of `pmset -g batt` names
// the source, and `pmset -g` lists lowpowermode among the live settings.
func parsePower(batt, settings string) PowerState {
	source, _, _ := strings.Cut(strings.TrimSpace(batt), "\n")
	p := PowerState{Source: source}
	for _, line := range strings.Split(settings, "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && f[0] == "lowpowermode" {
			p.LowPowerMode = f[1] != "0"
		}
	}
	return p
}

// MinFreeDisk is the free space on the host below which a measurement does
// not start. Docker's disk grows on the host as Redpanda and Postgres
// write, and on 2026-12-01 a full disk stopped the Go compiler and Docker
// mid-session.
const MinFreeDisk = 5 << 30

// FreeDisk is the space available to this user on the volume holding dir.
func FreeDisk(dir string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("statfs %s: %w", dir, err)
	}
	return st.Bavail * uint64(st.Bsize), nil
}
