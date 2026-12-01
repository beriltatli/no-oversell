package bench

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// MaxSendLag marks a repetition during which the generator itself was
// frozen: the laptop slept, or something starved the process. Such a run
// measures the pause, not the system.
const MaxSendLag = time.Second

// A repetition gives up after this many attempts in a row discarded for a
// paused generator, or for a busy host. Noise usually means someone is
// using the machine, which comes and goes; a pause that keeps recurring
// does not.
const (
	maxPausedTries = 3
	maxBusyTries   = 20
)

// Guard decides whether a repetition's latency can be trusted. It waits
// for a quiet host before each attempt, measures the host while the
// attempt runs, and has the attempt repeated if the generator was paused
// or the host was busy.
type Guard struct {
	QuietWait  time.Duration
	AllowNoise bool
	// slept replaces Slept in tests, power replaces ReadPower.
	slept func(start, end time.Time) time.Duration
	power func(context.Context) (PowerState, error)
	free  func() (uint64, error)
}

// Attempt is the host as one kept attempt saw it.
type Attempt struct {
	Before HostNoise `json:"host_noise_before"`
	During HostNoise `json:"host_noise_during"`
	// Slept is how long the host was asleep while the attempt ran.
	Slept time.Duration `json:"host_slept_ns"`
	// Power is the power state at the start of the attempt; an attempt
	// that left mains while it ran is not kept unless AllowBattery is set.
	Power PowerState `json:"power"`
}

// Slept is how long the machine slept between start and end, both read by
// time.Now. Send lag cannot show it: on macOS the monotonic clock stops during
// sleep, so a laptop that slept for fifteen minutes in the middle of a run
// reports no lag at all. The wall clock keeps going, and the difference is the
// sleep.
func Slept(start, end time.Time) time.Duration {
	return end.Round(0).Sub(start.Round(0)) - end.Sub(start)
}

// Keep runs attempts until one can be trusted and returns its number. run
// gets the attempt number and returns the generator's largest send lag.
// discarded holds, by attempt number, why each other attempt was thrown
// away.
func (g Guard) Keep(ctx context.Context, run func(attempt int) (time.Duration, error)) (kept int, a Attempt, discarded map[int]string, err error) {
	discarded = map[int]string{}
	paused, busy := 0, 0
	power := g.power
	if power == nil {
		power = ReadPower
	}
	allowBattery := os.Getenv(AllowBattery) == "1"
	free := g.free
	if free == nil {
		free = func() (uint64, error) { return FreeDisk(".") }
	}
	for attempt := 0; ; attempt++ {
		var before HostNoise
		var err error
		avail, err := free()
		if err != nil {
			return 0, a, discarded, err
		}
		if avail < MinFreeDisk {
			return 0, a, discarded, fmt.Errorf("not measuring with %.1f GiB free on the host, under %d GiB: Docker's disk grows during a run; free space first",
				float64(avail)/(1<<30), MinFreeDisk>>30)
		}
		powerBefore, err := power(ctx)
		if err != nil {
			return 0, a, discarded, err
		}
		if !powerBefore.OnMains() && !allowBattery {
			return 0, a, discarded, fmt.Errorf("not measuring on %q with Low Power Mode %v: plug in and turn Low Power Mode off, or set %s=1 to measure anyway",
				powerBefore.Source, powerBefore.LowPowerMode, AllowBattery)
		}
		if g.AllowNoise {
			before, err = noiseOver(ctx, quietWindow)
		} else if before, err = WaitForQuietHost(ctx, g.QuietWait); err != nil {
			err = fmt.Errorf("%w; close it or pass -allow-noisy-host to measure anyway", err)
		}
		if err != nil {
			return 0, a, discarded, err
		}
		cpuBefore, err := SampleCPUTimes(ctx)
		if err != nil {
			return 0, a, discarded, err
		}
		started := time.Now()
		lag, err := run(attempt)
		if err != nil {
			return 0, a, discarded, err
		}
		cpuAfter, err := SampleCPUTimes(ctx)
		if err != nil {
			return 0, a, discarded, err
		}
		powerAfter, err := power(ctx)
		if err != nil {
			return 0, a, discarded, err
		}
		a = Attempt{Before: before, During: cpuAfter.NoiseSince(cpuBefore, time.Since(started)), Power: powerBefore}
		slept := g.slept
		if slept == nil {
			slept = Slept
		}
		a.Slept = slept(started, time.Now())
		var why string
		switch {
		case a.Slept > MaxSendLag:
			paused++
			why = fmt.Sprintf("host slept %v during the run", a.Slept.Round(time.Second))
		case !powerAfter.OnMains() && !allowBattery:
			paused++
			why = fmt.Sprintf("power changed during the run: %q, Low Power Mode %v", powerAfter.Source, powerAfter.LowPowerMode)
		case lag > MaxSendLag:
			paused++
			why = fmt.Sprintf("generator paused %v (host asleep or starved)", lag.Round(time.Millisecond))
		case a.During.Cores > NoiseLimit && !g.AllowNoise:
			busy++
			why = fmt.Sprintf("host busy during the run: %.2f cores, mostly %s (%.2f cores)",
				a.During.Cores, a.During.Top, a.During.TopCores)
		default:
			return attempt, a, discarded, nil
		}
		discarded[attempt] = why
		if paused == maxPausedTries || busy == maxBusyTries {
			return 0, a, discarded, fmt.Errorf("%d attempts in a row discarded, last: %s", paused+busy, why)
		}
	}
}

// ContainerCPU samples each container's CPU use, in cores, once. It takes
// a second or two, so it is taken in the middle of a run, not around it.
func ContainerCPU(ctx context.Context) (map[string]float64, error) {
	out, err := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}").Output()
	if err != nil {
		return nil, fmt.Errorf("docker stats: %w", err)
	}
	cpu := map[string]float64{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		name, perc, ok := strings.Cut(line, "\t")
		if !ok || !strings.HasPrefix(name, "no-oversell-") {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSuffix(perc, "%"), 64)
		if err != nil {
			return nil, fmt.Errorf("docker stats %q: %w", line, err)
		}
		cpu[strings.TrimSuffix(strings.TrimPrefix(name, "no-oversell-"), "-1")] = v / 100
	}
	return cpu, nil
}

// SampleContainerCPU returns a function for Execute's during argument that
// takes one ContainerCPU sample at offset into the run.
func SampleContainerCPU(offset time.Duration, out *map[string]float64) func(context.Context) error {
	return func(ctx context.Context) error {
		select {
		case <-time.After(offset):
		case <-ctx.Done():
			return ctx.Err()
		}
		cpu, err := ContainerCPU(ctx)
		*out = cpu
		return err
	}
}

// Both runs a and b side by side; either may be nil.
func Both(a, b func(context.Context) error) func(context.Context) error {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return func(ctx context.Context) error {
		errc := make(chan error, 1)
		go func() { errc <- a(ctx) }()
		err := b(ctx)
		if errA := <-errc; errA != nil {
			return errA
		}
		return err
	}
}
