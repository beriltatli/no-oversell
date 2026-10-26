// Package history defines the operation history that the load generator
// records and the checker reads. Each operation is an invoke event followed
// by at most one completion, as in Jepsen (refs/04_kingsbury_alvaro_2020_elle.pdf §4.2.1).
package history

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"
)

type Type string

const (
	Invoke Type = "invoke"
	OK     Type = "ok"
	Fail   Type = "fail"
	// Unknown means the client cannot tell whether the operation took effect.
	// Elle leaves such a transaction with neither a commit nor an abort and
	// accepts either outcome in its interpretations (refs/04 §4.2.2); the
	// checker does the same, but demands the final state settle on exactly one.
	Unknown Type = "unknown"
)

// Event is one line of a history file.
type Event struct {
	// Key is the idempotency key. It doubles as the operation id, which is
	// what makes every order row recoverable to exactly one client operation
	// (refs/04 §4.2.3).
	Key  string `json:"key"`
	Type Type   `json:"type"`
	F    string `json:"f"`
	SKU  string `json:"sku,omitempty"`
	// T is nanoseconds since the start of the run. For an invoke it is the
	// intended send time, so measured latency includes time spent queued
	// behind a slow generator or a saturated connection pool.
	T    int64  `json:"t"`
	Sent int64  `json:"sent,omitempty"`
	Err  string `json:"err,omitempty"`
}

// Op is an invoke paired with its completion.
type Op struct {
	Key    string
	F      string
	SKU    string
	Invoke int64
	Sent   int64
	Done   int64 // zero when no completion was recorded
	Result Type
	Err    string
}

func Read(r io.Reader) ([]Event, error) {
	var events []Event
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for line := 1; sc.Scan(); line++ {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var e Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, fmt.Errorf("history line %d: %w", line, err)
		}
		events = append(events, e)
	}
	return events, sc.Err()
}

// Pair matches every invoke with its completion. An invoke without a
// completion becomes Unknown: the generator crashed or stopped waiting, and
// the operation may still have happened.
func Pair(events []Event) ([]Op, error) {
	var ops []Op
	at := make(map[string]int)
	for i, e := range events {
		switch e.Type {
		case Invoke:
			if _, dup := at[e.Key]; dup {
				return nil, fmt.Errorf("event %d: key %q invoked twice", i, e.Key)
			}
			at[e.Key] = len(ops)
			ops = append(ops, Op{Key: e.Key, F: e.F, SKU: e.SKU, Invoke: e.T, Sent: e.Sent})
		case OK, Fail, Unknown:
			j, ok := at[e.Key]
			if !ok {
				return nil, fmt.Errorf("event %d: completion for key %q with no invoke", i, e.Key)
			}
			if ops[j].Result != "" {
				return nil, fmt.Errorf("event %d: key %q completed twice", i, e.Key)
			}
			ops[j].Result, ops[j].Done, ops[j].Err = e.Type, e.T, e.Err
		default:
			return nil, fmt.Errorf("event %d: unknown type %q", i, e.Type)
		}
	}
	for i := range ops {
		if ops[i].Result == "" {
			ops[i].Result, ops[i].Err = Unknown, "no completion recorded"
		}
	}
	return ops, nil
}

// Recorder appends events to a history file. It is safe for concurrent use.
type Recorder struct {
	mu    sync.Mutex
	w     *bufio.Writer
	enc   *json.Encoder
	start time.Time
}

func NewRecorder(w io.Writer, start time.Time) *Recorder {
	bw := bufio.NewWriterSize(w, 1<<20)
	return &Recorder{w: bw, enc: json.NewEncoder(bw), start: start}
}

// Start is time zero of the run; every event time is relative to it.
func (r *Recorder) Start() time.Time { return r.start }

func (r *Recorder) Invoke(key, f, sku string, intended, sent time.Time) error {
	return r.write(Event{Key: key, Type: Invoke, F: f, SKU: sku, T: r.since(intended), Sent: r.since(sent)})
}

func (r *Recorder) Complete(key, f string, t Type, at time.Time, errMsg string) error {
	return r.write(Event{Key: key, Type: t, F: f, T: r.since(at), Err: errMsg})
}

func (r *Recorder) Flush() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.w.Flush()
}

func (r *Recorder) since(t time.Time) int64 { return t.Sub(r.start).Nanoseconds() }

func (r *Recorder) write(e Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.enc.Encode(e)
}
