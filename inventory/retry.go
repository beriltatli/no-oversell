package inventory

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// errConflict marks an attempt that lost a compare-and-set. It wrote
// nothing that survives, so it may be retried.
var errConflict = errors.New("compare-and-set lost")

// Retry bounds how long a claim keeps trying after conflicts.
type Retry struct {
	Attempts int
	Base     time.Duration
	Cap      time.Duration
}

// DefaultRetry is the budget every retrying strategy uses, so their
// conflict costs are comparable.
var DefaultRetry = Retry{Attempts: 10, Base: time.Millisecond, Cap: 50 * time.Millisecond}

func (r Retry) do(ctx context.Context, counters *Counters, attempt func(context.Context) (Claim, error)) (Claim, error) {
	for i := range r.Attempts {
		counters.Attempts.Add(1)
		c, err := attempt(ctx)
		if !isConflict(err) {
			c.Attempts = i + 1
			return c, err
		}
		counters.Conflicts.Add(1)
		countCause(counters, err)
		if i == r.Attempts-1 {
			break
		}
		// Full jitter: without it, the transactions that collided retry in
		// lockstep and collide again.
		backoff := min(r.Cap, r.Base<<i)
		select {
		case <-time.After(rand.N(backoff)):
		case <-ctx.Done():
			return Claim{}, ctx.Err()
		}
	}
	counters.Exhausted.Add(1)
	return Claim{}, ErrContention
}

// isConflict reports whether err means the attempt was rolled back because
// of a concurrent writer. Postgres raises 40001 only after aborting the
// transaction, even when the error surfaces at COMMIT, so the attempt is
// known not to have taken effect.
func isConflict(err error) bool {
	if errors.Is(err, errConflict) {
		return true
	}
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// countCause splits serialization failures by the message Postgres gives,
// which is the only place the cause is reported.
func countCause(counters *Counters, err error) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "40001" {
		return
	}
	switch {
	case strings.Contains(pgErr.Message, "concurrent update"):
		counters.ConcurrentUpdate.Add(1)
	case strings.Contains(pgErr.Message, "read/write dependencies"):
		counters.Dependency.Add(1)
	}
}
