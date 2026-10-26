package inventory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestRetryContract(t *testing.T) {
	serialization := &pgconn.PgError{Code: "40001"}
	ambiguous := errors.New("connection reset during commit")
	r := Retry{Attempts: 3, Base: time.Microsecond, Cap: time.Microsecond}

	cases := []struct {
		name      string
		errs      []error
		want      error
		attempts  int64
		conflicts int64
		exhausted int64
	}{
		{"first attempt wins", []error{nil}, nil, 1, 0, 0},
		{"serialization failure then success", []error{serialization, nil}, nil, 2, 1, 0},
		{"lost compare-and-set then success", []error{errConflict, nil}, nil, 2, 1, 0},
		{"budget runs out", []error{serialization, errConflict, serialization}, ErrContention, 3, 3, 1},
		{"ambiguous error is not retried", []error{ambiguous}, ambiguous, 1, 0, 0},
		{"sold out is not retried", []error{ErrSoldOut}, ErrSoldOut, 1, 0, 0},
	}
	for _, tc := range cases {
		var c Counters
		i := 0
		_, err := r.do(context.Background(), &c, func(context.Context) (Claim, error) {
			err := tc.errs[i]
			i++
			return Claim{}, err
		})
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
		got := c.Snapshot()
		if got.Attempts != tc.attempts || got.Conflicts != tc.conflicts || got.Exhausted != tc.exhausted {
			t.Errorf("%s: counters = %+v, want attempts=%d conflicts=%d exhausted=%d",
				tc.name, got, tc.attempts, tc.conflicts, tc.exhausted)
		}
	}
}
