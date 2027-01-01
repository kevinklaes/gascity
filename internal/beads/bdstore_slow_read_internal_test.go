package beads

import (
	"errors"
	"testing"
	"time"
)

// slowBdStore is a store whose bd runs for took and then fails with err.
func slowBdStore(t *testing.T, took time.Duration, err error) (*BdStore, *int) {
	t.Helper()
	clock, calls := newSilenceClock(), 0
	s := NewBdStore(t.TempDir(), func(_, _ string, _ ...string) ([]byte, error) {
		calls++
		clock.pass(took)
		return nil, err
	})
	s.now = clock.now
	return s, &calls
}

func TestBdStoreDoesNotRepeatASlowRead(t *testing.T) {
	for _, tc := range []struct {
		name string
		took time.Duration
		err  string
		want int
	}{
		{"bd gave up after a minute", time.Minute, "context deadline exceeded", 1},
		{"gc ended bd", 2 * time.Minute, "timed out after 2m0s", 1},
		{"exactly the limit", bdSlowReadAfter, "connection reset by peer", 1},
		{"just below the limit", bdSlowReadAfter - time.Nanosecond, "connection reset by peer", 3},
		{"quick", time.Second, "connection reset by peer", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, calls := slowBdStore(t, tc.took, errors.New(tc.err))
			if _, err := s.runBDTransientRead("list"); err == nil || err.Error() != tc.err {
				t.Fatalf("error = %v, want %q", err, tc.err)
			}
			if *calls != tc.want {
				t.Fatalf("bd ran %d times, want %d", *calls, tc.want)
			}
		})
	}
}

func TestBdStoreStillRepeatsASlowWrite(t *testing.T) {
	s, calls := slowBdStore(t, time.Minute, errors.New("connection reset by peer"))
	if err := s.runBDTransientWrite("update"); err == nil {
		t.Fatal("the write worked")
	}
	if *calls != bdTransientWriteAttempts {
		t.Fatalf("bd ran %d times, want %d", *calls, bdTransientWriteAttempts)
	}
}
