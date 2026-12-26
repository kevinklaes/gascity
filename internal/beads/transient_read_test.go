package beads

import (
	"errors"
	"testing"
	"time"
)

func TestBDTransientReadStopsAfterTimeout(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		calls int
	}{
		"gc's own limit":       {&CommandTimeoutError{Limit: time.Minute}, 1},
		"silent store":         {&StoreSilentError{Store: "/store/.beads"}, 1},
		"unreaped children":    {&UnreapedChildrenError{Store: "/store/.beads", Count: 4}, 1},
		"broken connection":    {errors.New("exit status 1: invalid connection"), bdTransientReadAttempts},
		"server's own timeout": {errors.New("exit status 1: read tcp: i/o timeout"), bdTransientReadAttempts},
		"other error":          {errors.New("exit status 1: no such issue"), 1},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			store := NewBdStore(t.TempDir(), func(string, string, ...string) ([]byte, error) {
				calls++
				return nil, tc.err
			})
			if _, err := store.runBDTransientRead("list"); !errors.Is(err, tc.err) {
				t.Fatalf("error = %v", err)
			}
			if calls != tc.calls {
				t.Fatalf("calls = %d, want %d", calls, tc.calls)
			}
		})
	}
}
