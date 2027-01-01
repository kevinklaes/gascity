package beads

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	bdhttp "github.com/steveyegge/beads/backend/http"
)

// The faults of a store, through the two store types a city can have: the
// native http store (native_transport "auto") and BdStore ("off").

// silentNativeStore opens a native http store, and then its server does fault
// to every listing. A nil fault closes the server, so that it refuses.
func silentNativeStore(t *testing.T, fault http.HandlerFunc) *NativeDoltStore {
	t.Helper()
	var broken atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc((&fakeV0{advertise: true, intercept: func(w http.ResponseWriter, r *http.Request) bool {
		if broken.Load() && r.URL.Path == "/v0/beads/issues" {
			fault(w, r)
			return true
		}
		return false
	}}).serve))
	t.Cleanup(srv.Close)
	base, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	open := func(ctx context.Context) (NativeStorage, error) {
		return bdhttp.Open(ctx, bdhttp.Target{BaseURL: base}, bdhttp.Options{})
	}
	storage, err := open(context.Background())
	if err != nil {
		t.Fatalf("bdhttp.Open: %v", err)
	}
	t.Cleanup(func() { _ = storage.Close() })
	store := newNativeDoltStoreForTest(storage, WithNativeReopen(open))
	store.markLibraryExtensionStore()
	store.readRetryBudgetOverride = 20 * time.Millisecond
	if fault == nil {
		srv.Close()
	}
	broken.Store(true)
	return store
}

func answer503(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = io.WriteString(w, `{"status":503,"code":"unavailable","detail":"the store is starting"}`)
}

func TestStoreSilenceThroughTheRealStores(t *testing.T) {
	type fault struct {
		store func(t *testing.T, release <-chan struct{}) Store
		// hangs is set for a store that never answers; the others fail.
		hangs bool
		says  string // part of the error
	}
	bd := func(run func(release <-chan struct{}) error) func(*testing.T, <-chan struct{}) Store {
		return func(t *testing.T, release <-chan struct{}) Store {
			return NewBdStore(t.TempDir(), func(_, _ string, _ ...string) ([]byte, error) { return nil, run(release) })
		}
	}
	fails := func(text string) func(<-chan struct{}) error {
		return func(<-chan struct{}) error { return errors.New(text) }
	}
	hangs := func(release <-chan struct{}) error {
		<-release
		return errors.New("released")
	}
	native := func(fault http.HandlerFunc) func(*testing.T, <-chan struct{}) Store {
		return func(t *testing.T, _ <-chan struct{}) Store { return silentNativeStore(t, fault) }
	}
	for name, tc := range map[string]fault{
		"auto: refused":     {store: native(nil), says: "connection refused"},
		"auto: answers 503": {store: native(answer503), says: "503"},
		"auto: never answers": {hangs: true, store: func(t *testing.T, release <-chan struct{}) Store {
			return silentNativeStore(t, func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-release:
				case <-r.Context().Done():
				}
				answer503(w, r)
			})
		}},
		"off: refused":                   {store: bd(fails("exit status 1: dial tcp 127.0.0.1:1: connect: connection refused"))},
		"off: answers 503":               {store: bd(fails("exit status 1: bd serve answered 503"))},
		"off: bd gives up by itself":     {store: bd(fails("exit status 1: context deadline exceeded"))},
		"off: bd hangs, or never begins": {hangs: true, store: bd(hangs)},
	} {
		t.Run(name, func(t *testing.T) {
			clock := newSilenceClock()
			start := clock.now()
			release, done := make(chan struct{}), make(chan struct{})
			cs := NewCachingStoreForTest(tc.store(t, release), nil, WithClock(clock.now))
			go func() {
				defer close(done)
				cs.ReconcileNowForTest()
			}()
			t.Cleanup(func() {
				close(release)
				<-done
			})
			if tc.hangs {
				for cs.Stats().ScanStartedAt.IsZero() {
					time.Sleep(time.Millisecond)
				}
			} else {
				<-done
			}
			silence, silent := SilenceOf(cs)
			if !silent || !silence.Since.Equal(start) {
				t.Fatalf("silence = %v, %+v, want since %v", silent, silence, start)
			}
			if noError := silence.LastError == ""; noError != tc.hangs {
				t.Fatalf("last error = %q, hangs = %v", silence.LastError, tc.hangs)
			}
			if !strings.Contains(silence.LastError, tc.says) {
				t.Fatalf("last error = %q, want it to say %q", silence.LastError, tc.says)
			}
			if silence.Due(start.Add(StoreSilentAfter-time.Nanosecond)) || !silence.Due(start.Add(StoreSilentAfter)) {
				t.Fatalf("silence %+v must be due at five minutes and not before", silence)
			}
		})
	}
}
