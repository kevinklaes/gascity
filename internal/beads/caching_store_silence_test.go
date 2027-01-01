package beads

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// silenceClock is a clock that moves only when a test says so.
type silenceClock struct{ at atomic.Int64 }

func newSilenceClock() *silenceClock {
	c := &silenceClock{}
	c.at.Store(time.Date(2026, 3, 4, 8, 12, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *silenceClock) now() time.Time       { return time.Unix(0, c.at.Load()).UTC() }
func (c *silenceClock) pass(d time.Duration) { c.at.Add(int64(d)) }

// scanScriptStore answers each full scan with what the test scripts. scan nil
// is a store that works.
type scanScriptStore struct {
	*MemStore
	mu      sync.Mutex
	scan    func() error
	failDep error
}

func (s *scanScriptStore) script(scan func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scan = scan
}

func (s *scanScriptStore) ListFullScan(q ListQuery) ([]Bead, error) {
	s.mu.Lock()
	scan := s.scan
	s.mu.Unlock()
	if scan != nil {
		if err := scan(); err != nil {
			return nil, err
		}
	}
	return s.List(q)
}

func (s *scanScriptStore) DepList(id, direction string) ([]Dep, error) {
	if s.failDep != nil {
		return nil, s.failDep
	}
	return s.MemStore.DepList(id, direction)
}

type silenceFixture struct {
	*CachingStore
	t     *testing.T
	store *scanScriptStore
	clock *silenceClock
	start time.Time
	open  atomic.Bool
}

func newSilenceFixture(t *testing.T, opts ...CachingStoreOption) *silenceFixture {
	t.Helper()
	f := &silenceFixture{t: t, store: &scanScriptStore{MemStore: NewMemStore()}, clock: newSilenceClock()}
	f.start = f.clock.now()
	f.open.Store(true)
	opts = append([]CachingStoreOption{WithClock(f.clock.now), WithReconcileGate(f.open.Load)}, opts...)
	f.CachingStore = NewCachingStoreForTest(f.store, nil, opts...)
	f.SetPrimeRetryDelayForTest(func(int) time.Duration { return 0 })
	return f
}

// fail makes every scan take d and then fail with err.
func (f *silenceFixture) fail(d time.Duration, err error) {
	f.store.script(func() error {
		f.clock.pass(d)
		return err
	})
}

func (f *silenceFixture) wantSilence(since time.Time, text string) {
	f.t.Helper()
	got, silent := SilenceOf(f.CachingStore)
	if !silent || !got.Since.Equal(since) || got.ErrorText() != text {
		f.t.Fatalf("silence = %v, %+v, want since %v with %q", silent, got, since, text)
	}
}

func (f *silenceFixture) wantNoSilence() {
	f.t.Helper()
	if got, silent := SilenceOf(f.CachingStore); silent {
		f.t.Fatalf("silence = %+v, want none", got)
	}
}

func (f *silenceFixture) wantAnswerAt(at time.Time) {
	f.t.Helper()
	if got := f.Stats().LastScanOKAt; !got.Equal(at) {
		f.t.Fatalf("last answer = %v, want %v", got, at)
	}
}

var errRefusedForTest = errors.New("answered 503")

func TestStoreSilenceRule(t *testing.T) {
	for name, run := range map[string]func(f *silenceFixture){
		"a fresh cache has nothing to report": func(f *silenceFixture) {
			f.wantNoSilence()
		},
		"never answered": func(f *silenceFixture) {
			f.fail(time.Minute, errRefusedForTest)
			f.ReconcileNowForTest()
			f.ReconcileNowForTest()
			f.wantSilence(f.start, "answered 503")
			f.wantAnswerAt(time.Time{})
		},
		"failed, then worked": func(f *silenceFixture) {
			f.fail(time.Minute, errRefusedForTest)
			f.ReconcileNowForTest()
			f.fail(time.Minute, nil)
			f.ReconcileNowForTest()
			f.wantNoSilence()
			f.wantAnswerAt(f.start.Add(2 * time.Minute))
		},
		"failed again after an answer": func(f *silenceFixture) {
			f.fail(time.Minute, errRefusedForTest)
			f.ReconcileNowForTest()
			f.fail(time.Minute, nil)
			f.ReconcileNowForTest()
			f.fail(time.Minute, errors.New("connection refused"))
			f.ReconcileNowForTest()
			f.wantSilence(f.start.Add(2*time.Minute), "connection refused")
		},
		"still running after a failure": func(f *silenceFixture) {
			f.fail(time.Minute, errRefusedForTest)
			f.ReconcileNowForTest()
			f.store.script(func() error {
				f.clock.pass(time.Hour)
				f.wantSilence(f.start, "answered 503")
				return nil
			})
			f.ReconcileNowForTest()
			f.wantNoSilence()
		},
		"partial": func(f *silenceFixture) {
			f.fail(time.Minute, &PartialResultError{Op: "bd list", Err: errors.New("one bad row")})
			for range 10 {
				f.ReconcileNowForTest()
			}
			f.wantNoSilence()
			f.wantAnswerAt(f.start.Add(10 * time.Minute))
		},
		"discarded merge": func(f *silenceFixture) {
			f.fail(time.Minute, errRefusedForTest)
			f.ReconcileNowForTest()
			f.store.script(func() error {
				// As if a full prime had merged while this scan ran.
				f.mu.Lock()
				f.scanGen++
				f.fullScanGen = f.scanGen
				f.mu.Unlock()
				return nil
			})
			f.ReconcileNowForTest()
			if got := f.Stats().LastReconcileAt; !got.IsZero() {
				f.t.Fatalf("the merge wasn't discarded: %v", got)
			}
			f.wantNoSilence()
			f.wantAnswerAt(f.start.Add(time.Minute))
		},
		"failed prime counts from its first try": func(f *silenceFixture) {
			f.fail(time.Minute, errRefusedForTest)
			if err := f.Prime(context.Background()); err == nil {
				f.t.Fatal("the prime worked")
			}
			if got := f.clock.now(); !got.Equal(f.start.Add(3 * time.Minute)) {
				f.t.Fatalf("the prime ended at %v, want three tries", got)
			}
			f.wantSilence(f.start, "answered 503")
		},
		"prime that works at its second try": func(f *silenceFixture) {
			f.store.script(func() error {
				f.clock.pass(time.Minute)
				f.fail(time.Minute, nil)
				return errRefusedForTest
			})
			if err := f.Prime(context.Background()); err != nil {
				f.t.Fatal(err)
			}
			f.wantNoSilence()
			f.wantAnswerAt(f.start.Add(2 * time.Minute))
		},
		"failed dependency read": func(f *silenceFixture) {
			if _, err := f.store.Create(Bead{Title: "a row"}); err != nil {
				f.t.Fatal(err)
			}
			f.store.failDep = errors.New("no dependencies")
			f.fail(time.Minute, nil)
			if err := f.Prime(context.Background()); err != nil {
				f.t.Fatal(err)
			}
			f.ReconcileNowForTest()
			if got := f.Stats(); got.ProblemCount == 0 {
				f.t.Fatal("the dependency read didn't fail")
			}
			f.wantNoSilence()
			f.wantAnswerAt(f.start.Add(2 * time.Minute))
		},
		"paused": func(f *silenceFixture) {
			f.fail(time.Minute, errRefusedForTest)
			f.ReconcileNowForTest()
			f.open.Store(false)
			f.wantNoSilence()
			f.clock.pass(time.Hour)
			f.ReconcileIfDueForTest()
			f.open.Store(true)
			f.wantNoSilence()
			resumed := f.clock.now()
			f.ReconcileNowForTest()
			f.wantSilence(resumed, "answered 503")
		},
		"failure while paused": func(f *silenceFixture) {
			f.store.script(func() error {
				f.open.Store(false)
				return errRefusedForTest
			})
			f.ReconcileNowForTest()
			f.open.Store(true)
			f.wantNoSilence()
		},
	} {
		t.Run(name, func(t *testing.T) { run(newSilenceFixture(t)) })
	}
}

func TestStoreSilenceOfAScanThatNeverReturns(t *testing.T) {
	f := newSilenceFixture(t)
	begun, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	f.store.script(func() error {
		close(begun)
		<-release
		return errRefusedForTest
	})
	go func() {
		defer close(done)
		f.ReconcileNowForTest()
	}()
	t.Cleanup(func() {
		close(release)
		<-done
	})
	<-begun
	f.clock.pass(StoreSilentAfter - time.Nanosecond)
	f.wantSilence(f.start, "no answer yet")
	silence, _ := f.Stats().Silence()
	if silence.Due(f.clock.now()) {
		t.Fatal("due before five minutes")
	}
	f.clock.pass(time.Nanosecond)
	if !silence.Due(f.clock.now()) {
		t.Fatal("not due after five minutes")
	}
}

func TestStoreSilenceIsInherited(t *testing.T) {
	since := time.Date(2026, 3, 4, 7, 0, 0, 0, time.UTC)
	f := newSilenceFixture(t, WithSilence(StoreSilence{Since: since, LastError: "answered 503"}))
	f.wantSilence(since, "answered 503")
	f.fail(time.Minute, errors.New("connection refused"))
	f.ReconcileNowForTest()
	f.wantSilence(since, "connection refused")
	f.fail(time.Minute, nil)
	if err := f.Prime(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.wantNoSilence()
}

func TestStoreSilenceWithoutACache(t *testing.T) {
	for name, store := range map[string]Store{"no store": nil, "no cache": NewMemStore()} {
		if got, silent := SilenceOf(store); silent {
			t.Errorf("%s: silence = %+v", name, got)
		}
	}
}

func TestStoreSilenceTexts(t *testing.T) {
	now := time.Date(2026, 3, 4, 9, 0, 0, 0, time.FixedZone("here", 3600))
	for _, tc := range []struct{ at, want string }{
		{"2026-03-04T07:12:00Z", "08:12"},
		{"2026-03-03T23:30:00Z", "00:30"},
		{"2026-03-03T22:30:00Z", "2026-03-03 23:30"},
	} {
		at, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if got := SilenceTimeText(at, now); got != tc.want {
			t.Errorf("SilenceTimeText(%s) = %q, want %q", tc.at, got, tc.want)
		}
	}

	if got := (StoreSilence{LastError: "exit status 1:\n  answered\t503\n"}).ErrorText(); got != "exit status 1: answered 503" {
		t.Errorf("error text = %q", got)
	}
	long := (StoreSilence{LastError: strings.Repeat("ä", 400)}).ErrorText()
	if runes := []rune(long); len(runes) != 300 || runes[299] != '…' {
		t.Errorf("long error text has %d characters: %q", len(runes), long)
	}
}
