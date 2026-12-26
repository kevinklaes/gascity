//go:build !windows

package beads

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	watchCity  = "/watch/city"
	watchStore = "/watch/city/.beads"
	watchRig   = "/watch/rigs/one/.beads"
)

// watchFixture is an enabled watch with a clock that only the test moves and
// trial calls that wait for the test.
type watchFixture struct {
	*StoreWatch
	t      *testing.T
	clock  atomic.Int64
	trials chan storeCallOutcome
	begun  chan struct{}
}

func newWatchFixture(t *testing.T) *watchFixture {
	t.Helper()
	f := &watchFixture{
		StoreWatch: newStoreWatch(), t: t,
		trials: make(chan storeCallOutcome), begun: make(chan struct{}, 100),
	}
	f.clock.Store(time.Date(2026, 1, 2, 4, 34, 0, 0, time.UTC).UnixNano())
	f.now = func() time.Time { return time.Unix(0, f.clock.Load()).UTC() }
	f.trialDelay = time.Millisecond
	f.trialWait = time.Minute
	t.Cleanup(f.Enable())
	return f
}

func (f *watchFixture) advance(d time.Duration) { f.clock.Add(int64(d)) }

func (f *watchFixture) trial(store string) func(context.Context) {
	return func(ctx context.Context) {
		start := f.now()
		f.begun <- struct{}{}
		select {
		case outcome := <-f.trials:
			f.report(store, start, outcome, "bd list timed out after 2m0s", nil)
		case <-ctx.Done():
		}
	}
}

func rigEnviron(store, rig string) []string {
	return []string{"BEADS_DIR=" + store, "GC_CITY_PATH=" + watchCity, "GC_RIG=" + rig}
}

// call makes one bd call that takes 2 minutes and has the given outcome.
func (f *watchFixture) call(store string, outcome storeCallOutcome) error {
	if err := f.admit(context.Background(), store, rigEnviron(store, ""), f.trial(store)); err != nil {
		return err
	}
	start := f.now()
	f.advance(2 * time.Minute)
	f.report(store, start, outcome, "bd list timed out after 2m0s", f.trial(store))
	return nil
}

func (f *watchFixture) only() StoreOutage {
	f.t.Helper()
	outages := f.Outages()
	if len(outages) != 1 {
		f.t.Fatalf("outages = %+v, want one", outages)
	}
	return outages[0]
}

func (f *watchFixture) eventually(what string, ok func() bool) {
	f.t.Helper()
	if !pollUntil(5*time.Second, ok) {
		f.t.Fatalf("timed out waiting for: %s", what)
	}
}

// pollUntil reports whether ok became true in time.
func pollUntil(limit time.Duration, ok func() bool) bool {
	for deadline := time.Now().Add(limit); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

func TestStoreWatchCountsCallsWithoutAnswer(t *testing.T) {
	f := newWatchFixture(t)
	began := f.now()
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	if got := f.only(); got.Unanswered != 1 || !got.Since.Equal(began) || got.City != watchCity || got.Rig != "" ||
		got.LastError != "bd list timed out after 2m0s" {
		t.Fatalf("after one call: %+v", got)
	}
	f.trials <- storeCallUnanswered
	f.eventually("the trial to be counted", func() bool { return f.only().Unanswered == 2 })
	if got := f.only(); !got.Since.Equal(began) {
		t.Fatalf("start moved to %s", got.Since)
	}
	var silent *StoreSilentError
	if err := f.call(watchStore, storeCallAnswered); !errors.As(err, &silent) || !silent.Since.Equal(began) {
		t.Fatalf("third call = %v, want StoreSilentError", err)
	}
	f.advance(time.Hour)
	f.trials <- storeCallAnswered
	f.eventually("the outage to end", func() bool { return len(f.Outages()) == 0 })
	if err := f.call(watchStore, storeCallAnswered); err != nil {
		t.Fatalf("call after recovery: %v", err)
	}
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	if got := f.only(); got.ID == 1 || got.Unanswered != 1 {
		t.Fatalf("second outage = %+v, want a new one that starts at one call", got)
	}
}

func TestStoreWatchSecondCallWaitsForTrial(t *testing.T) {
	for name, tc := range map[string]struct {
		trial   storeCallOutcome
		refused bool
	}{
		"answered":   {storeCallAnswered, false},
		"unanswered": {storeCallUnanswered, true},
		"no signal":  {storeCallNoSignal, true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newWatchFixture(t)
			if err := f.call(watchStore, storeCallUnanswered); err != nil {
				t.Fatal(err)
			}
			<-f.begun
			done := make(chan error, 1)
			go func() { done <- f.call(watchStore, storeCallAnswered) }()
			select {
			case err := <-done:
				t.Fatalf("second call didn't wait for the trial: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			f.trials <- tc.trial
			if err := <-done; (err != nil) != tc.refused {
				t.Fatalf("second call = %v, want refused = %v", err, tc.refused)
			}
		})
	}
}

func TestStoreWatchWaitForTrialIsBounded(t *testing.T) {
	f := newWatchFixture(t)
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	f.advance(f.trialWait)
	var silent *StoreSilentError
	if err := f.call(watchStore, storeCallAnswered); !errors.As(err, &silent) {
		t.Fatalf("call = %v, want a refusal once the wait is over", err)
	}
	// One call without an answer and a trial that is still open is no outage yet.
	if got := f.only().Unanswered; got != 1 {
		t.Fatalf("unanswered = %d, want 1 while the trial is open", got)
	}
}

func TestStoreWatchIgnoresOutcomesWithoutSignal(t *testing.T) {
	f := newWatchFixture(t)
	if err := f.call(watchStore, storeCallNoSignal); err != nil || len(f.Outages()) != 0 {
		t.Fatalf("call without a signal: %v, %+v", err, f.Outages())
	}
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	before := f.only()
	f.report(watchStore, f.now(), storeCallNoSignal, "", nil)
	if got := f.only(); got != before {
		t.Fatalf("record changed from %+v to %+v", before, got)
	}
	if _, ok := f.AnsweredAfter(before); ok {
		t.Fatal("a call without a signal counts as an answer")
	}
}

func TestStoreWatchSlowCallNextToAnsweredOnes(t *testing.T) {
	f := newWatchFixture(t)
	slow := f.now()
	f.advance(time.Second)
	if err := f.call(watchStore, storeCallAnswered); err != nil {
		t.Fatal(err)
	}
	f.report(watchStore, slow, storeCallUnanswered, "bd list timed out after 2m0s", f.trial(watchStore))
	if got := f.Outages(); len(got) != 0 {
		t.Fatalf("outages = %+v, want none: the store answered while the call ran", got)
	}
}

func TestStoreWatchNamesStoreByFolder(t *testing.T) {
	f := newWatchFixture(t)
	// The city's runner in a rig's folder: no GC_RIG.
	if err := f.call(watchRig, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	if got := f.only(); got.Store != watchRig || got.Rig != "one" || got.City != watchCity {
		t.Fatalf("outage = %+v, want the rig's", got)
	}
	if err := f.call(watchStore, storeCallAnswered); err != nil {
		t.Fatalf("the city's own store is refused: %v", err)
	}
	if err := f.admit(context.Background(), watchStore, rigEnviron(watchStore, "one"), nil); err != nil {
		t.Fatal(err)
	}
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	if got := f.Outages()[0]; got.Store != watchStore || got.Rig != "" {
		t.Fatalf("outage = %+v, want the city's own store without a rig", got)
	}
}

func TestStoreWatchNeedsCityOrKnownStore(t *testing.T) {
	f := newWatchFixture(t)
	environ := []string{"BEADS_DIR=" + watchStore}
	if err := f.admit(context.Background(), watchStore, environ, nil); err != nil {
		t.Fatal(err)
	}
	f.report(watchStore, f.now(), storeCallUnanswered, "", f.trial(watchStore))
	if got := f.Outages(); len(got) != 0 {
		t.Fatalf("a call without a city was recorded: %+v", got)
	}
	if err := f.call(watchStore, storeCallAnswered); err != nil {
		t.Fatal(err)
	}
	f.advance(time.Second)
	f.report(watchStore, f.now(), storeCallUnanswered, "", f.trial(watchStore))
	f.only()
}

func TestStoreWatchProviderScripts(t *testing.T) {
	f := newWatchFixture(t)
	environ := []string{"GC_CITY_PATH=" + watchCity}
	script := func(answered, timedOut bool) {
		start := f.now()
		f.advance(2 * time.Minute)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if timedOut {
			ctx, cancel = context.WithTimeout(ctx, -time.Second)
			defer cancel()
		}
		f.ReportProviderScript(context.Background(), ctx, environ, start, "start", 2*time.Minute, answered)
	}
	script(false, true)
	script(false, true)
	script(false, true)
	if got := f.only(); got.Unanswered != 3 || got.LastError != "store start timed out after 2m0s" {
		t.Fatalf("outage = %+v, want three script calls", got)
	}
	if len(f.begun) != 0 {
		t.Fatal("a script started a trial call")
	}
	if err := f.admit(context.Background(), watchStore, environ, f.trial(watchStore)); err != nil {
		t.Fatalf("a bd call is refused because of scripts: %v", err)
	}
	script(false, false)
	f.only()
	script(true, false)
	if got := f.Outages(); len(got) != 0 {
		t.Fatalf("outages after the script worked = %+v", got)
	}

	// While trial calls run, only bd itself can end the outage.
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	script(true, false)
	f.only()
}

func TestStoreWatchDropCity(t *testing.T) {
	f := newWatchFixture(t)
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	outage := f.only()
	running := f.now()
	f.advance(time.Second)
	f.DropCity(watchCity)
	if got := f.Outages(); len(got) != 0 {
		t.Fatalf("outages after the drop = %+v", got)
	}
	if _, ok := f.AnsweredAfter(outage); ok {
		t.Fatal("a dropped outage looks answered")
	}
	f.report(watchStore, running, storeCallUnanswered, "", f.trial(watchStore))
	if got := f.Outages(); len(got) != 0 {
		t.Fatalf("a call from before the drop was recorded: %+v", got)
	}
}

func TestStoreWatchDisabledDoesNothing(t *testing.T) {
	w := newStoreWatch()
	environ := rigEnviron(watchStore, "")
	trial := func(context.Context) { t.Error("trial call from a disabled watch") }
	for range 3 {
		if err := w.admit(context.Background(), watchStore, environ, trial); err != nil {
			t.Fatal(err)
		}
		w.report(watchStore, time.Now(), storeCallUnanswered, "", trial)
	}
	if got := w.Outages(); len(got) != 0 {
		t.Fatalf("outages = %+v", got)
	}
}

// hangingBD installs a stub bd that logs its calls and hangs while the returned
// switch file exists.
func hangingBD(t *testing.T) (dir, hang, calls string, env map[string]string) {
	t.Helper()
	dir = t.TempDir()
	hang, calls = filepath.Join(dir, "hang"), filepath.Join(dir, "calls")
	stub := writeStubBD(t, "echo \"$*\" >> \"$STUB_CALLS\"\n[ -e \"$STUB_HANG\" ] || { echo '[]'; exit \"${STUB_EXIT:-0}\"; }\n"+
		"echo 'warning: connection refused' >&2\necho 'Error: cannot open store' >&2\nexec sleep 60\n")
	return dir, hang, calls, map[string]string{
		"BD_BIN": stub, "STUB_HANG": hang, "STUB_CALLS": calls,
		"BEADS_DIR": filepath.Join(dir, ".beads"), "GC_CITY_PATH": dir, "GC_RIG": "",
	}
}

func useStoreWatch(t *testing.T) *StoreWatch {
	t.Helper()
	old := bdStoreWatch
	bdStoreWatch = newStoreWatch()
	bdStoreWatch.trialDelay = 50 * time.Millisecond
	disable := bdStoreWatch.Enable()
	t.Cleanup(func() {
		disable()
		bdStoreWatch = old
	})
	return bdStoreWatch
}

func countCalls(t *testing.T, calls string) int {
	t.Helper()
	data, err := os.ReadFile(calls)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return strings.Count(string(data), "\n")
}

func TestStoreWatchRunnerRefusesAndRecovers(t *testing.T) {
	setBDTimeout(t, &bdReadCommandTimeout, 500*time.Millisecond)
	w := useStoreWatch(t)
	dir, hang, _, env := hangingBD(t)
	run := ExecCommandRunnerWithEnv(env)
	if err := os.WriteFile(hang, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var timeout *CommandTimeoutError
	if _, err := run(dir, "bd", "list"); !errors.As(err, &timeout) {
		t.Fatalf("first call = %v, want a timeout", err)
	}
	var silent *StoreSilentError
	_, err := run(dir, "bd", "ready")
	if !errors.As(err, &silent) {
		t.Fatalf("second call = %v, want a refusal after the trial", err)
	}
	if text := err.Error(); !strings.Contains(text, "timed out after") || strings.Contains(text, "refused") || strings.Contains(text, "cannot open") {
		t.Fatalf("refusal text = %q", text)
	}
	if got := w.Outages(); len(got) != 1 || got[0].LastError != "bd list timed out after 500ms: Error: cannot open store" {
		t.Fatalf("outages = %+v", got)
	}
	if err := os.Remove(hang); err != nil {
		t.Fatal(err)
	}
	if !pollUntil(10*time.Second, func() bool { return len(w.Outages()) == 0 }) {
		t.Fatal("the trial calls didn't notice the recovery")
	}
	if out, err := run(dir, "bd", "ready"); err != nil || strings.TrimSpace(string(out)) != "[]" {
		t.Fatalf("call after recovery = %q, %v", out, err)
	}
}

func TestStoreWatchRunnerHealthyStoreGetsNoExtraCalls(t *testing.T) {
	w := useStoreWatch(t)
	dir, _, calls, env := hangingBD(t)
	env["STUB_EXIT"] = "1"
	for range 5 {
		if _, err := ExecCommandRunnerWithEnv(env)(dir, "bd", "list"); err == nil {
			t.Fatal("stub should fail")
		}
	}
	time.Sleep(3 * w.trialDelay)
	if got := countCalls(t, calls); got != 5 {
		t.Fatalf("bd ran %d times, want 5", got)
	}
	if got := w.Outages(); len(got) != 0 {
		t.Fatalf("a store that answers with errors is an outage: %+v", got)
	}
}

func TestStoreWatchRunnerIgnoresCallerLimitAndFailedStart(t *testing.T) {
	w := useStoreWatch(t)
	dir, hang, _, env := hangingBD(t)
	if err := os.WriteFile(hang, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := ExecCommandRunnerWithEnvContext(ctx, env)(dir, "bd", "list"); err == nil {
		t.Fatal("call should end at the caller's limit")
	}
	env["BD_BIN"] = filepath.Join(dir, "missing")
	if _, err := ExecCommandRunnerWithEnv(env)(dir, "bd", "list"); err == nil {
		t.Fatal("a missing bd should fail")
	}
	if got := w.Outages(); len(got) != 0 {
		t.Fatalf("outages = %+v, want none", got)
	}
	if _, ok := w.AnsweredAfter(StoreOutage{Store: storeFolderOf(dir, []string{"BEADS_DIR=" + env["BEADS_DIR"]})}); ok {
		t.Fatal("neither call was an answer")
	}
}

func TestStoreWatchUntilSilent(t *testing.T) {
	f := newWatchFixture(t)
	environ := rigEnviron(watchStore, "")
	ctx, stop, err := f.UntilSilent(context.Background(), "", environ)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if err := f.call(watchStore, storeCallUnanswered); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil {
		t.Fatal("ended after one call")
	}
	f.trials <- storeCallUnanswered
	<-ctx.Done()
	var silent *StoreSilentError
	if !errors.As(context.Cause(ctx), &silent) {
		t.Fatalf("cause = %v", context.Cause(ctx))
	}
	if _, _, err := f.UntilSilent(context.Background(), "", environ); !errors.As(err, &silent) {
		t.Fatalf("next command = %v, want a refusal", err)
	}
}

func TestStoreWatchCacheFillIsNotRepeatedForSilentStore(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		calls int
	}{
		"gc's own limit": {&CommandTimeoutError{Limit: time.Minute}, 1},
		"refused":        {&StoreSilentError{Store: "/store/.beads"}, 1},
		"other error":    {errors.New("exit status 1: server is starting"), 3},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			cache := NewCachingStore(NewBdStore(t.TempDir(), func(_, _ string, args ...string) ([]byte, error) {
				if args[0] == "list" {
					calls++
				}
				return nil, tc.err
			}), nil)
			cache.primeRetryDelay = func(int) time.Duration { return 0 }
			if err := cache.prime(context.Background()); !errors.Is(err, tc.err) {
				t.Fatalf("error = %v, want %v", err, tc.err)
			}
			if calls != tc.calls {
				t.Fatalf("fills tried = %d, want %d", calls, tc.calls)
			}
		})
	}
}
