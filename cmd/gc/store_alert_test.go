package main

import (
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/rollout/gate"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/supervisor"
)

// alertFixture is the alerter of a supervisor with one city. Time passes only
// when the test says so.
type alertFixture struct {
	*storeAlerter
	t        *testing.T
	ctx      context.Context
	city     *faultCity
	reg      *supervisor.Registry
	registry *cityRegistry
	sp       *runtime.Fake
	session  string
	log      *syncBuffer
	clock    atomic.Int64
	asked    atomic.Int32 // how often a delivery looked for the session
	recorded atomic.Int32 // how many announcements have their events
}

func newAlertFixture(t *testing.T, rigs ...string) *alertFixture {
	t.Helper()
	t.Setenv("GC_HOME", t.TempDir())
	f := &alertFixture{t: t, log: newSyncBuffer(), registry: newCityRegistry()}
	f.clock.Store(time.Date(2026, 3, 4, 8, 12, 0, 0, time.UTC).UnixNano())
	f.city = newFaultCity(t, f.time, rigs...)
	f.sp = f.city.sp.(*runtime.Fake)
	f.session = config.NamedSessionRuntimeName("alpha", f.city.cfg.Workspace, "lead")
	f.startSession()
	f.reg = supervisor.NewRegistry(supervisor.RegistryPath())
	if err := f.reg.Register(f.city.cityPath, "alpha"); err != nil {
		t.Fatal(err)
	}
	// A city that is starting has its provider built for the message.
	oldProvider := buildSessionProviderByName
	t.Cleanup(func() { buildSessionProviderByName = oldProvider })
	buildSessionProviderByName = func(*config.City, string, config.SessionConfig, string, string) (runtime.Provider, error) {
		return f.sp, nil
	}

	f.storeAlerter = newSupervisorStoreAlerter(f.reg, f.registry, f.log)
	f.now = f.time
	f.retryInterval = time.Millisecond
	recipient, record := f.recipient, f.record
	f.recipient = func(path string) (runtime.Provider, string, error) {
		f.asked.Add(1)
		return recipient(path)
	}
	f.record = func(city storeAlertCity, list []events.Event) {
		record(city, list)
		f.recorded.Add(1)
	}
	ctx, cancel := context.WithCancel(context.Background())
	f.ctx = ctx
	t.Cleanup(func() {
		cancel()
		// Nothing may write into the city while its folder is removed.
		awaitCond(t, func() bool { return int(f.recorded.Load()) >= len(f.lines()) }, "the last events")
	})
	f.run()
	return f
}

func (f *alertFixture) time() time.Time { return time.Unix(0, f.clock.Load()).UTC() }

func (f *alertFixture) startSession() {
	f.t.Helper()
	if err := f.sp.Start(context.Background(), f.session, runtime.Config{}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *alertFixture) stopSession() {
	f.t.Helper()
	if err := f.sp.Stop(f.session); err != nil {
		f.t.Fatal(err)
	}
}

// at moves the clock to d after the start of the test and checks the stores.
func (f *alertFixture) at(d time.Duration) {
	f.clock.Store(time.Date(2026, 3, 4, 8, 12, 0, 0, time.UTC).Add(d).UnixNano())
	f.check(f.ctx)
}

// fail makes the stores fail, and their caches notice.
func (f *alertFixture) fail(text string, names ...string) {
	for _, name := range names {
		f.city.stores[name].fail(func() error { return errors.New(text) })
	}
	f.city.scan(names...)
}

// answer makes the stores answer, and their caches notice.
func (f *alertFixture) answer(names ...string) {
	for _, name := range names {
		f.city.stores[name].fail(nil)
	}
	f.city.scan(names...)
}

// run puts the city with its state into the registry.
func (f *alertFixture) run() {
	f.registry.Remove(f.city.cityPath)
	f.phase("", "", 0)
	f.registry.Add(f.city.cityPath, &managedCity{name: "alpha", started: true, cr: &CityRuntime{cs: f.city.controllerState}, cancel: func() {}, done: make(chan struct{})})
}

// phase puts a city without state into the registry: in a phase of its start,
// with a failed one, or, without both, in no way at all.
func (f *alertFixture) phase(status, failure string, dirAbsent int) {
	f.registry.Remove(f.city.cityPath)
	f.registry.BatchUpdate(func(_ map[string]*managedCity, progress map[string]cityInitProgress, failures map[string]*initFailRecord, _ map[string]*panicRecord) {
		delete(progress, f.city.cityPath)
		delete(failures, f.city.cityPath)
		if status != "" {
			progress[f.city.cityPath] = cityInitProgress{name: "alpha", status: status}
		}
		if failure != "" {
			failures[f.city.cityPath] = &initFailRecord{lastError: failure, dirAbsent: dirAbsent}
		}
	})
}

// lines are the announcements in the log. check writes them itself, so they
// say at once whether something was announced.
func (f *alertFixture) lines() []string {
	var out []string
	for _, line := range strings.Split(f.log.String(), "\n") {
		if text, ok := strings.CutPrefix(line, "gc supervisor: city 'alpha': gc: "); ok {
			out = append(out, "gc: "+text)
		}
	}
	return out
}

// problems are the lines about messages that weren't delivered.
func (f *alertFixture) problems() []string {
	var out []string
	for _, line := range strings.Split(f.log.String(), "\n") {
		if strings.Contains(line, "store alert: ") {
			out = append(out, line)
		}
	}
	return out
}

func (f *alertFixture) messages() []string {
	var out []string
	for _, call := range f.sp.SnapshotCalls() {
		if call.Method == "Nudge" {
			out = append(out, call.Message)
		}
	}
	return out
}

// wantLines compares everything announced so far.
func (f *alertFixture) wantLines(want ...string) {
	f.t.Helper()
	if got := f.lines(); !slices.Equal(got, want) {
		f.t.Fatalf("announced:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// wantDelivered is wantLines, with the same messages in the session.
func (f *alertFixture) wantDelivered(want ...string) {
	f.t.Helper()
	f.wantLines(want...)
	awaitCond(f.t, func() bool { return len(f.messages()) >= len(want) }, "the message")
	if got := f.messages(); !slices.Equal(got, want) {
		f.t.Fatalf("messages:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// awaitTries waits until the deliveries have tried n more times since before
// cause.
func (f *alertFixture) awaitTries(n int32, cause func()) {
	f.t.Helper()
	from := f.asked.Load()
	cause()
	awaitCond(f.t, func() bool { return f.asked.Load() >= from+n }, "the next tries")
}

func (f *alertFixture) events() []events.Event {
	f.t.Helper()
	awaitCond(f.t, func() bool { return int(f.recorded.Load()) == len(f.lines()) }, "the events")
	list, err := events.ReadFiltered(filepath.Join(f.city.cityPath, ".gc", "events.jsonl"), events.Filter{})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		f.t.Fatal(err)
	}
	return list
}

const (
	silentCity    = "gc: no answer since 08:12 from stores of city alpha: city. Last error: answered 503."
	silentOrchard = "gc: no answer since 08:12 from stores of city alpha: orchard. Last error: answered 503."
)

func TestStoreAlertTellsEveryFaultOnce(t *testing.T) {
	for name, text := range map[string]string{
		"refused":     "dial tcp 127.0.0.1:1: connect: connection refused",
		"503":         "answered 503",
		"bd gave up":  "context deadline exceeded",
		"bd was hung": "timed out after 2m0s",
	} {
		t.Run(name, func(t *testing.T) {
			f := newAlertFixture(t, "orchard")
			f.fail(text, "orchard")
			f.at(beads.StoreSilentAfter - time.Nanosecond)
			f.wantLines()
			want := "gc: no answer since 08:12 from stores of city alpha: orchard. Last error: " + text + "."
			for d := beads.StoreSilentAfter; d < 30*time.Minute; d += 5 * time.Minute {
				f.at(d)
				f.fail(text, "orchard")
			}
			f.wantDelivered(want)
			list := f.events()
			if len(list) != 1 {
				t.Fatalf("events = %+v, want one", list)
			}
			var payload events.StoreDegradedPayload
			if err := json.Unmarshal(list[0].Payload, &payload); err != nil {
				t.Fatal(err)
			}
			wantPayload := events.StoreDegradedPayload{
				Scope:  filepath.Join(f.city.cityPath, "orchard"),
				Class:  events.StoreDegradedClassBackend,
				Reason: "no answer since 2026-03-04T08:12:00Z: " + text,
			}
			if list[0].Type != events.StoreDegraded || list[0].Actor != "supervisor" || list[0].Subject != "alpha" || payload != wantPayload {
				t.Fatalf("event = %+v with %+v, want %+v", list[0], payload, wantPayload)
			}
		})
	}
}

func TestStoreAlertTellsAScanThatNeverReturns(t *testing.T) {
	f := newAlertFixture(t)
	release, scanned := make(chan struct{}), make(chan struct{})
	f.city.stores["city"].fail(func() error {
		<-release
		return nil
	})
	go func() {
		defer close(scanned)
		scanNow(t, f.city.current("city"))
	}()
	t.Cleanup(func() {
		close(release)
		awaitClose(t, scanned, "the scan")
	})
	awaitCond(t, func() bool {
		_, silent := beads.SilenceOf(f.city.current("city"))
		return silent
	}, "the start of the scan")
	f.at(beads.StoreSilentAfter - time.Second)
	f.wantLines()
	f.at(beads.StoreSilentAfter)
	f.wantDelivered("gc: no answer since 08:12 from stores of city alpha: city. There has been no answer yet.")
}

func TestStoreAlertGroupsStoresAndTellsRecovery(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	f.fail("answered 503", "city", "orchard")
	f.at(5 * time.Minute)
	silent := "gc: no answer since 08:12 from stores of city alpha: city, orchard. Last error: answered 503."
	f.wantDelivered(silent)

	f.at(40*time.Minute + 10*time.Second)
	f.answer("orchard")
	f.at(42 * time.Minute)
	// The check at 42:00 saw the rig's answer before the city's came.
	first, second := "gc: stores of city alpha answer again since 08:52: orchard (40m10s).", "gc: stores of city alpha answer again since 08:54: city (42m0s)."
	f.wantDelivered(silent, first) // So its event is written before the next one.
	f.answer("city")
	f.check(f.ctx)
	back := "gc: stores of city alpha answer again since 08:54: city (42m0s), orchard (40m10s)."
	f.wantDelivered(silent, first, second)
	if got := storeRecoveryText("alpha", []*storeOutage{
		{store: "city", StoreSilence: beads.StoreSilence{Since: f.time().Add(-42 * time.Minute)}, answeredAt: f.time()},
		{store: "orchard", StoreSilence: beads.StoreSilence{Since: f.time().Add(-42 * time.Minute)}, answeredAt: f.time().Add(-110 * time.Second)},
	}, f.time()); got != back {
		t.Errorf("text of a recovery of two = %q, want %q", got, back)
	}

	list := f.events()
	if len(list) != 4 {
		t.Fatalf("events = %+v, want two per store", list)
	}
	for i, want := range []struct{ eventType, scope, message string }{
		{events.StoreDegraded, f.city.cityPath, ""},
		{events.StoreDegraded, filepath.Join(f.city.cityPath, "orchard"), ""},
		{events.StoreRecovered, filepath.Join(f.city.cityPath, "orchard"), "answered again after 40m10s"},
		{events.StoreRecovered, f.city.cityPath, "answered again after 42m0s"},
	} {
		var payload events.StoreRecoveredPayload
		if err := json.Unmarshal(list[i].Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if list[i].Type != want.eventType || payload.Scope != want.scope || list[i].Message != want.message || payload.Class != events.StoreDegradedClassBackend {
			t.Errorf("event %d = %+v, want %+v", i, list[i], want)
		}
	}

	// The next outage is a new one.
	f.at(time.Hour)
	f.fail("answered 503", "orchard")
	f.at(65 * time.Minute)
	f.wantDelivered(silent, first, second, "gc: no answer since 09:12 from stores of city alpha: orchard. Last error: answered 503.")
}

func TestStoreAlertSaysNothingAboutAShortSilence(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	for start := time.Duration(0); start < time.Hour; start += 10 * time.Minute {
		f.at(start)
		f.fail("answered 503", "city", "orchard")
		f.at(start + 4*time.Minute + 59*time.Second)
		f.answer("city", "orchard")
		f.check(f.ctx)
	}
	f.wantLines()
	if got := f.events(); len(got) != 0 {
		t.Fatalf("events = %+v, want none", got)
	}
}

func TestStoreAlertText(t *testing.T) {
	now := time.Date(2026, 3, 5, 0, 3, 0, 0, time.UTC)
	outage := func(store, lastError string, starting bool) *storeOutage {
		return &storeOutage{store: store, starting: starting, StoreSilence: beads.StoreSilence{Since: now.Add(-10 * time.Minute), LastError: lastError}}
	}
	for want, outages := range map[string][]*storeOutage{
		"gc: no answer since 2026-03-04 23:53 from stores of city alpha: city, orchard. Last errors: city: answered 503; orchard: no answer yet.": {
			outage("city", "answered 503", false), outage("orchard", "", false),
		},
		"gc: city alpha has not started since 2026-03-04 23:53. Last error: init: no store.": {
			outage("city", "init: no\n store.", true),
		},
		"gc: city alpha has not started since 2026-03-04 23:53. There has been no answer yet.": {
			outage("city", "", true),
		},
	} {
		if got := storeSilenceText("alpha", outages, now); got != want {
			t.Errorf("text = %q\nwant   %q", got, want)
		}
	}
}

// TestStoreAlertOfARigNamedLikeTheCityStore: a rig may be called what the
// city's own store is called. Its answers say nothing about that store.
func TestStoreAlertOfARigNamedLikeTheCityStore(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	f.city.cfg.Rigs[0].Name = beads.CityStoreName
	rig := f.city.beadStores["orchard"]
	f.city.beadStores = map[string]beads.Store{beads.CityStoreName: rig}
	f.fail("answered 503", "city")
	for d := time.Minute; d <= 20*time.Minute; d += time.Minute {
		f.at(d)
		scanNow(t, rig)
		f.check(f.ctx)
	}
	f.wantDelivered(silentCity)
}

// TestStoreAlertOverReloads: new caches change neither the start of a silence
// nor what was said about it.
func TestStoreAlertOverReloads(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	f.fail("answered 503", "city", "orchard")
	f.at(3 * time.Minute)
	f.city.reload()
	f.at(5*time.Minute - time.Second)
	f.wantLines()
	f.at(5 * time.Minute)
	silent := "gc: no answer since 08:12 from stores of city alpha: city, orchard. Last error: answered 503."
	f.wantDelivered(silent)
	f.at(20 * time.Minute)
	f.city.reload()
	f.at(30 * time.Minute)
	f.wantDelivered(silent)
	for _, name := range []string{"city", "orchard"} {
		if silence, ok := beads.SilenceOf(f.city.current(name)); !ok || silence.Since.Minute() != 12 {
			t.Errorf("silence of %s = %v, %+v, want since 08:12", name, ok, silence)
		}
	}
}

// TestStoreAlertAnswerBeforeTheSwap: the old cache gets an answer after the new
// one took the silence over. That is one recovery, and no second alert.
func TestStoreAlertAnswerBeforeTheSwap(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	f.fail("answered 503", "orchard")
	f.at(5 * time.Minute)
	f.wantDelivered(silentOrchard) // A recovery would drop a message that isn't sent yet.
	f.at(20 * time.Minute)
	open := newControllerStateOpenCityStore
	newControllerStateOpenCityStore = func(path string, mode gate.Mode, transport beads.NativeTransportMode) (beads.StoreOpenResult, error) {
		// The rigs' new caches are built, and not in use yet.
		f.answer("orchard")
		f.at(21 * time.Minute)
		return open(path, mode, transport)
	}
	f.city.reload()
	if silence, silent := beads.SilenceOf(f.city.current("orchard")); !silent || silence.Since.Minute() != 12 {
		t.Fatalf("silence of the new cache = %v, %+v: the test doesn't show the old start", silent, silence)
	}
	f.at(22 * time.Minute)
	f.at(24 * time.Minute)
	f.wantDelivered(silentOrchard, "gc: stores of city alpha answer again since 08:32: orchard (20m0s).")
}

// TestStoreAlertLeavesHeldStoresAlone: a store that may be silent is forgotten,
// before the alert and after it, and counts anew from when it is resumed.
func TestStoreAlertLeavesHeldStoresAlone(t *testing.T) {
	type hold struct{ stop, resume func(f *alertFixture) }
	paused := func(f *alertFixture, name string, closed *atomic.Bool) {
		cache := beads.NewCachingStoreForTest(f.city.stores[name], nil, beads.WithClock(f.time), beads.WithReconcileGate(func() bool { return !closed.Load() }))
		f.city.mu.Lock()
		f.city.beadStores = map[string]beads.Store{name: cache}
		f.city.rigStoresGen++
		f.city.mu.Unlock()
	}
	for name, h := range map[string]func(f *alertFixture) hold{
		"paused": func(f *alertFixture) hold {
			closed := &atomic.Bool{}
			paused(f, "orchard", closed)
			return hold{func(*alertFixture) { closed.Store(true) }, func(*alertFixture) { closed.Store(false) }}
		},
		"city suspended with its sessions running": func(*alertFixture) hold {
			return hold{func(f *alertFixture) { f.city.suspendCity(true) }, func(f *alertFixture) { f.city.suspendCity(false) }}
		},
		"rig suspended": func(*alertFixture) hold {
			return hold{func(f *alertFixture) { f.city.suspendRig("orchard", true) }, func(f *alertFixture) { f.city.suspendRig("orchard", false) }}
		},
	} {
		t.Run(name+" before the alert", func(t *testing.T) {
			f := newAlertFixture(t, "orchard")
			h := h(f)
			f.fail("answered 503", "orchard")
			f.at(4 * time.Minute)
			h.stop(f)
			for d := 5 * time.Minute; d <= 30*time.Minute; d += 5 * time.Minute {
				f.at(d)
			}
			h.resume(f)
			f.fail("answered 503", "orchard")
			f.at(35*time.Minute - time.Second)
			f.wantLines()
			f.at(35 * time.Minute)
			f.wantDelivered("gc: no answer since 08:42 from stores of city alpha: orchard. Last error: answered 503.")
		})
		t.Run(name+" after the alert", func(t *testing.T) {
			f := newAlertFixture(t, "orchard")
			h := h(f)
			f.fail("answered 503", "orchard")
			f.at(5 * time.Minute)
			f.wantDelivered(silentOrchard)
			h.stop(f)
			f.at(10 * time.Minute)
			h.resume(f)
			f.answer("orchard")
			f.at(11 * time.Minute)
			f.wantDelivered(silentOrchard)
		})
	}
}

func TestStoreAlertForgetsARemovedRig(t *testing.T) {
	for name, after := range map[string]time.Duration{"before the alert": 4 * time.Minute, "after the alert": 5 * time.Minute} {
		t.Run(name, func(t *testing.T) {
			f := newAlertFixture(t, "orchard")
			f.fail("answered 503", "orchard")
			f.at(after)
			before := f.lines()
			f.wantDelivered(before...)
			cfg := *f.city.Config()
			cfg.Rigs = nil
			f.city.update(&cfg, f.sp)
			f.at(10 * time.Minute)
			f.wantDelivered(before...)
			if _, kept := f.records[storeAlertKey{f.city.cityPath, storeAlertRigStore("orchard")}]; kept {
				t.Error("the record of a removed rig is kept")
			}
		})
	}
}

// TestStoreAlertAfterARigCacheBuiltWhileSuspended: a rig that was silent,
// suspended, rebuilt and resumed has nothing left of its old silence.
func TestStoreAlertAfterARigCacheBuiltWhileSuspended(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	f.fail("answered 503", "orchard")
	f.city.suspendRig("orchard", true)
	f.at(time.Minute)
	f.city.reload()
	f.at(30 * time.Minute)
	f.city.suspendRig("orchard", false)
	f.city.reload()
	f.at(40 * time.Minute)
	f.wantLines()
}

// TestStoreAlertOfACityThatDoesNotStart drives a registry through the phases of
// starts that fail, as the supervisor does.
func TestStoreAlertOfACityThatDoesNotStart(t *testing.T) {
	const initError = "init: bead store: answered 503"
	stuck := "gc: city alpha has not started since 08:12. Last error: " + initError + "."

	t.Run("stuck in a phase", func(t *testing.T) {
		for _, status := range []string{"starting_bead_store", "opening_controller_state"} {
			f := newAlertFixture(t)
			f.phase("loading_config", "", 0)
			f.at(0)
			f.phase(status, "", 0)
			f.check(f.ctx)
			f.at(5*time.Minute - time.Second)
			f.wantLines()
			f.at(5 * time.Minute)
			f.at(10 * time.Minute)
			f.wantDelivered("gc: city alpha has not started since 08:12. There has been no answer yet.")
			list := f.events()
			if len(list) != 1 || list[0].Subject != "alpha" || !strings.Contains(string(list[0].Payload), "the city has not started since 2026-03-04T08:12:00Z") {
				t.Fatalf("%s: events = %+v", status, list)
			}
		}
	})

	t.Run("failing again and again, until the store answers", func(t *testing.T) {
		f := newAlertFixture(t)
		for _, d := range []time.Duration{0, time.Minute, 4 * time.Minute} {
			f.phase("loading_config", "", 0)
			f.at(d)
			f.phase("starting_bead_store", "", 0)
			f.at(d)
			f.phase("", initError, 0)
			f.at(d + 10*time.Second)
		}
		f.wantLines()
		f.phase("starting_bead_store", "", 0)
		f.at(5 * time.Minute)
		f.wantDelivered(stuck)

		// The start gets past its stores, and the city runs. Only an answer of
		// its store is a recovery.
		f.phase("building_city_runtime", "", 0)
		f.at(6 * time.Minute)
		f.run()
		f.at(7 * time.Minute)
		f.wantDelivered(stuck)
		f.answer("city")
		f.at(8 * time.Minute)
		f.wantDelivered(stuck, "gc: stores of city alpha answer again since 08:19: city (7m0s).")
	})

	t.Run("past its stores before the alert", func(t *testing.T) {
		f := newAlertFixture(t)
		f.phase("starting_bead_store", "", 0)
		f.at(0)
		f.phase("creating_session_provider", "", 0)
		f.at(4 * time.Minute)
		f.phase("opening_controller_state", "", 0)
		f.at(6 * time.Minute)
		f.at(10 * time.Minute)
		f.wantLines()
	})

	t.Run("failing for another reason", func(t *testing.T) {
		f := newAlertFixture(t)
		f.phase("", "city runtime: no provider", 0)
		f.at(0)
		f.at(time.Hour)
		f.phase("", initError, 3) // The folder is gone.
		f.at(2 * time.Hour)
		f.at(3 * time.Hour)
		f.wantLines()
	})

	t.Run("suspended", func(t *testing.T) {
		f := newAlertFixture(t)
		f.city.suspendCity(true)
		f.phase("", initError, 0)
		f.at(0)
		f.at(5 * time.Minute)
		f.city.suspendCity(false)
		f.at(10*time.Minute - time.Second)
		f.wantLines()
		f.at(10 * time.Minute)
		f.wantLines() // The new record starts at the first check after the hold.
		f.at(15 * time.Minute)
		if got := f.lines(); len(got) != 1 {
			t.Fatalf("announced = %q, want one", got)
		}
	})
}

// TestStoreAlertOverARestartOfTheCity: a city that is stopped for a restart is
// in no list of the supervisor but its registry.
func TestStoreAlertOverARestartOfTheCity(t *testing.T) {
	f := newAlertFixture(t)
	f.fail("answered 503", "city")
	f.at(4 * time.Minute)
	f.registry.Remove(f.city.cityPath)
	f.at(4*time.Minute + 30*time.Second)
	f.city.cityBeadStore = f.city.cache("city", f.time)
	f.run()
	// The first scan since the restart is running, and may be a healthy one.
	f.at(6 * time.Minute)
	f.wantLines()
	f.fail("answered 503", "city")
	f.check(f.ctx)
	f.wantDelivered(silentCity)

	f.registry.Remove(f.city.cityPath)
	f.check(f.ctx)
	if len(f.records) != 1 {
		t.Fatalf("records of a registered city = %v, want one", f.records)
	}
	if err := f.reg.Unregister(f.city.cityPath); err != nil {
		t.Fatal(err)
	}
	f.check(f.ctx)
	if len(f.records) != 0 {
		t.Fatalf("records of a city that is gone = %v", f.records)
	}
	f.wantDelivered(silentCity)
}

func TestStoreAlertOfACityStoreThatCouldNotBeOpened(t *testing.T) {
	f := newAlertFixture(t)
	f.city.cityBeadStore = nil
	f.at(5*time.Minute - time.Second)
	f.wantLines()
	f.at(5 * time.Minute)
	f.wantDelivered("gc: no answer since 08:12 from stores of city alpha: city. Last error: the store could not be opened.")
}

// TestStoreAlertDeliveryProblems: each keeps the message from the session, is
// logged once per outage, and not again for the recovery.
func TestStoreAlertDeliveryProblems(t *testing.T) {
	for name, tc := range map[string]struct {
		breakIt func(f *alertFixture)
		want    string
	}{
		"session not running": {(*alertFixture).stopSession, "is not running"},
		"send fails": {func(f *alertFixture) {
			f.sp.NudgeErrors = map[string]error{f.session: errors.New("no such pane")}
		}, "no such pane"},
		"unknown session": {func(f *alertFixture) { f.city.cfg.Daemon.StoreAlertTo = "nobody" }, `store_alert_to "nobody" is not a configured named session`},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAlertFixture(t)
			tc.breakIt(f)
			f.fail("answered 503", "city")
			f.awaitTries(3, func() { f.at(5 * time.Minute) })
			f.awaitTries(5, func() {
				f.answer("city")
				f.check(f.ctx)
			})
			if got := f.problems(); len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Fatalf("problems = %q, want one with %q", got, tc.want)
			}
			if got := f.lines(); len(got) != 2 {
				t.Fatalf("announced = %q, want the silence and the recovery", got)
			}
		})
	}
}

func TestStoreAlertIsSentAgain(t *testing.T) {
	f := newAlertFixture(t)
	f.stopSession()
	f.fail("answered 503", "city")
	f.awaitTries(2, func() { f.at(5 * time.Minute) })
	f.startSession()
	f.wantDelivered(silentCity)
}

// TestStoreAlertDropsAMessageThatIsNoLongerTrue: a recovery says it all, and a
// suspended store says nothing.
func TestStoreAlertDropsAMessageThatIsNoLongerTrue(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	// The first try fails, but only once everything below has happened.
	entered, release := make(chan struct{}), make(chan struct{})
	f.recipient = func(string) (runtime.Provider, string, error) {
		select {
		case <-release:
			return f.sp, f.session, nil
		default:
			close(entered)
			<-release
			return nil, "", errors.New("no provider")
		}
	}
	f.fail("answered 503", "orchard")
	f.at(5 * time.Minute)
	awaitClose(t, entered, "the first try")
	f.city.suspendRig("orchard", true)
	f.at(6 * time.Minute)
	f.fail("answered 503", "city")
	f.at(11 * time.Minute)
	f.answer("city")
	f.check(f.ctx)
	close(release)
	awaitCond(t, func() bool { return len(f.messages()) > 0 }, "the recovery message")
	if got, want := f.messages(), []string{"gc: stores of city alpha answer again since 08:23: city (5m0s)."}; !slices.Equal(got, want) {
		t.Fatalf("messages = %q, want %q", got, want)
	}
}

func TestStoreAlertWithoutARecipient(t *testing.T) {
	f := newAlertFixture(t)
	f.city.cfg.Daemon.StoreAlertTo = ""
	f.fail("answered 503", "city")
	f.awaitTries(1, func() { f.at(5 * time.Minute) })
	f.awaitTries(1, func() {
		f.answer("city")
		f.check(f.ctx)
	})
	if got := f.events(); len(got) != 2 {
		t.Fatalf("events = %+v, want two", got)
	}
	if got := f.problems(); len(got) != 0 || len(f.messages()) != 0 {
		t.Fatalf("problems = %q, messages = %q, want none", got, f.messages())
	}
}

// slowNudger delivers a message only when the test lets it.
type slowNudger struct {
	*runtime.Fake
	release chan struct{}
}

func (p slowNudger) Nudge(name string, content []runtime.ContentBlock) error {
	<-p.release
	return p.Fake.Nudge(name, content)
}

// TestStoreAlertSlowSendIsNotRepeated: a send that takes too long may still
// arrive. The recovery, queued behind it, shows that nothing came in between.
func TestStoreAlertSlowSendIsNotRepeated(t *testing.T) {
	f := newAlertFixture(t)
	slow := slowNudger{Fake: f.sp, release: make(chan struct{})}
	f.recipient = func(string) (runtime.Provider, string, error) { return slow, f.session, nil }
	f.sendLimit = time.Millisecond
	f.fail("answered 503", "city")
	f.at(5 * time.Minute)
	awaitCond(t, func() bool { return len(f.problems()) == 1 }, "the line about the delay")
	f.answer("city")
	f.check(f.ctx)
	close(slow.release)
	f.wantDelivered(silentCity, "gc: stores of city alpha answer again since 08:17: city (5m0s).")
}

// TestStoreAlertWaitsForNoDisk: the events of a city whose drive hangs hold up
// neither the check nor, for longer than eventWait, the message.
func TestStoreAlertWaitsForNoDisk(t *testing.T) {
	f := newAlertFixture(t)
	release, record := make(chan struct{}), f.record
	f.record = func(city storeAlertCity, list []events.Event) {
		<-release
		record(city, list)
	}
	defer close(release)
	f.eventWait = time.Millisecond
	f.fail("answered 503", "city")
	f.at(5 * time.Minute)
	f.wantDelivered(silentCity)
}

// TestStoreAlertCallsNoStore: with every store failing, 100 checks and a
// delivered message add no read to those of the caches.
func TestStoreAlertCallsNoStore(t *testing.T) {
	f := newAlertFixture(t, "orchard")
	f.fail("answered 503", "city", "orchard")
	reads := func() int { return f.city.stores["city"].readCount() + f.city.stores["orchard"].readCount() }
	before := reads()
	if before == 0 {
		t.Fatal("the caches read nothing, so the test counts nothing")
	}
	for i := range 100 {
		f.at(time.Duration(i) * 10 * time.Second)
	}
	f.wantDelivered("gc: no answer since 08:12 from stores of city alpha: city, orchard. Last error: answered 503.")
	if got := reads(); got != before {
		t.Fatalf("100 checks made %d reads", got-before)
	}
	// Nor does the message use gc's queue, which is made of beads and files.
	if _, err := os.Stat(filepath.Join(f.city.cityPath, ".gc", "nudges")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the alert used the nudge queue: %v", err)
	}
}

// TestStoreAlertsOfASupervisor goes the whole way with nothing but what the
// supervisor starts, on the real clock.
func TestStoreAlertsOfASupervisor(t *testing.T) {
	oldInterval := storeAlertCheckInterval
	storeAlertCheckInterval = time.Millisecond
	t.Cleanup(func() { storeAlertCheckInterval = oldInterval })
	f := newAlertFixture(t)
	f.city.cityBeadStore = beads.NewCachingStoreForTest(f.city.stores["city"], nil,
		beads.WithSilence(beads.StoreSilence{Since: time.Now().Add(-time.Hour), LastError: "answered 503"}))
	log := newSyncBuffer()
	stop := startStoreAlerts(context.Background(), f.reg, f.registry, log)
	defer stop()
	awaitCond(t, func() bool { return len(f.messages()) == 1 }, "the message")
	f.answer("city")
	awaitCond(t, func() bool { return len(f.messages()) == 2 }, "the recovery message")
	got := f.messages()
	if !strings.HasSuffix(got[0], "from stores of city alpha: city. Last error: answered 503.") || !strings.HasSuffix(got[1], ": city (1h0m0s).") {
		t.Fatalf("messages = %q; log:\n%s", got, log.String())
	}
	list, err := events.ReadFiltered(filepath.Join(f.city.cityPath, ".gc", "events.jsonl"), events.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].Type != events.StoreDegraded || list[1].Type != events.StoreRecovered {
		t.Fatalf("events = %+v", list)
	}
}

// TestStoreAlertsAreStartedBySupervisor fails when runSupervisor no longer
// starts the alerts, or starts them after the first city: nothing else would
// notice, because the feature is silent as long as every store answers.
func TestStoreAlertsAreStartedBySupervisor(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "cmd_supervisor.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	first := make(map[string]token.Pos)
	for _, decl := range file.Decls {
		function, ok := decl.(*ast.FuncDecl)
		if !ok || function.Name.Name != "runSupervisor" {
			continue
		}
		ast.Inspect(function.Body, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				if name, ok := call.Fun.(*ast.Ident); ok && first[name.Name] == token.NoPos {
					first[name.Name] = call.Pos()
				}
			}
			return true
		})
	}
	alerts, reconcile := first["startStoreAlerts"], first["safeReconcile"]
	if alerts == token.NoPos || reconcile == token.NoPos || alerts > reconcile {
		t.Fatalf("runSupervisor must call startStoreAlerts before its first safeReconcile; positions %d and %d", alerts, reconcile)
	}
}
