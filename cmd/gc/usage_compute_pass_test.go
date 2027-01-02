package main

import (
	"context"
	"io"
	"maps"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/usage"
)

// blockingSink stands for a file on a drive that hangs: every Record reports
// on begun, then waits until release is closed. A nil release never blocks.
type blockingSink struct {
	begun   chan struct{}
	release chan struct{}

	mu    sync.Mutex
	facts []usage.Fact
}

func newBlockingSink() *blockingSink {
	return &blockingSink{begun: make(chan struct{}, 100), release: make(chan struct{})}
}

func (s *blockingSink) Record(_ context.Context, fact usage.Fact) error {
	s.begun <- struct{}{}
	if s.release != nil {
		<-s.release
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.facts = append(s.facts, fact)
	return nil
}

func (s *blockingSink) recorded() []usage.Fact {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]usage.Fact(nil), s.facts...)
}

type panickingSink struct{}

func (panickingSink) Record(context.Context, usage.Fact) error { panic("broken transcript") }

// awaitUsagePass waits until no usage pass of cr runs.
func awaitUsagePass(t *testing.T, cr *CityRuntime) {
	t.Helper()
	awaitCond(t, func() bool { return !cr.computeFactsRunning.Load() }, "the end of the usage pass")
}

func asleepSessionMeta(name string) map[string]string {
	return map[string]string{
		"state": "asleep", "session_name": name, "awake_started_at": liveSweepStart().Format(time.RFC3339),
	}
}

// Kills: any of the three call sites counting on the tick again, a second pass
// started beside a running one, and a pass not counted as store work. While
// the sink hangs, three ticks (or phase runs) in a row return, one count has
// begun and the city keeps its stores; once it is released, a later pass
// counts again.
func TestTickDoesNotWaitForTheUsagePass(t *testing.T) {
	for _, tc := range []struct {
		name string
		// closedRow puts the due interval on a closed row, which the session
		// reconciler of the legacy tick leaves alone.
		closedRow bool
		tick      func(cr *CityRuntime, rows *sessionBeadSnapshot)
	}{
		{name: "legacy tick", closedRow: true, tick: func(cr *CityRuntime, rows *sessionBeadSnapshot) {
			cr.beadReconcileTick(context.Background(), cr.newSeatWork(), DesiredStateResult{}, rows, nil, false)
		}},
		{name: "v2 tick", tick: func(cr *CityRuntime, rows *sessionBeadSnapshot) {
			cr.runTickPhases(&tickPass{ctx: context.Background(), sessionBeads: rows}, beadReconcileMaintenancePhases)
		}},
		{name: "v2 boot", tick: func(cr *CityRuntime, rows *sessionBeadSnapshot) {
			cr.runTickPhases(&tickPass{ctx: context.Background(), sessionBeads: rows}, bootBeadReconcileMaintenancePhases)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := asleepSessionMeta("worker")
			if tc.closedRow {
				meta["state"] = "active"
				maps.Copy(meta, session.UsageClosePatch(time.Now()))
			}
			h := newLiveSweepHarness(t, t.TempDir(), meta)
			h.cr.rec, h.cr.stdout, h.cr.logPrefix = events.Discard, io.Discard, "gc test"
			h.cr.sessionDrains = newDrainTracker()
			sink := newBlockingSink()
			h.cr.cs.usageSink = sink
			var open []beads.Bead
			if tc.closedRow {
				if err := h.store.Close(h.beadID); err != nil {
					t.Fatal(err)
				}
			} else {
				row, err := h.store.Get(h.beadID)
				if err != nil {
					t.Fatal(err)
				}
				open = append(open, row)
			}

			ticks := make(chan struct{})
			go func() {
				defer close(ticks)
				for range 3 {
					tc.tick(h.cr, newSessionBeadSnapshot(open))
				}
			}()
			var release sync.Once
			free := func() { release.Do(func() { close(sink.release) }) }
			defer free()
			awaitClose(t, ticks, "three ticks while the usage sink hangs")
			awaitClose(t, sink.begun, "the count beside the tick")
			if got := len(sink.begun); got != 0 {
				t.Fatalf("%d more counts began while the first still runs", got)
			}
			if !h.cr.cs.storeWorkInFlight() {
				t.Error("a running usage pass is not counted as store work: a suspended city would retire its stores")
			}

			free()
			awaitUsagePass(t, h.cr)
			if h.cr.cs.storeWorkInFlight() {
				t.Error("store work is still counted after the usage pass ended")
			}
			later := h.addSession(t, asleepSessionMeta("later"))
			h.cr.startDueComputeFacts(context.Background(), []session.Info{later}, true)
			awaitUsagePass(t, h.cr)
			facts := sink.recorded()
			if len(facts) != 2 || facts[0].SessionID != h.beadID || facts[1].SessionID != later.ID {
				t.Fatalf("facts = %+v, want one of %s and then one of %s from a later pass", facts, h.beadID, later.ID)
			}
		})
	}
}

// Kills: a panic in the pass ending the process, lost without a log line, or
// leaving the lane or the store-work count held forever.
func TestUsagePassSurvivesAPanic(t *testing.T) {
	h := newLiveSweepHarness(t, t.TempDir(), asleepSessionMeta("worker"))
	stderr := &synchronizedBuffer{}
	h.cr.stderr = stderr
	h.cr.cs.usageSink = panickingSink{}
	h.cr.startDueComputeFacts(context.Background(), []session.Info{h.info}, false)
	awaitUsagePass(t, h.cr)
	if n := strings.Count(stderr.String(), "usage: counting panicked: broken transcript\n"); n != 1 {
		t.Fatalf("the panic was logged %d times, want once: %q", n, stderr.String())
	}
	if h.cr.cs.storeWorkInFlight() {
		t.Error("store work is still counted after the panic")
	}

	sink := &blockingSink{begun: make(chan struct{}, 1)}
	h.cr.cs.usageSink = sink
	h.cr.startDueComputeFacts(context.Background(), []session.Info{h.info}, false)
	awaitUsagePass(t, h.cr)
	if got := len(sink.recorded()); got != 1 {
		t.Fatalf("the pass after the panic recorded %d facts, want 1", got)
	}
}

// gatedGetStore blocks the first Get until release is closed, after reporting
// it on begun.
type gatedGetStore struct {
	beads.Store
	once    sync.Once
	begun   chan struct{}
	release chan struct{}
}

func (s *gatedGetStore) Get(id string) (beads.Bead, error) {
	s.once.Do(func() {
		close(s.begun)
		<-s.release
	})
	return s.Store.Get(id)
}

// Kills: a pass reading a runtime field that a reload replaces. The reload is
// published while the pass waits on its first row, before it built its worker
// factory; the pass still counts under the config it started with. With -race
// an unsynchronized read of the replaced fields fails as well.
func TestUsagePassEndsOnTheValuesItStartedWith(t *testing.T) {
	cityPath := t.TempDir()
	tomlPath := filepath.Join(cityPath, "city.toml")
	writeCityRuntimeConfig(t, tomlPath, "fake")
	cfg, revision := loadCityRuntimeControllerConfig(t, cityPath)
	sp := runtime.NewFake()
	mem := beads.NewMemStore()
	store := &gatedGetStore{Store: mem, begun: make(chan struct{}), release: make(chan struct{})}
	cs := newControllerState(context.Background(), cfg, sp, events.NewFake(), "test-city", cityPath)
	sink := &blockingSink{begun: make(chan struct{}, 100)}
	cs.cityBeadStore, cs.usageSink = store, sink
	cr := &CityRuntime{cfg: cfg, sp: sp, dops: newDrainOps(sp), cs: cs, cityName: "test-city", cityPath: cityPath, stderr: io.Discard}
	h := liveSweepHarness{cr: cr, store: mem}
	infos := []session.Info{h.addSession(t, asleepSessionMeta("first")), h.addSession(t, asleepSessionMeta("second"))}

	cr.startDueComputeFacts(context.Background(), infos, false)
	awaitClose(t, store.begun, "the pass's first read")
	nextCfg, _ := loadCityRuntimeControllerConfig(t, cityPath)
	nextCfg.Session.Provider = "after-reload"
	nextSP := runtime.NewFake()
	accepted := cr.publishRuntimeConfig(nextCfg, nextSP, newDrainOps(nextSP), revision)
	close(store.release)
	awaitUsagePass(t, cr)
	if !accepted {
		t.Fatal("the config publication was rejected")
	}

	facts := sink.recorded()
	if len(facts) != 2 {
		t.Fatalf("recorded %d facts, want one per session: %+v", len(facts), facts)
	}
	for _, f := range facts {
		if f.Runtime != "fake" {
			t.Errorf("fact of session %s names runtime %q, want the one the pass started with (fake)", f.SessionID, f.Runtime)
		}
	}
}

// Kills: the formula lookup of a pass reading the runtime's stores or config
// when it is first used. Both lookups happen after a reload replaced the city
// store, the rig store and the config, and still read the stores the pass
// started with.
func TestUsagePassResolvesFormulasOverItsOwnStores(t *testing.T) {
	newStores := func(title string) (city, alpha beads.Store, cityID, alphaID string) {
		t.Helper()
		city, alpha = beads.NewMemStore(), beads.NewMemStoreFrom(9000, nil, nil)
		var ids []string
		for _, store := range []beads.Store{city, alpha} {
			b, err := store.Create(beads.Bead{Title: title})
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, b.ID)
		}
		return city, alpha, ids[0], ids[1]
	}
	city, alpha, cityID, alphaID := newStores("before")
	cs := &controllerState{
		cityBeadStore: city, beadStores: map[string]beads.Store{"alpha": alpha},
		usageSink: &blockingSink{}, cityName: "demo", cityPath: t.TempDir(),
	}
	cfg := &config.City{Rigs: []config.Rig{{Name: "alpha", Path: t.TempDir(), Prefix: "gc"}}}
	cr := &CityRuntime{cs: cs, cfg: cfg, sp: runtime.NewFake(), cityName: "demo", cityPath: cs.cityPath, stderr: io.Discard}

	pass := cr.newComputeFactsPass()
	if pass == nil {
		t.Fatal("no usage pass over a city with a sink and a store")
	}
	nextCity, nextAlpha, nextCityID, nextAlphaID := newStores("after")
	if nextCityID != cityID || nextAlphaID != alphaID {
		t.Fatalf("the replaced stores mint %s and %s, want the same ids %s and %s", nextCityID, nextAlphaID, cityID, alphaID)
	}
	cs.cityBeadStore, cs.beadStores = nextCity, map[string]beads.Store{"alpha": nextAlpha}
	cr.cfg = &config.City{}

	for _, id := range []string{alphaID, cityID} {
		got, err := pass.resolveFormulaBead(id)
		if err != nil || got.Title != "before" {
			t.Errorf("resolving %s after the reload = %q, %v, want the row of the store the pass started with", id, got.Title, err)
		}
	}
}

// Kills: a pass that hung while it settled a close clearing the markers of the
// session's next close, whose interval would then never be counted. The pass
// hangs on the first close's compute fact; meanwhile the session is reopened,
// started and closed again. The new close's markers stay, and the next pass
// counts its interval.
func TestUsagePassKeepsTheMarkersOfANewerClose(t *testing.T) {
	env := newReconcilerTestEnv(t)
	t3 := time.Now().UTC().Truncate(time.Second)
	t0, t1, t2 := t3.Add(-30*time.Minute), t3.Add(-20*time.Minute), t3.Add(-5*time.Minute)
	workDir, codexRoot := t.TempDir(), t.TempDir()
	writeCodexRolloutForSweepAt(t, codexRoot, t0, workDir, codexSweepSessionKey, [][3]int{{150, 100, 50}})
	id := awakeCodexSession(t, env, t0, workDir)
	closeAt := func(at time.Time) {
		t.Helper()
		if err := env.store.SetMetadataBatch(id, session.ClosePatch(at, "dead-runtime")); err != nil {
			t.Fatal(err)
		}
		if err := env.store.Close(id); err != nil {
			t.Fatal(err)
		}
	}
	closeAt(t1)
	cr, _ := newClosedUsageRuntime(t, env.store, codexRoot)
	now := t3
	cr.usageNow = func() time.Time { return now }
	sink := newBlockingSink()
	cr.cs.usageSink = sink
	cr.startDueComputeFacts(context.Background(), nil, false)
	awaitClose(t, sink.begun, "the count of the first close")

	closed, err := env.store.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.Reopen(id); err != nil {
		t.Fatal(err)
	}
	if err := env.store.SetMetadataBatch(id, reopenNamedSessionBatch(closed, "active", t2)); err != nil {
		t.Fatal(err)
	}
	if err := env.store.SetMetadata(id, "awake_started_at", t2.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	closeAt(t3)
	close(sink.release)
	awaitUsagePass(t, cr)

	got, err := env.store.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if pending, at := got.Metadata[session.MetadataKeyUsageClosePending], got.Metadata[session.MetadataKeyUsageClosedAt]; pending != "true" || at != t3.Format(time.RFC3339Nano) {
		t.Fatalf("the newer close's markers = pending %q, closed at %q, want true and %s", pending, at, t3.Format(time.RFC3339Nano))
	}
	now = t3.Add(liveModelSweepMinInterval)
	cr.startDueComputeFacts(context.Background(), nil, false)
	awaitUsagePass(t, cr)
	facts := sink.recorded()
	if len(facts) != 2 || facts[0].WallSeconds != 600 || facts[1].WallSeconds != 300 {
		t.Fatalf("facts = %+v, want the first interval (600s) and then the second (300s)", facts)
	}
}

// Kills: the clears that account nothing left without the same check. The pass
// lists closed rows up to a page at a time and may hang on an earlier one, so
// these rows can be just as old.
func TestClearUsageCloseMarkersKeepsWhatItCannotConfirm(t *testing.T) {
	read := time.Now().UTC()
	for _, tc := range []struct {
		name     string
		closedAt time.Time
		wrap     func(beads.Store) beads.Store
		cleared  bool
	}{
		{name: "the same close", closedAt: read, cleared: true},
		{name: "a newer close", closedAt: read.Add(time.Minute)},
		{name: "the read fails", closedAt: read, wrap: func(s beads.Store) beads.Store { return unreadableStore{Store: s} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := beads.NewMemStore()
			stale, err := mem.Create(beads.Bead{Title: "s", Metadata: map[string]string(session.UsageClosePatch(read))})
			if err != nil {
				t.Fatal(err)
			}
			if err := mem.SetMetadataBatch(stale.ID, session.UsageClosePatch(tc.closedAt)); err != nil {
				t.Fatal(err)
			}
			var store beads.Store = mem
			if tc.wrap != nil {
				store = tc.wrap(mem)
			}
			clearUsageCloseMarkers(beads.SessionStore{Store: store}, stale, func(string, ...any) {})
			got, err := mem.Get(stale.ID)
			if err != nil {
				t.Fatal(err)
			}
			if cleared := got.Metadata[session.MetadataKeyUsageClosePending] == ""; cleared != tc.cleared {
				t.Errorf("markers cleared = %t, want %t", cleared, tc.cleared)
			}
		})
	}
}
