package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/rollout/gate"
)

// wrappedCacheScope is one published store of a controller state, the city's
// or a rig's: a cache under the bead policy layer, as production builds it.
// No background loop runs: the state's context can't be canceled, so only the
// test re-scans, and a cached read shows what the events alone did.
type wrappedCacheScope struct {
	cs       *controllerState
	ep       *events.Fake
	cityPath string
	backing  *beads.SQLiteStore
	store    beads.Store
	cache    *beads.CachingStore

	plain, blocked, blocker string
}

// forEachWrappedCacheScope runs test for the city store and for the store of
// the rig alpha.
func forEachWrappedCacheScope(t *testing.T, test func(t *testing.T, s *wrappedCacheScope)) {
	t.Helper()
	for _, scope := range []string{"city", "alpha"} {
		t.Run(scope, func(t *testing.T) { test(t, newWrappedCacheScope(t, scope)) })
	}
}

func newWrappedCacheScope(t *testing.T, scope string) *wrappedCacheScope {
	t.Helper()
	clearGCEnv(t)
	t.Setenv("GC_BEADS", "bd")
	cityPath := t.TempDir()
	rigPath := filepath.Join(cityPath, "alpha")
	for _, dir := range []string{filepath.Join(cityPath, ".gc"), rigPath} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cfg := &config.City{
		Workspace: config.Workspace{Name: "test-city", Prefix: "hq"},
		Rigs:      []config.Rig{{Name: "alpha", Path: rigPath, Prefix: "al"}},
	}
	s := &wrappedCacheScope{ep: events.NewFake(), cityPath: cityPath}
	cityBacking, rigBacking := openWrappedScopeBacking(t, "hq"), openWrappedScopeBacking(t, "al")
	s.backing = cityBacking
	if scope != "city" {
		s.backing = rigBacking
	}
	s.plain, s.blocked, s.blocker = s.seed(t, "plain"), s.seed(t, "blocked"), s.seed(t, "blocker")
	if err := s.backing.DepAdd(s.blocked, s.blocker, "blocks"); err != nil {
		t.Fatal(err)
	}

	prevCity, prevRig, prevDispatch := newControllerStateOpenCityStore, controllerStateOpenRigStoreAtForCity, beadCloseAutocloseDispatch
	t.Cleanup(func() {
		newControllerStateOpenCityStore, controllerStateOpenRigStoreAtForCity, beadCloseAutocloseDispatch = prevCity, prevRig, prevDispatch
	})
	newControllerStateOpenCityStore = func(string, gate.Mode, beads.NativeTransportMode) (beads.StoreOpenResult, error) {
		return beads.StoreOpenResult{Store: wrapStoreWithBeadPolicies(cityBacking, cfg)}, nil
	}
	controllerStateOpenRigStoreAtForCity = func(context.Context, beads.StoreOpenOptions) (beads.StoreOpenResult, error) {
		return beads.StoreOpenResult{Store: rigBacking}, nil
	}
	beadCloseAutocloseDispatch = func(fn func()) { fn() }

	s.cs = newControllerStateWithRoutes(context.Background(), nil, cfg, nil, s.ep, "test-city", cityPath)
	s.store = s.cs.CityBeadStore()
	if scope != "city" {
		s.store = s.cs.BeadStore("alpha")
	}
	inner, _, wrapped := unwrapBeadPolicyStore(s.store)
	cache, cached := inner.(*beads.CachingStore)
	if !wrapped || !cached {
		t.Fatalf("the published store is %T over %T, want the policy layer over a cache", s.store, inner)
	}
	s.cache = cache
	if err := cache.Prime(context.Background()); err != nil {
		t.Fatalf("Prime: %v", err)
	}
	s.expectRescan(t, "before any event")
	return s
}

func openWrappedScopeBacking(t *testing.T, prefix string) *beads.SQLiteStore {
	t.Helper()
	opened, err := beads.OpenSQLiteStore(t.TempDir(), beads.WithSQLiteStoreIDPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	store := opened.(*beads.SQLiteStore)
	t.Cleanup(func() { _ = store.CloseStore() })
	return store
}

func (s *wrappedCacheScope) seed(t *testing.T, title string) string {
	t.Helper()
	b, err := s.backing.Create(beads.Bead{Title: title, Type: "task"})
	if err != nil {
		t.Fatal(err)
	}
	return b.ID
}

// cachedRow is the cache's own row for a bead that isn't closed. It never
// reads the store.
func (s *wrappedCacheScope) cachedRow(t *testing.T, id string) (beads.Bead, bool) {
	t.Helper()
	for _, status := range []string{"open", "in_progress"} {
		rows, ok := s.cache.CachedList(beads.ListQuery{Status: status})
		if !ok {
			t.Fatalf("the cache declined a cached list of %s rows", status)
		}
		for _, row := range rows {
			if row.ID == id {
				return row, true
			}
		}
	}
	return beads.Bead{}, false
}

// recorded returns "type subject" for the bead events recorded from cursor on.
func (s *wrappedCacheScope) recorded(cursor int) []string {
	var got []string
	for _, evt := range s.ep.Events[cursor:] {
		if strings.HasPrefix(evt.Type, "bead.") {
			got = append(got, evt.Type+" "+evt.Subject)
		}
	}
	return got
}

// expectRescan re-scans once and compares what that announces.
func (s *wrappedCacheScope) expectRescan(t *testing.T, when string, want ...string) {
	t.Helper()
	cursor := len(s.ep.Events)
	s.cache.ReconcileNowForTest()
	if got := s.recorded(cursor); !slices.Equal(got, want) {
		t.Errorf("a re-scan (%s) announced %v, want %v", when, got, want)
	}
}

// Kills: the watcher testing the published store for a cache, which the policy
// layer over it always fails, so that no event reaches a city's or a rig's
// cache (gas-ikvg.14); and an applied event that makes the next re-scan
// announce rows nobody changed (ga-yoix1).
func TestOutsideEventReachesAWrappedCache(t *testing.T) {
	for _, withEdges := range []bool{true, false} {
		name := "no dependencies key"
		if withEdges {
			name = "edges confirmed"
		}
		t.Run(name, func(t *testing.T) {
			forEachWrappedCacheScope(t, func(t *testing.T, s *wrappedCacheScope) {
				title := "changed elsewhere"
				for _, id := range []string{s.plain, s.blocked, s.blocker} {
					if err := s.backing.Update(id, beads.UpdateOpts{Title: &title}); err != nil {
						t.Fatal(err)
					}
					if row, _ := s.cachedRow(t, id); row.Title == title {
						t.Fatal("the cache has the new title before the event; the test can't show who brought it")
					}
					cursor := len(s.ep.Events)
					s.cs.applyBeadEventToStores(cliEventFor(t, s.backing, id, withEdges))
					if row, _ := s.cachedRow(t, id); row.Title != title {
						t.Errorf("cached %s reads %q after the event, want %q", id, row.Title, title)
					}
					if got := s.recorded(cursor); len(got) != 0 {
						t.Errorf("applying the event recorded %v", got)
					}
				}
				s.expectRescan(t, "after the events")
			})
		})
	}
}

// Kills: a claim or a close announced by gc's one-shot commands that the cache
// doesn't apply, or that costs other rows their ready verdict.
func TestOneShotClaimAndCloseReachAWrappedCache(t *testing.T) {
	forEachWrappedCacheScope(t, func(t *testing.T, s *wrappedCacheScope) {
		// The emitter the hook's claim and the close passthrough send with.
		emitter := &emittingClassStore{Store: s.backing, cityPath: s.cityPath}
		log := filepath.Join(s.cityPath, ".gc", "events.jsonl")
		applied := 0
		apply := func(wantType string) {
			t.Helper()
			all, err := events.ReadFiltered(log, events.Filter{})
			if err != nil {
				t.Fatal(err)
			}
			if len(all) != applied+1 || all[applied].Type != wantType {
				t.Fatalf("the emitter wrote %d events after %d, want one %s", len(all)-applied, applied, wantType)
			}
			s.cs.applyBeadEventToStores(all[applied])
			applied++
		}

		started, seat := "in_progress", "worker-1"
		for _, id := range []string{s.plain, s.blocker} {
			if err := emitter.Update(id, beads.UpdateOpts{Status: &started, Assignee: &seat}); err != nil {
				t.Fatal(err)
			}
			apply(events.BeadUpdated)
			if row, _ := s.cachedRow(t, id); row.Status != started || row.Assignee != seat {
				t.Errorf("cached %s = %s %q after the claim, want %s %q", id, row.Status, row.Assignee, started, seat)
			}
			s.expectRescan(t, "after the claim of "+id)
		}

		for _, tc := range []struct {
			id    string
			freed []string
		}{{s.plain, nil}, {s.blocker, []string{"bead.updated " + s.blocked}}} {
			if err := emitter.Close(tc.id); err != nil {
				t.Fatal(err)
			}
			apply(events.BeadClosed)
			if row, held := s.cachedRow(t, tc.id); held {
				t.Errorf("cached %s is still %s after its close", tc.id, row.Status)
			}
			s.expectRescan(t, "after the close of "+tc.id, tc.freed...)
			s.expectRescan(t, "once more")
		}
	})
}

// Kills: a cache that now gets its own events back, and announces them again.
func TestWrappedCacheIsQuietAboutItsOwnEvents(t *testing.T) {
	forEachWrappedCacheScope(t, func(t *testing.T, s *wrappedCacheScope) {
		cursor := len(s.ep.Events)
		feedBack := func(when, actor string) {
			t.Helper()
			fed := s.ep.Events[cursor:]
			end := len(s.ep.Events)
			if !slices.ContainsFunc(fed, func(e events.Event) bool { return e.Actor == actor }) {
				t.Fatalf("%s: no event by %s to apply again", when, actor)
			}
			feedBackBeadEvents(s.cs, s.ep, &cursor)
			if got := s.recorded(end); len(got) != 0 {
				t.Errorf("%s: applying them again recorded %v", when, got)
			}
			s.expectRescan(t, when)
			cursor = len(s.ep.Events)
		}

		title, started := "changed here", "in_progress"
		if err := s.store.Update(s.plain, beads.UpdateOpts{Title: &title, Status: &started}); err != nil {
			t.Fatal(err)
		}
		feedBack("own write", cacheLocalActor)

		title = "found by a re-scan"
		for _, id := range []string{s.plain, s.blocked} {
			if err := s.backing.Update(id, beads.UpdateOpts{Title: &title}); err != nil {
				t.Fatal(err)
			}
		}
		s.cache.ReconcileNowForTest()
		feedBack("own re-scan", cacheReconcileActor)
	})
}

// Kills: a close that an outside bead.updated brings, applied without its one
// bead.closed (autoclose would miss it), or announced again by its echo.
func TestOutsideUpdateThatClosesAnnouncesOneClose(t *testing.T) {
	forEachWrappedCacheScope(t, func(t *testing.T, s *wrappedCacheScope) {
		if err := s.backing.Close(s.plain); err != nil {
			t.Fatal(err)
		}
		cursor := len(s.ep.Events)
		s.cs.applyBeadEventToStores(cliEventFor(t, s.backing, s.plain, true))
		want := []string{"bead.closed " + s.plain}
		if got := s.recorded(cursor); !slices.Equal(got, want) {
			t.Fatalf("the event recorded %v, want %v", got, want)
		}
		end := len(s.ep.Events)
		feedBackBeadEvents(s.cs, s.ep, &cursor)
		if got := s.recorded(end); len(got) != 0 {
			t.Errorf("the close applied again recorded %v", got)
		}
		s.expectRescan(t, "after the close")
	})
}
