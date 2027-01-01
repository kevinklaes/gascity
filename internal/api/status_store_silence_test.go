package api

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
	"github.com/gastownhall/gascity/internal/suspensionstate"
)

// silentStore is a store whose cache says what the test wants, and that counts
// every read the status makes of it.
type silentStore struct {
	*beads.MemStore
	stats beads.CacheStats
	reads atomic.Int32
}

func (s *silentStore) Stats() beads.CacheStats { return s.stats }

func (s *silentStore) List(q beads.ListQuery) ([]beads.Bead, error) {
	s.reads.Add(1)
	return s.MemStore.List(q)
}

func (s *silentStore) Get(id string) (beads.Bead, error) {
	s.reads.Add(1)
	return s.MemStore.Get(id)
}

func (s *silentStore) Ready(q ...beads.ReadyQuery) ([]beads.Bead, error) {
	s.reads.Add(1)
	return s.MemStore.Ready(q...)
}

func silentFor(d time.Duration, err string) beads.CacheStats {
	return beads.CacheStats{FailingSince: time.Now().Add(-d), LastScanError: err}
}

// newSilenceState is a city with its own store and the rigs orchard and barn.
func newSilenceState(t *testing.T) (state *fakeState, city, barn, orchard *silentStore) {
	t.Helper()
	state = newFakeState(t)
	city, barn, orchard = &silentStore{MemStore: beads.NewMemStore()}, &silentStore{MemStore: beads.NewMemStore()}, &silentStore{MemStore: beads.NewMemStore()}
	state.cfg.Rigs = []config.Rig{{Name: "orchard", Path: "/tmp/orchard"}, {Name: "barn", Path: "/tmp/barn"}}
	state.cityBeadStore = city
	state.stores = map[string]beads.Store{"orchard": orchard, "barn": barn}
	return state, city, barn, orchard
}

// silenceLines are the lines about silent stores in a status, without the time.
func silenceLines(t *testing.T, state *fakeState, lite bool) []string {
	t.Helper()
	body := (&Server{state: state}).buildStatusBody(context.Background(), lite)
	var out []string
	for _, line := range body.PartialErrors {
		if name, rest, ok := strings.Cut(line, ": store silent since "); ok {
			_, err, _ := strings.Cut(rest, " (")
			out = append(out, name+" ("+err)
		}
	}
	if len(out) > 0 && !body.Partial {
		t.Error("the status names a silent store and isn't partial")
	}
	return out
}

func TestStatusNamesSilentStores(t *testing.T) {
	yes := true
	for _, tc := range []struct {
		name string
		set  func(state *fakeState, city, barn, orchard *silentStore)
		want []string
	}{
		{"none silent", func(*fakeState, *silentStore, *silentStore, *silentStore) {}, nil},
		{"not for long enough", func(_ *fakeState, city, _, _ *silentStore) {
			city.stats = silentFor(beads.StoreSilentAfter-time.Minute, "answered 503")
		}, nil},
		{"a rig", func(_ *fakeState, _, _, orchard *silentStore) {
			orchard.stats = silentFor(time.Hour, "answered 503")
		}, []string{"rig orchard (answered 503)"}},
		{"the city first, then the rigs by name", func(_ *fakeState, city, barn, orchard *silentStore) {
			orchard.stats = silentFor(time.Hour, "answered 503")
			barn.stats = beads.CacheStats{ScanStartedAt: time.Now().Add(-time.Hour)}
			city.stats = silentFor(time.Hour, "connection refused")
		}, []string{"city (connection refused)", "rig barn (no answer yet)", "rig orchard (answered 503)"}},
		{"a suspended rig", func(state *fakeState, _, barn, orchard *silentStore) {
			orchard.stats = silentFor(time.Hour, "answered 503")
			barn.stats = silentFor(time.Hour, "answered 503")
			if err := suspensionstate.SetRigSuspended(fsys.OSFS{}, state.cityPath, "orchard", &yes); err != nil {
				t.Fatal(err)
			}
		}, []string{"rig barn (answered 503)"}},
		{"a suspended city", func(state *fakeState, city, _, orchard *silentStore) {
			orchard.stats = silentFor(time.Hour, "answered 503")
			city.stats = silentFor(time.Hour, "answered 503")
			if err := suspensionstate.SetCitySuspended(fsys.OSFS{}, state.cityPath, &yes); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"a city store that couldn't be opened", func(state *fakeState, _, _, _ *silentStore) {
			state.cityBeadStore = nil
			state.startedAt = time.Now().Add(-time.Hour)
		}, []string{"city (the store could not be opened)"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, city, barn, orchard := newSilenceState(t)
			tc.set(state, city, barn, orchard)
			for _, lite := range []bool{false, true} {
				if got := silenceLines(t, state, lite); !slices.Equal(got, tc.want) {
					t.Errorf("lite %v: lines = %q, want %q", lite, got, tc.want)
				}
			}
		})
	}
}

func TestStatusStoreSilenceText(t *testing.T) {
	state, _, _, orchard := newSilenceState(t)
	now := time.Date(2026, 3, 4, 8, 54, 0, 0, time.UTC)
	orchard.stats = beads.CacheStats{FailingSince: now.Add(-42 * time.Minute), LastScanError: "answered 503"}
	got := statusStoreSilences(state.Stores(), nil, now, now)
	if want := []string{"rig orchard: store silent since 08:12 (answered 503)"}; !slices.Equal(got, want) {
		t.Fatalf("lines = %q, want %q", got, want)
	}
}

// TestStatusStoreSilenceReadsNoStore compares a status with silent stores to one
// without: naming them must not cost a read.
func TestStatusStoreSilenceReadsNoStore(t *testing.T) {
	reads := func(stats beads.CacheStats) int32 {
		state, city, barn, orchard := newSilenceState(t)
		city.stats, barn.stats, orchard.stats = stats, stats, stats
		silenceLines(t, state, false)
		before := city.reads.Load() + barn.reads.Load() + orchard.reads.Load()
		statusStoreSilences(state.Stores(), nil, time.Now(), time.Now())
		if after := city.reads.Load() + barn.reads.Load() + orchard.reads.Load(); after != before {
			t.Errorf("the lines themselves made %d reads", after-before)
		}
		return before
	}
	if healthy, silent := reads(beads.CacheStats{}), reads(silentFor(time.Hour, "answered 503")); healthy != silent {
		t.Errorf("a status with silent stores made %d reads, one without %d", silent, healthy)
	}
}
