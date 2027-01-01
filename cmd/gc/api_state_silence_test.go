package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
	"github.com/gastownhall/gascity/internal/rollout/gate"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/suspensionstate"
)

// faultStore is a store whose every read does what fault says, and that counts
// its reads. Without a fault it answers.
type faultStore struct {
	*beads.MemStore
	mu    sync.Mutex
	fault func() error
	reads int
}

func newFaultStore() *faultStore { return &faultStore{MemStore: beads.NewMemStore()} }

func (s *faultStore) fail(fault func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = fault
}

func (s *faultStore) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

func (s *faultStore) read() error {
	s.mu.Lock()
	s.reads++
	fault := s.fault
	s.mu.Unlock()
	if fault == nil {
		return nil
	}
	return fault()
}

func (s *faultStore) List(q beads.ListQuery) ([]beads.Bead, error) {
	if err := s.read(); err != nil {
		return nil, err
	}
	return s.MemStore.List(q)
}

func (s *faultStore) Get(id string) (beads.Bead, error) {
	if err := s.read(); err != nil {
		return beads.Bead{}, err
	}
	return s.MemStore.Get(id)
}

func (s *faultStore) DepList(id, direction string) ([]beads.Dep, error) {
	if err := s.read(); err != nil {
		return nil, err
	}
	return s.MemStore.DepList(id, direction)
}

// faultCity is the state of a city whose own store and rig stores are
// faultStores. Its caches scan only when a test says so, and time only what the
// test's clock says.
type faultCity struct {
	*controllerState
	t      *testing.T
	stores map[string]*faultStore // by rig, the city's own as beads.CityStoreName
}

func newFaultCity(t *testing.T, now func() time.Time, rigs ...string) *faultCity {
	t.Helper()
	t.Setenv("GC_BEADS", "")
	t.Setenv("GC_BEADS_SCOPE_ROOT", "")
	t.Setenv("GC_SUSPENDED", "")
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const cityToml = `[workspace]
name = "alpha"

[beads]
provider = "file"

[daemon]
store_alert_to = "lead"

[[agent]]
name = "lead"

[[named_session]]
template = "lead"
`
	cfg, err := config.Parse([]byte(cityToml))
	if err != nil {
		t.Fatal(err)
	}
	c := &faultCity{t: t, stores: map[string]*faultStore{beads.CityStoreName: newFaultStore()}}
	c.controllerState = &controllerState{
		cityName:  "alpha",
		cityPath:  path,
		cfg:       cfg,
		sp:        runtime.NewFake(),
		startedAt: now(),
	}
	c.cityBeadStore = c.cache(beads.CityStoreName, now)
	c.beadStores = make(map[string]beads.Store)
	files := map[string]string{
		filepath.Join(path, "city.toml"):  cityToml,
		filepath.Join(path, ".gc", "tmp"): "",
	}
	for _, rig := range rigs {
		dir := filepath.Join(path, rig)
		cfg.Rigs = append(cfg.Rigs, config.Rig{Name: rig, Path: dir, Prefix: rig[:2]})
		c.stores[rig] = newFaultStore()
		c.beadStores[rig] = c.cache(rig, now)
		files[filepath.Join(dir, ".beads", "metadata.json")] = `{"database":"dolt","backend":"dolt","dolt_mode":"embedded","dolt_database":"` + rig + `"}`
	}
	for name, content := range files {
		if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	oldCity, oldRig := newControllerStateOpenCityStore, controllerStateOpenRigStoreAtForCity
	t.Cleanup(func() {
		newControllerStateOpenCityStore, controllerStateOpenRigStoreAtForCity = oldCity, oldRig
	})
	newControllerStateOpenCityStore = func(string, gate.Mode, beads.NativeTransportMode) (beads.StoreOpenResult, error) {
		return beads.StoreOpenResult{Store: c.stores[beads.CityStoreName]}, nil
	}
	controllerStateOpenRigStoreAtForCity = func(_ context.Context, opts beads.StoreOpenOptions) (beads.StoreOpenResult, error) {
		return beads.StoreOpenResult{Store: c.stores[filepath.Base(opts.ScopeRoot)]}, nil
	}
	return c
}

// cache is a new cache over a store.
func (c *faultCity) cache(name string, now func() time.Time) beads.Store {
	return beads.NewCachingStoreForTest(c.stores[name], nil, beads.WithClock(now))
}

// current is the store in use for a rig, or the city's own.
func (c *faultCity) current(name string) beads.Store {
	if name == beads.CityStoreName {
		return c.CityBeadStore()
	}
	return c.currentRigStore(name)
}

func scanNow(t *testing.T, store beads.Store) {
	t.Helper()
	cache, ok := underlyingPolicyStoreForTest(store).(*beads.CachingStore)
	if !ok {
		t.Fatalf("%T has no cache", store)
	}
	cache.ReconcileNowForTest()
}

// scan makes the caches in use for these stores read their store once.
func (c *faultCity) scan(names ...string) {
	c.t.Helper()
	for _, name := range names {
		scanNow(c.t, c.current(name))
	}
}

func (c *faultCity) suspendRig(name string, suspended bool) {
	c.t.Helper()
	if err := suspensionstate.SetRigSuspended(fsys.OSFS{}, c.cityPath, name, &suspended); err != nil {
		c.t.Fatal(err)
	}
}

func (c *faultCity) suspendCity(suspended bool) {
	c.t.Helper()
	if err := suspensionstate.SetCitySuspended(fsys.OSFS{}, c.cityPath, &suspended); err != nil {
		c.t.Fatal(err)
	}
}

// reload is what a changed configuration does to the city's stores.
func (c *faultCity) reload() { c.update(c.Config(), c.SessionProvider()) }

// TestReloadKeepsStoreSilence: the caches a reload builds know since when their
// stores have been silent, except a suspended rig's.
func TestReloadKeepsStoreSilence(t *testing.T) {
	since := time.Now().Add(-time.Hour).Truncate(time.Second)
	c := newFaultCity(t, func() time.Time { return since }, "orchard", "barn")
	names := []string{beads.CityStoreName, "orchard", "barn"}
	for _, name := range names {
		c.stores[name].fail(func() error { return errors.New("answered 503") })
	}
	c.scan(names...)

	silent := func() (out []string) {
		t.Helper()
		for _, name := range names {
			silence, ok := beads.SilenceOf(c.current(name))
			if !ok {
				continue
			}
			if !silence.Since.Equal(since) || silence.LastError == "" {
				t.Errorf("silence of %s = %+v, want since %v", name, silence, since)
			}
			out = append(out, name)
		}
		return out
	}
	for range 2 {
		before := c.current("orchard")
		c.reload()
		if c.current("orchard") == before {
			t.Fatal("the reload kept the old cache")
		}
		if got := silent(); !slices.Equal(got, names) {
			t.Fatalf("silent after a reload: %q, want %q", got, names)
		}
	}

	c.suspendRig("barn", true)
	c.reload()
	if got, want := silent(), names[:2]; !slices.Equal(got, want) {
		t.Fatalf("silent with a suspended rig: %q, want %q", got, want)
	}
	c.suspendRig("barn", false)
	c.reload()
	if got, want := silent(), names[:2]; !slices.Equal(got, want) {
		t.Fatalf("silent after the rig was resumed: %q, want %q", got, want)
	}

	c.stores["orchard"].fail(nil)
	c.scan("orchard")
	if got, want := silent(), names[:1]; !slices.Equal(got, want) {
		t.Fatalf("silent after one store answered: %q, want %q", got, want)
	}
}
