package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/sling"
	"github.com/gastownhall/gascity/internal/suspensionstate"
)

const suspendedRigsGraphFormula = `
formula = "graph-work"
version = 2
contract = "graph.v2"

[[steps]]
id = "step"
title = "Do work"
`

// suspendedRigsScan is a city with an active rig, a third active rig and a
// paused rig, plus an opener that records every store directory it is asked for.
type suspendedRigsScan struct {
	cfg      *config.City
	cityPath string
	stores   map[string]beads.Store
	failing  map[string]error
	opened   []string
	stderr   bytes.Buffer
}

func newSuspendedRigsScan(t *testing.T) *suspendedRigsScan {
	t.Helper()
	setScopedBeadsProviderForTest(t, "", "file")
	s := &suspendedRigsScan{
		cityPath: resolveStoreScopeRoot("", t.TempDir()),
		stores:   map[string]beads.Store{},
		failing:  map[string]error{},
	}
	if err := ensureScopedFileStoreLayout(s.cityPath); err != nil {
		t.Fatal(err)
	}
	s.cfg = &config.City{
		Workspace: config.Workspace{Name: "test-city", Prefix: "hq"},
		Rigs: []config.Rig{
			{Name: "active", Path: s.dir("active"), Prefix: "aa"},
			{Name: "paused", Path: s.dir("paused"), Prefix: "pp", SuspendedOnStart: true},
			{Name: "third", Path: s.dir("third"), Prefix: "th"},
		},
	}
	for _, dir := range []string{s.cityPath, s.dir("active"), s.dir("paused"), s.dir("third")} {
		if err := ensurePersistedScopeLocalFileStore(dir); err != nil {
			t.Fatal(err)
		}
		s.stores[dir] = beads.NewMemStore()
	}
	return s
}

func (s *suspendedRigsScan) dir(rig string) string { return filepath.Join(s.cityPath, rig) }

func (s *suspendedRigsScan) list(t *testing.T, storeRef string, target config.Agent) []sling.SourceWorkflowStore {
	t.Helper()
	filter := &sling.SuspendedRigFilter{FS: fsys.OSFS{}, CityPath: s.cityPath, Cfg: s.cfg, StoreRef: storeRef, Target: target}
	stores, err := slingSourceWorkflowStores(s.cfg, s.cityPath, "test-city", storeRef, filter.LeftOut(), func(dir string) (beads.Store, error) {
		s.opened = append(s.opened, dir)
		if err := s.failing[dir]; err != nil {
			return nil, err
		}
		return s.stores[dir], nil
	}, &s.stderr)
	if err != nil {
		t.Fatalf("slingSourceWorkflowStores: %v", err)
	}
	return stores
}

func openSourceWorkflowRefs(stores []sling.SourceWorkflowStore) []string {
	var refs []string
	for _, info := range stores {
		if info.Store != nil {
			refs = append(refs, info.StoreRef)
		}
	}
	return refs
}

func leftOutSourceWorkflowRefs(stores []sling.SourceWorkflowStore) []string {
	var refs []string
	for _, info := range stores {
		if info.Store == nil && info.OpenSuspended != nil {
			refs = append(refs, info.StoreRef)
		}
	}
	return refs
}

func TestSlingSuspendedRigStoreIsNotOpened(t *testing.T) {
	s := newSuspendedRigsScan(t)
	s.failing[s.dir("paused")] = errors.New("paused store is unreachable")

	stores := s.list(t, "rig:active", config.Agent{Name: "worker", Dir: "active"})

	if want := []string{s.cityPath, s.dir("active"), s.dir("third")}; !slices.Equal(s.opened, want) {
		t.Fatalf("opened = %v, want %v", s.opened, want)
	}
	if want := []string{"city:test-city", "rig:active", "rig:third"}; !slices.Equal(openSourceWorkflowRefs(stores), want) {
		t.Fatalf("open refs = %v, want %v", openSourceWorkflowRefs(stores), want)
	}
	if want := []string{"rig:paused"}; !slices.Equal(leftOutSourceWorkflowRefs(stores), want) {
		t.Fatalf("left-out refs = %v, want %v", leftOutSourceWorkflowRefs(stores), want)
	}
	if s.stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", s.stderr.String())
	}
	var rigs []string
	for _, rig := range s.cfg.Rigs {
		rigs = append(rigs, rig.Name)
	}
	if want := []string{"active", "paused", "third"}; !slices.Equal(rigs, want) {
		t.Fatalf("cfg.Rigs = %v after the scan, want %v unchanged", rigs, want)
	}

	delete(s.failing, s.dir("paused"))
	store, err := stores[len(stores)-1].OpenSuspended()
	if err != nil || store != s.stores[s.dir("paused")] {
		t.Fatalf("OpenSuspended = %v, %v; want the paused rig's own store", store, err)
	}
}

func TestSlingSuspendedRigScanStillWarnsAboutActiveRig(t *testing.T) {
	s := newSuspendedRigsScan(t)
	s.failing[s.dir("third")] = errors.New("third store is unreachable")

	s.list(t, "rig:active", config.Agent{Name: "worker", Dir: "active"})

	warning := s.stderr.String()
	if !strings.Contains(warning, "skipped 1 unavailable store(s)") || !strings.Contains(warning, "third store is unreachable") {
		t.Fatalf("stderr = %q, want the unavailable-store warning for the third rig", warning)
	}
	if strings.Contains(warning, "paused") {
		t.Fatalf("stderr = %q, must not name the suspended rig", warning)
	}
}

func TestSlingSuspendedRigSharingAPathIsReadOnceThroughTheOtherScope(t *testing.T) {
	for _, sharedWith := range []string{"third", ""} {
		t.Run("shared with "+sharedWith, func(t *testing.T) {
			s := newSuspendedRigsScan(t)
			shared := s.dir(sharedWith)
			s.cfg.Rigs[1].Path = shared

			stores := s.list(t, "rig:active", config.Agent{Name: "worker", Dir: "active"})

			if want := []string{s.cityPath, s.dir("active"), s.dir("third")}; !slices.Equal(s.opened, want) {
				t.Fatalf("opened = %v, want %v with the shared path once", s.opened, want)
			}
			if got := leftOutSourceWorkflowRefs(stores); len(got) != 0 {
				t.Fatalf("left-out refs = %v, want none for a store that was read", got)
			}
		})
	}
}

func TestSlingSuspendedRigOfTheLaunchIsOpened(t *testing.T) {
	tests := []struct {
		name     string
		storeRef string
		target   config.Agent
	}{
		{name: "source rig", storeRef: "rig:paused", target: config.Agent{Name: "worker"}},
		{name: "target rig", storeRef: "city:test-city", target: config.Agent{Name: "worker", Dir: "paused"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newSuspendedRigsScan(t)
			stores := s.list(t, tt.storeRef, tt.target)
			if !slices.Contains(openSourceWorkflowRefs(stores), "rig:paused") {
				t.Fatalf("open refs = %v, want rig:paused among them", openSourceWorkflowRefs(stores))
			}
		})
	}
}

func TestSlingSuspendedRigLeavesConflictInThirdRigVisible(t *testing.T) {
	s := newSuspendedRigsScan(t)
	applyFeatureFlags(s.cfg)
	t.Cleanup(func() { applyFeatureFlags(&config.City{}) })
	formulaDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(formulaDir, "graph-work.toml"), []byte(suspendedRigsGraphFormula), 0o644); err != nil {
		t.Fatal(err)
	}
	s.cfg.FormulaLayers.City = []string{formulaDir}
	config.InjectImplicitAgents(s.cfg)
	addTestControlDispatcherAgents(s.cfg, "", "active")

	source := beads.NewMemStoreFrom(1, []beads.Bead{{ID: "aa-1", Title: "Work", Type: "task", Status: "open"}}, nil)
	s.stores[s.dir("active")] = source
	s.stores[s.dir("third")] = beads.NewMemStoreFrom(1, []beads.Bead{{
		ID: "th-7", Title: "Existing workflow", Type: "task", Status: "in_progress",
		Metadata: map[string]string{
			beadmeta.KindMetadataKey:            beadmeta.KindWorkflow,
			beadmeta.FormulaContractMetadataKey: beadmeta.FormulaContractGraphV2,
			beadmeta.SourceBeadIDMetadataKey:    "aa-1",
			beadmeta.SourceStoreRefMetadataKey:  "rig:active",
		},
	}}, nil)

	target := config.Agent{Name: "worker", Dir: "active", MaxActiveSessions: intPtr(1)}
	deps, stdout, stderr := testDeps(s.cfg, runtime.NewFake(), newFakeRunner().run)
	deps.CityPath = s.cityPath
	deps.Store = beads.WorkStore{Store: source}
	deps.GraphStore = beads.GraphStore{Store: source}
	deps.StoreRef = "rig:active"
	deps.SourceWorkflowStores = func() ([]sling.SourceWorkflowStore, error) {
		return s.list(t, deps.StoreRef, target), nil
	}
	opts := testOpts(target, "aa-1")
	opts.OnFormula = "graph-work"

	if code := doSling(opts, deps, nil, stdout, stderr); code != 3 {
		t.Fatalf("doSling = %d, want 3; stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "th-7") {
		t.Fatalf("stderr = %q, want it to name the live root", stderr.String())
	}
	if slices.Contains(s.opened, s.dir("paused")) {
		t.Fatalf("opened = %v, must not include the suspended rig", s.opened)
	}
}

// writeSuspendedRigCity writes a file-store city with an active and a paused
// rig, and points the CLI at it.
func writeSuspendedRigCity(t *testing.T) (cityDir string) {
	t.Helper()
	configureIsolatedRuntimeEnv(t)
	t.Setenv("GC_BEADS", "file")
	t.Cleanup(func() { applyFeatureFlags(&config.City{}) })
	cityDir = t.TempDir()
	writeCatalogFile(t, cityDir, "city.toml", `[workspace]
name = "demo"
prefix = "HQ"

[[rigs]]
name = "active"
path = "active"
prefix = "AA"

[[rigs]]
name = "paused"
path = "paused"
prefix = "PP"
suspended_on_start = true

[[agent]]
name = "worker"
dir = "active"
max_active_sessions = 1

[[agent]]
name = "`+config.ControlDispatcherAgentName+`"
dir = "active"
max_active_sessions = 1
`)
	writeCatalogFile(t, cityDir, "formulas/graph-work.toml", suspendedRigsGraphFormula)
	if err := ensureScopedFileStoreLayout(cityDir); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{cityDir, filepath.Join(cityDir, "active"), filepath.Join(cityDir, "paused")} {
		if err := ensurePersistedScopeLocalFileStore(dir); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(cityDir)
	t.Setenv("GC_CITY_PATH", cityDir)
	t.Setenv("GC_CITY", cityDir)
	for _, key := range append([]string{"GC_RIG", "GC_DIR"}, slingCallerIdentityEnv...) {
		t.Setenv(key, "")
	}
	return cityDir
}

func createFileStoreBead(t *testing.T, scopeRoot string, b beads.Bead) {
	t.Helper()
	store, err := openScopeLocalFileStore(scopeRoot)
	if err != nil {
		t.Fatal(err)
	}
	store.HonorExplicitIDs = true
	created, err := store.Create(b)
	if err != nil {
		t.Fatal(err)
	}
	if created.ID != b.ID {
		t.Fatalf("created %q, want %q", created.ID, b.ID)
	}
}

// slingGraphWork launches graph-work on beadID through the CLI and returns what
// it wrote to stderr.
func slingGraphWork(t *testing.T, beadID string) string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := cmdSling(
		[]string{"active/worker", beadID},
		false, false, false, // isFormula, doNudge, force
		"", nil, "",
		false, false, false, "graph-work", // noConvoy, owned, reassign, onFormula
		false, false, false, // noFormula, fromStdin, dryRun
		"", "",
		&stdout, &stderr,
	)
	if code != 0 {
		t.Fatalf("cmdSling(%s) = %d, want 0; stdout=%s stderr=%s", beadID, code, stdout.String(), stderr.String())
	}
	return stderr.String()
}

func resumePausedRig(t *testing.T, cityDir string) {
	t.Helper()
	resumed := false
	if err := suspensionstate.SetRigSuspended(fsys.OSFS{}, cityDir, "paused", &resumed); err != nil {
		t.Fatal(err)
	}
}

func TestCmdSlingSuspendedRigWithUnreadableStoreDoesNotWarn(t *testing.T) {
	cityDir := writeSuspendedRigCity(t)
	createFileStoreBead(t, filepath.Join(cityDir, "active"), beads.Bead{ID: "AA-1", Title: "First", Type: "task"})
	createFileStoreBead(t, filepath.Join(cityDir, "active"), beads.Bead{ID: "AA-2", Title: "Second", Type: "task"})
	writeCatalogFile(t, cityDir, "paused/.gc/beads.json", "{not json")

	const warning = "singleton scan skipped"
	if stderr := slingGraphWork(t, "AA-1"); strings.Contains(stderr, warning) {
		t.Fatalf("stderr = %q, want no unavailable-store warning for a suspended rig", stderr)
	}

	resumePausedRig(t, cityDir)
	if stderr := slingGraphWork(t, "AA-2"); !strings.Contains(stderr, warning) || !strings.Contains(stderr, "paused") {
		t.Fatalf("stderr = %q, want the unavailable-store warning after the resume", stderr)
	}
}

// claimInSuspendedRigCity gives the calling session a claim in rig whose run
// root carries the initiator alice, and sets the session's environment.
func claimInSuspendedRigCity(t *testing.T, cityDir, rig string) {
	t.Helper()
	store, err := openScopeLocalFileStore(filepath.Join(cityDir, rig))
	if err != nil {
		t.Fatal(err)
	}
	root := inheritRootWithInitiator(t, store, "alice")
	inheritClaimFor(t, store, "session-a", beadmeta.MoleculeIDMetadataKey, root.ID, nil)
	t.Setenv("GC_SESSION_ID", "gc-no-such-session")
	t.Setenv("GC_SESSION_NAME", "session-a")
}

// launchedInitiators returns the gc.initiator of each workflow root in the
// active rig, sorted. A root without one counts as "".
func launchedInitiators(t *testing.T, cityDir string) []string {
	t.Helper()
	store, err := openScopeLocalFileStore(filepath.Join(cityDir, "active"))
	if err != nil {
		t.Fatal(err)
	}
	roots, err := store.List(beads.ListQuery{Metadata: map[string]string{beadmeta.KindMetadataKey: beadmeta.KindWorkflow}})
	if err != nil {
		t.Fatal(err)
	}
	initiators := make([]string, 0, len(roots))
	for _, root := range roots {
		initiators = append(initiators, root.Metadata[beadmeta.InitiatorMetadataKey])
	}
	slices.Sort(initiators)
	return initiators
}

// TestCmdSlingInSessionLeavesSuspendedRigsAlone: inside a session a launch scans
// the stores a second time, for the session's claims. A suspended rig that has
// nothing to do with the launch must not be opened there either: when its store
// did not open, the launch lost its initiator and warned.
func TestCmdSlingInSessionLeavesSuspendedRigsAlone(t *testing.T) {
	cityDir := writeSuspendedRigCity(t)
	createFileStoreBead(t, filepath.Join(cityDir, "active"), beads.Bead{ID: "AA-101", Title: "First", Type: "task"})
	createFileStoreBead(t, filepath.Join(cityDir, "active"), beads.Bead{ID: "AA-102", Title: "Second", Type: "task"})
	claimInSuspendedRigCity(t, cityDir, "active")
	writeCatalogFile(t, cityDir, "paused/.gc/beads.json", "{not json")

	stderr := slingGraphWork(t, "AA-101")
	for _, unwanted := range []string{"singleton scan skipped", "claim store(s) did not open", beadmeta.InitiatorMetadataKey} {
		if strings.Contains(stderr, unwanted) {
			t.Fatalf("stderr = %q, want no %q for a suspended rig", stderr, unwanted)
		}
	}
	if got := launchedInitiators(t, cityDir); !slices.Equal(got, []string{"alice"}) {
		t.Fatalf("initiators = %q, want alice, from the claim in the active rig", got)
	}

	resumePausedRig(t, cityDir)
	stderr = slingGraphWork(t, "AA-102")
	for _, want := range []string{beadmeta.InitiatorMetadataKey, "claim store(s) did not open", "paused"} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr = %q, want it to mention %q after the resume", stderr, want)
		}
	}
	if got := launchedInitiators(t, cityDir); !slices.Equal(got, []string{"", "alice"}) {
		t.Fatalf("initiators = %q after the resume, want none on the second launch while a claim store is unreadable", got)
	}
}

// TestCmdSlingInheritsFromTheCallersOwnSuspendedRig: a session can still work in
// a rig that was suspended, so its claims there keep counting.
func TestCmdSlingInheritsFromTheCallersOwnSuspendedRig(t *testing.T) {
	cityDir := writeSuspendedRigCity(t)
	createFileStoreBead(t, filepath.Join(cityDir, "active"), beads.Bead{ID: "AA-101", Title: "First", Type: "task"})
	claimInSuspendedRigCity(t, cityDir, "paused")
	t.Setenv("GC_RIG", "paused")

	if stderr := slingGraphWork(t, "AA-101"); strings.Contains(stderr, beadmeta.InitiatorMetadataKey) {
		t.Fatalf("stderr = %q, want no warning about the initiator", stderr)
	}
	if got := launchedInitiators(t, cityDir); !slices.Equal(got, []string{"alice"}) {
		t.Fatalf("initiators = %q, want alice, from the claim in the caller's own rig", got)
	}
}

func TestSlingClaimViewsOpenOnlyTheCallersSuspendedRig(t *testing.T) {
	for _, tt := range []struct {
		name  string
		gcRig string
		gcDir string
		want  []string
	}{
		{name: "caller in an active rig", gcRig: "active", want: []string{"", "active", "third"}},
		{name: "caller in no rig", want: []string{"", "active", "third"}},
		{name: "caller's rig by name", gcRig: "paused", want: []string{"", "active", "paused", "third"}},
		{name: "caller's rig by folder", gcDir: "paused", want: []string{"", "active", "paused", "third"}},
		{name: "unknown rig name falls back to the folder", gcRig: "gone", gcDir: "paused", want: []string{"", "active", "paused", "third"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newSuspendedRigsScan(t)
			t.Chdir(t.TempDir())
			t.Setenv("GC_RIG", tt.gcRig)
			t.Setenv("GC_DIR", "")
			if tt.gcDir != "" {
				t.Setenv("GC_DIR", s.dir(tt.gcDir))
			}
			leftOut := map[string]bool{"paused": true}

			views, skips, err := openSlingClaimViews(s.cfg, s.cityPath, leftOut, slingCallerRig(s.cfg), func(dir string) (beads.Store, error) {
				s.opened = append(s.opened, dir)
				return s.stores[dir], nil
			})
			if err != nil || len(skips) != 0 {
				t.Fatalf("skips = %v, err = %v; want none", skips, err)
			}
			var want []string
			for _, rig := range tt.want {
				want = append(want, s.dir(rig))
			}
			if !slices.Equal(s.opened, want) {
				t.Fatalf("opened = %v, want %v", s.opened, want)
			}
			for _, view := range views {
				if view.store == nil {
					t.Fatalf("view %s has no store: the claim scan reads every view", view.path)
				}
			}
			if !leftOut["paused"] {
				t.Fatal("the caller's list of left-out rigs was changed")
			}
		})
	}
}

func TestCmdWorkflowSourceRecoveryReachesSuspendedRig(t *testing.T) {
	cityDir := writeSuspendedRigCity(t)
	pausedDir := filepath.Join(cityDir, "paused")
	createFileStoreBead(t, pausedDir, beads.Bead{
		ID: "PP-1", Title: "Source", Type: "task",
		Metadata: map[string]string{"workflow_id": "PP-2"},
	})
	createFileStoreBead(t, pausedDir, beads.Bead{
		ID: "PP-2", Title: "Workflow", Type: "task",
		Metadata: map[string]string{
			beadmeta.KindMetadataKey:           beadmeta.KindWorkflow,
			beadmeta.SourceBeadIDMetadataKey:   "PP-1",
			beadmeta.SourceStoreRefMetadataKey: "rig:paused",
		},
	})
	selector := sourceWorkflowStoreSelector{storeRef: "rig:paused"}

	var stdout, stderr bytes.Buffer
	if code := cmdWorkflowReopenSource("PP-1", selector, &stdout, &stderr); code != 3 {
		t.Fatalf("reopen-source = %d, want 3 for a live root; stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "blocking_workflow_ids=PP-2") {
		t.Fatalf("stderr = %q, want the live root named", stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := cmdWorkflowDeleteSource("PP-1", selector, true, false, &stdout, &stderr); code != 0 {
		t.Fatalf("delete-source = %d, want 0; stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "result=cleaned") {
		t.Fatalf("stdout = %q, want cleaned", stdout.String())
	}
	store, err := openScopeLocalFileStore(pausedDir)
	if err != nil {
		t.Fatal(err)
	}
	root, err := store.Get("PP-2")
	if err != nil || root.Status != "closed" {
		t.Fatalf("root = %+v, err = %v; want it closed", root, err)
	}
}
