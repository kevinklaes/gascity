package sling

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/citylayout"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
	"github.com/gastownhall/gascity/internal/sourceworkflow"
	"github.com/gastownhall/gascity/internal/suspensionstate"
)

const (
	suspendedTestSourceID  = "aa-1"
	suspendedTestSourceRef = "rig:active"
)

// suspendedTestCity has an active rig that holds the source bead, a second
// active rig, and a rig that is suspended by its authored default.
func suspendedTestCity() *config.City {
	return &config.City{
		Workspace: config.Workspace{Name: "test", Prefix: "hq"},
		Rigs: []config.Rig{
			{Name: "active", Path: "/rigs/active", Prefix: "aa"},
			{Name: "third", Path: "/rigs/third", Prefix: "th"},
			{Name: "paused", Path: "/rigs/paused", Prefix: "pp", SuspendedOnStart: true},
		},
	}
}

func newSuspendedRigFilter(t *testing.T, cfg *config.City, trace *[]string) *SuspendedRigFilter {
	t.Helper()
	return &SuspendedRigFilter{
		FS:       fsys.OSFS{},
		CityPath: t.TempDir(),
		Cfg:      cfg,
		StoreRef: suspendedTestSourceRef,
		Target:   config.Agent{Name: "worker", Dir: "active"},
		BeadID:   suspendedTestSourceID,
		Tracef: func(format string, args ...any) {
			*trace = append(*trace, fmt.Sprintf(format, args...))
		},
	}
}

func setRigSuspendedForTest(t *testing.T, cityPath, rig string, suspended bool) {
	t.Helper()
	if err := suspensionstate.SetRigSuspended(fsys.OSFS{}, cityPath, rig, &suspended); err != nil {
		t.Fatalf("SetRigSuspended(%s, %v): %v", rig, suspended, err)
	}
}

func assertLeftOut(t *testing.T, filter *SuspendedRigFilter, want ...string) {
	t.Helper()
	var got []string
	for name, leftOut := range filter.LeftOut() {
		if leftOut {
			got = append(got, name)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("LeftOut = %v, want %v", got, want)
	}
}

func TestSourceWorkflowSuspendedRigFilterReadsEffectiveStateOnEachCall(t *testing.T) {
	var trace []string
	filter := newSuspendedRigFilter(t, suspendedTestCity(), &trace)

	// No state file: only the authored default counts.
	assertLeftOut(t, filter, "paused")

	setRigSuspendedForTest(t, filter.CityPath, "third", true)
	assertLeftOut(t, filter, "paused", "third")

	// A runtime resume beats suspended_on_start.
	setRigSuspendedForTest(t, filter.CityPath, "paused", false)
	assertLeftOut(t, filter, "third")

	setRigSuspendedForTest(t, filter.CityPath, "third", false)
	assertLeftOut(t, filter)
}

func TestSourceWorkflowSuspendedRigFilterReadsEveryRigWhenStateIsUnreadable(t *testing.T) {
	var trace []string
	filter := newSuspendedRigFilter(t, suspendedTestCity(), &trace)
	stateFile := citylayout.SuspensionStateFile(filter.CityPath)
	if err := os.MkdirAll(filepath.Dir(stateFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stateFile, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}

	assertLeftOut(t, filter)
	assertLeftOut(t, filter)
	if len(trace) != 1 || !strings.Contains(trace[0], "every rig is read") {
		t.Fatalf("trace = %q, want one line that says every rig is read", trace)
	}
}

func TestSourceWorkflowSuspendedRigFilterKeepsTheLaunchesOwnRigs(t *testing.T) {
	tests := []struct {
		name     string
		storeRef string
		target   config.Agent
		want     []string
	}{
		{name: "source rig", storeRef: "rig:paused", target: config.Agent{Name: "worker", Dir: "active"}},
		{name: "target rig by name", storeRef: "city:test", target: config.Agent{Name: "worker", Dir: "paused"}},
		{name: "target rig by path", storeRef: "city:test", target: config.Agent{Name: "worker", Dir: "/rigs/paused"}},
		{name: "city target", storeRef: "city:test", target: config.Agent{Name: "worker"}, want: []string{"paused"}},
		{name: "empty store ref", storeRef: "", target: config.Agent{Name: "worker"}},
		{name: "unknown rig in store ref", storeRef: "rig:gone", target: config.Agent{Name: "worker"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var trace []string
			filter := newSuspendedRigFilter(t, suspendedTestCity(), &trace)
			filter.StoreRef = tt.storeRef
			filter.Target = tt.target
			assertLeftOut(t, filter, tt.want...)
		})
	}

	t.Run("no config", func(t *testing.T) {
		var trace []string
		assertLeftOut(t, newSuspendedRigFilter(t, nil, &trace))
	})
}

func TestSourceWorkflowSuspendedRigFilterTracesEachRigOnce(t *testing.T) {
	var trace []string
	filter := newSuspendedRigFilter(t, suspendedTestCity(), &trace)
	setRigSuspendedForTest(t, filter.CityPath, "third", true)

	assertLeftOut(t, filter, "paused", "third")
	assertLeftOut(t, filter, "paused", "third")

	want := []string{
		"source-workflow suspended-rig left-out store=rig:third launch=aa-1 reason=suspended",
		"source-workflow suspended-rig left-out store=rig:paused launch=aa-1 reason=suspended",
	}
	if !slices.Equal(trace, want) {
		t.Fatalf("trace = %q, want %q", trace, want)
	}
}

// suspendedLaunch is a launch from the active rig whose store list leaves the
// paused rig out. opened counts how often the paused rig's store was opened.
type suspendedLaunch struct {
	deps     SlingDeps
	source   *beads.MemStore
	third    *beads.MemStore
	paused   *beads.MemStore
	opened   int
	openErr  error
	trace    []string
	warnings []string
}

func newSuspendedLaunch(t *testing.T, workflowID string) *suspendedLaunch {
	t.Helper()
	l := &suspendedLaunch{
		source: seededStore(suspendedTestSourceID),
		third:  beads.NewMemStore(),
		paused: beads.NewMemStore(),
	}
	for _, store := range []*beads.MemStore{l.source, l.third, l.paused} {
		store.HonorExplicitIDs = true
	}
	if workflowID != "" {
		if err := l.source.SetMetadata(suspendedTestSourceID, "workflow_id", workflowID); err != nil {
			t.Fatalf("SetMetadata(workflow_id): %v", err)
		}
	}
	l.deps = SlingDeps{
		CityName:   "test",
		CityPath:   t.TempDir(),
		Cfg:        suspendedTestCity(),
		Store:      beads.WorkStore{Store: l.source},
		GraphStore: beads.GraphStore{Store: l.source},
		StoreRef:   suspendedTestSourceRef,
		SourceWorkflowStores: func() ([]SourceWorkflowStore, error) {
			return []SourceWorkflowStore{
				{Store: l.source, StoreRef: suspendedTestSourceRef},
				{Store: l.third, StoreRef: "rig:third"},
				{StoreRef: "rig:paused", OpenSuspended: func() (beads.Store, error) {
					l.opened++
					if l.openErr != nil {
						return nil, l.openErr
					}
					return l.paused, nil
				}},
			}, nil
		},
		SourceWorkflowStoreScanWarning: func(storeRef string, err error) {
			l.warnings = append(l.warnings, fmt.Sprintf("%s: %v", storeRef, err))
		},
		Tracer: func(format string, args ...any) {
			l.trace = append(l.trace, fmt.Sprintf(format, args...))
		},
	}
	return l
}

func createSuspendedTestRoot(t *testing.T, store *beads.MemStore, id string) {
	t.Helper()
	root, err := store.Create(beads.Bead{
		ID:       id,
		Title:    "live workflow",
		Type:     "task",
		Metadata: workflowRootMetadata(suspendedTestSourceID, suspendedTestSourceRef),
	})
	if err != nil {
		t.Fatalf("Create(%s): %v", id, err)
	}
	if root.ID != id {
		t.Fatalf("root ID = %q, want %q", root.ID, id)
	}
}

func assertSourceWorkflowConflict(t *testing.T, err error, want ...string) {
	t.Helper()
	var conflictErr *sourceworkflow.ConflictError
	if !errors.As(err, &conflictErr) {
		t.Fatalf("error = %v, want ConflictError", err)
	}
	if !slices.Equal(conflictErr.WorkflowIDs, want) {
		t.Fatalf("conflicting workflow IDs = %v, want %v", conflictErr.WorkflowIDs, want)
	}
}

func assertBeadStatus(t *testing.T, store beads.Store, id, want string) {
	t.Helper()
	b, err := store.Get(id)
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	if b.Status != want {
		t.Fatalf("%s status = %q, want %q", id, b.Status, want)
	}
}

func TestSourceWorkflowConflictCheckLeavesSuspendedRigClosed(t *testing.T) {
	l := newSuspendedLaunch(t, "")
	if err := checkLegacySourceWorkflowConflict(l.deps, suspendedTestSourceID, "", false); err != nil {
		t.Fatalf("conflict check: %v", err)
	}

	createSuspendedTestRoot(t, l.third, "th-1")
	err := checkLegacySourceWorkflowConflict(l.deps, suspendedTestSourceID, "", false)
	assertSourceWorkflowConflict(t, err, "th-1")

	if l.opened != 0 {
		t.Fatalf("suspended rig was opened %d times, want 0", l.opened)
	}
	if len(l.warnings) != 0 {
		t.Fatalf("warnings = %v, want none", l.warnings)
	}
}

func TestSourceWorkflowConflictCheckFollowsWorkflowIDIntoSuspendedRig(t *testing.T) {
	l := newSuspendedLaunch(t, "pp-1")
	createSuspendedTestRoot(t, l.paused, "pp-1")

	err := checkLegacySourceWorkflowConflict(l.deps, suspendedTestSourceID, "", false)
	assertSourceWorkflowConflict(t, err, "pp-1")
	if want := "source-workflow suspended-rig read store=rig:paused id=pp-1"; !slices.Contains(l.trace, want) {
		t.Fatalf("trace = %q, want %q", l.trace, want)
	}
}

func TestSourceWorkflowListReturnsSourceBeadReadError(t *testing.T) {
	l := newSuspendedLaunch(t, "")
	readErr := errors.New("source store read failed")
	l.deps.Store = beads.WorkStore{Store: getFailStore{Store: l.source, err: readErr}}

	if _, err := listSourceWorkflowRoots(l.deps, suspendedTestSourceID); !errors.Is(err, readErr) {
		t.Fatalf("listSourceWorkflowRoots error = %v, want %v", err, readErr)
	}
}

type getFailStore struct {
	beads.Store
	err error
}

func (s getFailStore) Get(string) (beads.Bead, error) { return beads.Bead{}, s.err }

func TestSourceWorkflowLaunchLockHandlesRootInSuspendedRig(t *testing.T) {
	for _, withActiveRoot := range []bool{false, true} {
		t.Run(fmt.Sprintf("second root in an active rig %v", withActiveRoot), func(t *testing.T) {
			l := newSuspendedLaunch(t, "pp-1")
			createSuspendedTestRoot(t, l.paused, "pp-1")
			want := []string{"pp-1"}
			if withActiveRoot {
				createSuspendedTestRoot(t, l.third, "th-1")
				want = append(want, "th-1")
			}
			launches := 0
			launch := func() (pendingSourceWorkflowLaunch, error) {
				launches++
				createSuspendedTestRoot(t, l.source, "aa-2")
				return pendingGraphWorkflowLaunch("aa-2", suspendedTestSourceID, "", "", config.Agent{Name: "worker", Dir: "active"}, "on-formula", "graph-work", l.deps), nil
			}

			_, err := withSourceWorkflowLaunchLock(context.Background(), l.deps, suspendedTestSourceID, false, launch)
			assertSourceWorkflowConflict(t, err, want...)
			if launches != 0 {
				t.Fatal("a refused launch still ran")
			}

			result, err := withSourceWorkflowLaunchLock(context.Background(), l.deps, suspendedTestSourceID, true, launch)
			if err != nil {
				t.Fatalf("forced launch: %v", err)
			}
			if result.WorkflowID != "aa-2" || len(result.MetadataErrors) != 0 {
				t.Fatalf("result = %+v, want workflow aa-2 without metadata errors", result)
			}
			assertBeadStatus(t, l.paused, "pp-1", "closed")
			if withActiveRoot {
				assertBeadStatus(t, l.third, "th-1", "closed")
			}
			assertBeadStatus(t, l.source, "aa-2", "in_progress")
		})
	}
}

func TestSourceWorkflowRootByIDReadsSuspendedRigOnlyForItsIDs(t *testing.T) {
	closeRoot := func(t *testing.T, store *beads.MemStore, id string) {
		t.Helper()
		createSuspendedTestRoot(t, store, id)
		if err := store.Close(id); err != nil {
			t.Fatalf("Close(%s): %v", id, err)
		}
	}
	tests := []struct {
		name       string
		workflowID string
		setup      func(t *testing.T, l *suspendedLaunch)
		wantOK     bool
		wantReason string
		wantOpened int
	}{
		{
			name:       "prefix of the left-out rig",
			workflowID: "pp-1",
			setup:      func(t *testing.T, l *suspendedLaunch) { createSuspendedTestRoot(t, l.paused, "pp-1") },
			wantOK:     true, wantReason: "matched", wantOpened: 1,
		},
		{name: "prefix of an active rig", workflowID: "aa-9", wantReason: "not_found"},
		{name: "prefix of the city", workflowID: "hq-9", wantReason: "not_found"},
		{
			name:       "reserved prefix with a graph binding",
			workflowID: "gcg-9",
			setup: func(_ *testing.T, l *suspendedLaunch) {
				list := l.deps.SourceWorkflowStores
				l.deps.SourceWorkflowStores = func() ([]SourceWorkflowStore, error) {
					stores, err := list()
					graph := SourceWorkflowStore{Store: beads.NewMemStore(), StoreRef: sourceworkflow.GraphStoreRef("test"), Strict: true}
					return append([]SourceWorkflowStore{graph}, stores...), err
				}
			},
			wantReason: "not_found",
		},
		{name: "reserved prefix without a graph binding", workflowID: "gcg-9", wantReason: "not_found", wantOpened: 1},
		{
			name:       "prefix of no configured scope",
			workflowID: "zz-1",
			setup:      func(t *testing.T, l *suspendedLaunch) { createSuspendedTestRoot(t, l.paused, "zz-1") },
			wantOK:     true, wantReason: "matched", wantOpened: 1,
		},
		{
			name:       "closed root in a store that was read",
			workflowID: "zz-1",
			setup:      func(t *testing.T, l *suspendedLaunch) { closeRoot(t, l.third, "zz-1") },
			wantReason: "closed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newSuspendedLaunch(t, "")
			if tt.setup != nil {
				tt.setup(t, l)
			}
			root, ok, reason, err := sourceWorkflowRootByID(l.deps, suspendedTestSourceID, tt.workflowID, suspendedTestSourceRef)
			if err != nil {
				t.Fatalf("sourceWorkflowRootByID: %v", err)
			}
			if ok != tt.wantOK || reason != tt.wantReason {
				t.Fatalf("ok = %v, reason = %q; want %v, %q", ok, reason, tt.wantOK, tt.wantReason)
			}
			if ok && (root.root.ID != tt.workflowID || root.storeRef != "rig:paused") {
				t.Fatalf("root = %s in %s, want %s in rig:paused", root.root.ID, root.storeRef, tt.workflowID)
			}
			if l.opened != tt.wantOpened {
				t.Fatalf("suspended rig opened %d times, want %d", l.opened, tt.wantOpened)
			}
		})
	}
}

func TestSourceWorkflowSuspendedRigWithoutLeftOutEntryReadsNothingExtra(t *testing.T) {
	l := newSuspendedLaunch(t, "")
	l.deps.Cfg.Rigs = append(l.deps.Cfg.Rigs, config.Rig{Name: "unbound", Prefix: "uu", SuspendedOnStart: true})

	_, ok, reason, err := sourceWorkflowRootByID(l.deps, suspendedTestSourceID, "uu-1", suspendedTestSourceRef)
	if err != nil || ok || reason != "not_found" {
		t.Fatalf("ok = %v, reason = %q, err = %v; want not_found", ok, reason, err)
	}
	if l.opened != 0 {
		t.Fatalf("suspended rig opened %d times, want 0", l.opened)
	}
}

func TestReopenForReassignReachesBeadInSuspendedRig(t *testing.T) {
	l := newSuspendedLaunch(t, "")
	if _, err := l.paused.Create(beads.Bead{ID: "pp-5", Title: "claimed work", Type: "task"}); err != nil {
		t.Fatal(err)
	}
	inProgress, assignee := "in_progress", "someone"
	if err := l.paused.Update("pp-5", beads.UpdateOpts{Status: &inProgress, Assignee: &assignee}); err != nil {
		t.Fatal(err)
	}

	if err := reopenForReassign("pp-5", l.deps); err != nil {
		t.Fatalf("reopenForReassign: %v", err)
	}
	got, err := l.paused.Get("pp-5")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "open" || got.Assignee != "" {
		t.Fatalf("status = %q, assignee = %q; want open and unassigned", got.Status, got.Assignee)
	}

	l.opened = 0
	if err := reopenForReassign("aa-9", l.deps); err != nil {
		t.Fatalf("reopenForReassign(missing bead of an active rig): %v", err)
	}
	if l.opened != 0 {
		t.Fatalf("suspended rig opened %d times for another rig's bead, want 0", l.opened)
	}
}

func TestSourceWorkflowSuspendedRigOpenFailure(t *testing.T) {
	openErr := errors.New("store is unreachable")
	readers := map[string]func(SlingDeps) error{
		"list": func(deps SlingDeps) error {
			_, err := listSourceWorkflowRoots(deps, suspendedTestSourceID)
			return err
		},
		"root by id": func(deps SlingDeps) error {
			_, _, _, err := sourceWorkflowRootByID(deps, suspendedTestSourceID, "pp-1", suspendedTestSourceRef)
			return err
		},
		"reassign": func(deps SlingDeps) error { return reopenForReassign("pp-1", deps) },
	}
	for name, read := range readers {
		t.Run(name, func(t *testing.T) {
			l := newSuspendedLaunch(t, "pp-1")
			l.openErr = openErr
			if err := read(l.deps); err != nil {
				t.Fatalf("with a warning callback: %v", err)
			}
			if len(l.warnings) != 1 || !strings.Contains(l.warnings[0], "rig:paused") {
				t.Fatalf("warnings = %v, want one that names rig:paused", l.warnings)
			}

			l.deps.SourceWorkflowStoreScanWarning = nil
			if err := read(l.deps); !errors.Is(err, openErr) {
				t.Fatalf("without a warning callback: error = %v, want %v", err, openErr)
			}
		})
	}
}
