package sling

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/molecule"
	"github.com/gastownhall/gascity/internal/runtime"
)

var (
	errGraphCreateBusy    = errors.New("bd create --graph: exit status 1: graph create: applyBatch: bd serve at https://bd.example answered 503 busy: the store is busy")
	errGraphCreateTimeout = errors.New("bd create --graph: timed out after 45s")
	errGraphCreateInvalid = errors.New("bd create --graph: exit status 1: graph create: applyBatch: bd serve at https://bd.example answered 400 invalid_request: unknown dependency type")
)

// unansweredGraphStore answers every graph create with createErr, whether or
// not it wrote the graph.
type unansweredGraphStore struct {
	*beads.MemStore
	createErr error
	// refuse writes nothing and also refuses single beads after a graph create.
	refuse bool
	// lookupErr is the answer to every live lookup by root key.
	lookupErr error

	graphCreates int
}

func (s *unansweredGraphStore) ApplyGraphPlan(_ context.Context, plan *beads.GraphApplyPlan) (*beads.GraphApplyResult, error) {
	s.graphCreates++
	if s.refuse {
		return nil, s.createErr
	}
	ids := make(map[string]string, len(plan.Nodes))
	for _, node := range plan.Nodes {
		metadata := map[string]string{}
		for k, v := range node.Metadata {
			metadata[k] = v
		}
		for k, ref := range node.MetadataRefs {
			metadata[k] = ids[ref]
		}
		bead, err := s.MemStore.Create(beads.Bead{Title: node.Title, Type: node.Type, Metadata: metadata})
		if err != nil {
			return nil, err
		}
		ids[node.Key] = bead.ID
	}
	if s.createErr != nil {
		return nil, s.createErr
	}
	return &beads.GraphApplyResult{IDs: ids}, nil
}

func (s *unansweredGraphStore) Create(b beads.Bead) (beads.Bead, error) {
	if s.refuse && s.graphCreates > 0 {
		return beads.Bead{}, s.createErr
	}
	return s.MemStore.Create(b)
}

func (s *unansweredGraphStore) List(query beads.ListQuery) ([]beads.Bead, error) {
	if s.lookupErr != nil && query.Live && query.Metadata[beadmeta.Graphv2RootKeyMetadataKey] != "" {
		return nil, s.lookupErr
	}
	return s.MemStore.List(query)
}

// graphSettleTestDeps returns deps on store with a clock that doesn't sleep.
func graphSettleTestDeps(t *testing.T, store *unansweredGraphStore) SlingDeps {
	t.Helper()
	formulaDir := t.TempDir()
	writeGraphV2ConvoyFormula(t, formulaDir)
	deps := testDeps(graphV2SlingTestConfig(t, formulaDir), runtime.NewFake(), newFakeRunner().run)
	enableGraphApply(t)
	deps.CityPath = t.TempDir()
	deps = withStore(deps, store)
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	deps.GraphSettle = molecule.SettleOptions{
		Now: func() time.Time { return now },
		Sleep: func(_ context.Context, d time.Duration) error {
			now = now.Add(d)
			return nil
		},
	}
	return deps
}

func slingGraphWork(deps SlingDeps, target string, force bool) (SlingResult, error) {
	a := config.Agent{Name: "mayor", MaxActiveSessions: intPtr(1)}
	return DoSling(SlingOpts{Target: a, BeadOrFormula: target, OnFormula: "graph-work", Force: force}, deps, deps.Store)
}

// syntheticConvoyStatus returns the status of the one input convoy that a
// launch on a plain bead created.
func syntheticConvoyStatus(t *testing.T, store beads.Store) string {
	t.Helper()
	convoys, err := store.List(beads.ListQuery{Type: "convoy", IncludeClosed: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(convoys) != 1 {
		t.Fatalf("input convoys = %+v, want exactly 1", convoys)
	}
	return convoys[0].Status
}

func TestSlingAdoptsGraphWrittenByUnansweredCreate(t *testing.T) {
	for name, createErr := range map[string]error{"503": errGraphCreateBusy, "timeout": errGraphCreateTimeout} {
		t.Run(name, func(t *testing.T) {
			store := &unansweredGraphStore{MemStore: beads.NewMemStore(), createErr: createErr}
			deps := graphSettleTestDeps(t, store)
			source, err := store.Create(beads.Bead{Title: "work"})
			if err != nil {
				t.Fatal(err)
			}

			result, err := slingGraphWork(deps, source.ID, false)
			live := liveGraphV2Roots(t, store)
			if err != nil {
				t.Errorf("DoSling: %v", err)
			}
			if len(live) != 1 {
				t.Fatalf("live roots = %d, want exactly 1", len(live))
			}
			if result.WorkflowID != live[0].ID {
				t.Errorf("WorkflowID = %q, want the live root %s", result.WorkflowID, live[0].ID)
			}
			if store.graphCreates != 1 {
				t.Errorf("graph creates = %d, want 1", store.graphCreates)
			}
			if got := syntheticConvoyStatus(t, store); got != "open" {
				t.Errorf("input convoy is %s, want open", got)
			}
		})
	}
}

func TestSlingClosesInputConvoyWhenStoreRefusesGraphCreate(t *testing.T) {
	for _, tt := range []struct {
		name      string
		createErr error
		wantText  []string
		creates   int
	}{
		{"503 to every create", errGraphCreateBusy, []string{"root key", "503 busy"}, 2},
		{"invalid plan", errGraphCreateInvalid, []string{"400 invalid_request"}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := &unansweredGraphStore{MemStore: beads.NewMemStore(), createErr: tt.createErr, refuse: true}
			deps := graphSettleTestDeps(t, store)
			source, err := store.Create(beads.Bead{Title: "work"})
			if err != nil {
				t.Fatal(err)
			}

			_, err = slingGraphWork(deps, source.ID, false)
			for _, text := range tt.wantText {
				if err == nil || !strings.Contains(err.Error(), text) {
					t.Errorf("DoSling error = %v, want it to contain %q", err, text)
				}
			}
			if store.graphCreates != tt.creates {
				t.Errorf("graph creates = %d, want %d", store.graphCreates, tt.creates)
			}
			if live := liveGraphV2Roots(t, store); len(live) != 0 {
				t.Errorf("live roots = %+v, want none", live)
			}
			if got := syntheticConvoyStatus(t, store); got != "closed" {
				t.Errorf("input convoy is %s, want closed", got)
			}
		})
	}
}

func TestSlingKeepsInputConvoyWhenGraphCreateIsUnsettled(t *testing.T) {
	store := &unansweredGraphStore{MemStore: beads.NewMemStore(), createErr: errGraphCreateBusy, lookupErr: errors.New("bd list: broken")}
	deps := graphSettleTestDeps(t, store)
	source, err := store.Create(beads.Bead{Title: "work"})
	if err != nil {
		t.Fatal(err)
	}

	_, err = slingGraphWork(deps, source.ID, false)
	var unsettled *molecule.UnsettledGraphError
	if !errors.As(err, &unsettled) {
		t.Errorf("DoSling error = %v, want UnsettledGraphError", err)
	}
	if store.graphCreates != 1 {
		t.Errorf("graph creates = %d, want 1", store.graphCreates)
	}
	if got := syntheticConvoyStatus(t, store); got != "open" {
		t.Errorf("input convoy is %s, want open for a run that may still appear", got)
	}
}

// forceRelaunch starts a run on a convoy, so that the next launch has the same
// root key, and then replaces it on the store as change left it.
func forceRelaunch(t *testing.T, change func(*unansweredGraphStore)) (store *unansweredGraphStore, replaced string, result SlingResult, err error) {
	t.Helper()
	store = &unansweredGraphStore{MemStore: beads.NewMemStore()}
	deps := graphSettleTestDeps(t, store)
	convoy, err := store.Create(beads.Bead{Title: "input", Type: "convoy"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := slingGraphWork(deps, convoy.ID, false)
	if err != nil {
		t.Fatalf("first launch: %v", err)
	}
	change(store)
	store.graphCreates = 0
	result, err = slingGraphWork(deps, convoy.ID, true)
	if store.graphCreates != 1 {
		t.Errorf("graph creates of the forced launch = %d, want 1", store.graphCreates)
	}
	return store, first.WorkflowID, result, err
}

func requireClosedRoot(t *testing.T, store beads.Store, id string) {
	t.Helper()
	root, err := store.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if root.Status != "closed" {
		t.Errorf("replaced root %s is %s, want closed", id, root.Status)
	}
}

func TestSlingForceAdoptsReplacementWrittenByUnansweredCreate(t *testing.T) {
	store, replaced, result, err := forceRelaunch(t, func(s *unansweredGraphStore) { s.createErr = errGraphCreateBusy })
	if err != nil {
		t.Errorf("forced DoSling: %v", err)
	}
	requireClosedRoot(t, store, replaced)
	live := liveGraphV2Roots(t, store)
	if len(live) != 1 || live[0].ID == replaced || result.WorkflowID != live[0].ID {
		t.Errorf("live roots = %+v and WorkflowID = %q, want only the replacement of %s", live, result.WorkflowID, replaced)
	}
}

func TestSlingForceLeavesReplacedRootClosedWhenUnsettled(t *testing.T) {
	store, replaced, _, err := forceRelaunch(t, func(s *unansweredGraphStore) {
		s.createErr, s.lookupErr = errGraphCreateBusy, errors.New("bd list: broken")
	})
	var unsettled *molecule.UnsettledGraphError
	if !errors.As(err, &unsettled) || !strings.Contains(err.Error(), "replaced root "+replaced) {
		t.Errorf("forced DoSling error = %v, want UnsettledGraphError that names the replaced root %s", err, replaced)
	}
	requireClosedRoot(t, store, replaced)
}

func TestSlingForceRestoresReplacedRootWhenCreateIsRefused(t *testing.T) {
	store, replaced, _, err := forceRelaunch(t, func(s *unansweredGraphStore) {
		s.createErr, s.refuse = errGraphCreateInvalid, true
	})
	if err == nil || strings.Contains(err.Error(), "stays closed") {
		t.Errorf("forced DoSling error = %v, want the refusal alone", err)
	}
	if live := liveGraphV2Roots(t, store); len(live) != 1 || live[0].ID != replaced {
		t.Errorf("live roots = %+v, want the restored root %s", live, replaced)
	}
}
