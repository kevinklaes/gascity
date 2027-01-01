package molecule

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/formula"
)

const settleTestRootKey = "graphv2-root:input:wf"

var (
	errSettleBusy    = errors.New("bd create --graph: exit status 1: graph create: applyBatch: bd serve at https://bd.example answered 503 busy: the store is busy")
	errSettleTimeout = errors.New("bd create --graph: timed out after 45s")
)

// settleAnswer is what the store does for one graph create.
type settleAnswer struct {
	// nodes is how many of the plan's beads are written, root first. Negative
	// means all of them.
	nodes int
	// afterLookups delays the write until that many root lookups have run.
	afterLookups int
	// withNextCreate delays the write until the next graph create arrives.
	withNextCreate bool
	// atSingleCreate delays the write until that bead of the one-by-one
	// fallback is about to be created. Zero doesn't delay it.
	atSingleCreate int
	// restAfterLookups writes the beads left out by nodes that many root
	// lookups later. Zero never writes them.
	restAfterLookups int
	// afterWrite changes the graph once it is written.
	afterWrite func(ids map[string]string)
	err        error
}

type settleWrite struct {
	plan       *beads.GraphApplyPlan
	ids        map[string]string
	upTo       int
	atLookup   int
	atCreate   int
	afterWrite func(ids map[string]string)
}

// settleStore writes graphs the way its answers say, whatever it returns.
type settleStore struct {
	*beads.MemStore
	t       *testing.T
	answers []settleAnswer

	// calls logs the store calls in order: apply, lookup, create, close.
	calls     []string
	lookups   int
	waiting   []settleWrite
	nextApply []settleWrite
	fallback  []settleWrite
	// liveAtApply records the open roots seen by each graph create.
	liveAtApply [][]string

	lookupErr func(lookup int) error
	createErr func(create int) error
	updateErr func(update int) error
	closeErr  error
	// sourceStatus is the status that bd recorded for a bead whose Status
	// reads as open.
	sourceStatus map[string]string
}

func (s *settleStore) count(call string) int {
	n := 0
	for _, c := range s.calls {
		if c == call {
			n++
		}
	}
	return n
}

func (s *settleStore) ApplyGraphPlan(_ context.Context, plan *beads.GraphApplyPlan) (*beads.GraphApplyResult, error) {
	s.calls = append(s.calls, "apply")
	for _, w := range s.nextApply {
		s.write(w)
	}
	s.nextApply = nil
	s.liveAtApply = append(s.liveAtApply, s.liveRootIDs())

	if len(s.answers) == 0 {
		s.t.Fatal("unexpected graph create")
	}
	answer := s.answers[0]
	if len(s.answers) > 1 {
		s.answers = s.answers[1:]
	}
	upTo := answer.nodes
	if upTo < 0 {
		upTo = len(plan.Nodes)
	}
	w := settleWrite{plan: plan, ids: map[string]string{}, upTo: upTo, atLookup: s.lookups + answer.afterLookups, atCreate: answer.atSingleCreate, afterWrite: answer.afterWrite}
	switch {
	case answer.withNextCreate:
		s.nextApply = append(s.nextApply, w)
	case answer.atSingleCreate > 0:
		s.fallback = append(s.fallback, w)
	case answer.afterLookups > 0:
		s.waiting = append(s.waiting, w)
	default:
		s.write(w)
	}
	if answer.restAfterLookups > 0 {
		rest := w
		rest.upTo = len(plan.Nodes)
		rest.atLookup = s.lookups + answer.restAfterLookups
		s.waiting = append(s.waiting, rest)
	}
	if answer.err != nil {
		return nil, answer.err
	}
	return &beads.GraphApplyResult{IDs: w.ids}, nil
}

// write creates the plan's first w.upTo beads that don't exist yet.
func (s *settleStore) write(w settleWrite) {
	s.t.Helper()
	for _, node := range w.plan.Nodes[:w.upTo] {
		if w.ids[node.Key] != "" {
			continue
		}
		metadata := map[string]string{}
		for k, v := range node.Metadata {
			metadata[k] = v
		}
		for k, ref := range node.MetadataRefs {
			metadata[k] = w.ids[ref]
		}
		bead, err := s.MemStore.Create(beads.Bead{Title: node.Title, Type: node.Type, Metadata: metadata})
		if err != nil {
			s.t.Fatal(err)
		}
		w.ids[node.Key] = bead.ID
	}
	if w.afterWrite != nil {
		w.afterWrite(w.ids)
	}
}

func (s *settleStore) List(query beads.ListQuery) ([]beads.Bead, error) {
	if query.Metadata[beadmeta.Graphv2RootKeyMetadataKey] == "" {
		found, err := s.MemStore.List(query)
		for i := range found {
			if status := s.sourceStatus[found[i].ID]; status != "" {
				found[i].SourceStatus = status
			}
		}
		return found, err
	}
	s.calls = append(s.calls, "lookup")
	s.lookups++
	if !query.Live || query.TierMode != beads.TierBoth {
		s.t.Errorf("root lookup = %+v, want a live read of both tiers", query)
	}
	var waiting []settleWrite
	for _, w := range s.waiting {
		if s.lookups > w.atLookup {
			s.write(w)
		} else {
			waiting = append(waiting, w)
		}
	}
	s.waiting = waiting
	if s.lookupErr != nil {
		if err := s.lookupErr(s.lookups); err != nil {
			return nil, err
		}
	}
	return s.MemStore.List(query)
}

func (s *settleStore) Create(b beads.Bead) (beads.Bead, error) {
	s.calls = append(s.calls, "create")
	for _, w := range s.fallback {
		if w.atCreate == s.count("create") {
			s.write(w)
		}
	}
	if s.createErr != nil {
		if err := s.createErr(s.count("create")); err != nil {
			return beads.Bead{}, err
		}
	}
	return s.MemStore.Create(b)
}

func (s *settleStore) Update(id string, opts beads.UpdateOpts) error {
	s.calls = append(s.calls, "update")
	if s.updateErr != nil {
		if err := s.updateErr(s.count("update")); err != nil {
			return err
		}
	}
	return s.MemStore.Update(id, opts)
}

func (s *settleStore) CloseAll(ids []string, metadata map[string]string) (int, error) {
	s.calls = append(s.calls, "close")
	if s.closeErr != nil {
		return 0, s.closeErr
	}
	return s.MemStore.CloseAll(ids, metadata)
}

func (s *settleStore) open() []beads.Bead {
	s.t.Helper()
	open, err := s.ListOpen()
	if err != nil {
		s.t.Fatal(err)
	}
	return open
}

func (s *settleStore) liveRootIDs() []string {
	s.t.Helper()
	var ids []string
	for _, bead := range s.open() {
		if bead.Metadata[beadmeta.Graphv2RootKeyMetadataKey] != "" {
			ids = append(ids, bead.ID)
		}
	}
	return ids
}

func (s *settleStore) setStatus(id, status string) {
	s.t.Helper()
	if err := s.MemStore.Update(id, beads.UpdateOpts{Status: &status}); err != nil {
		s.t.Fatal(err)
	}
}

// requireOnlyMarkedFailed checks that every root of the launch except kept is
// closed with a molecule_failed mark, and returns how many there are.
func (s *settleStore) requireOnlyMarkedFailed(kept string) int {
	s.t.Helper()
	roots, err := s.MemStore.List(beads.ListQuery{
		Metadata:      map[string]string{beadmeta.Graphv2RootKeyMetadataKey: settleTestRootKey},
		IncludeClosed: true,
		TierMode:      beads.TierBoth,
	})
	if err != nil {
		s.t.Fatal(err)
	}
	others := 0
	for _, root := range roots {
		failed := root.Metadata[beadmeta.MoleculeFailedMetadataKey] == "true"
		if root.ID == kept {
			if failed {
				s.t.Errorf("kept root %s is marked molecule_failed", root.ID)
			}
			continue
		}
		others++
		if root.Status != "closed" || !failed {
			s.t.Errorf("root %s is %s with molecule_failed=%t, want closed and marked", root.ID, root.Status, failed)
		}
	}
	return others
}

// settleClock replaces the clock, so a wait of minutes takes no time.
type settleClock struct {
	now     time.Time
	slept   time.Duration
	notices []string
}

func (c *settleClock) options() SettleOptions {
	c.now = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	return SettleOptions{
		Notify: func(message string) { c.notices = append(c.notices, message) },
		Now:    func() time.Time { return c.now },
		Sleep: func(ctx context.Context, d time.Duration) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			c.now = c.now.Add(d)
			c.slept += d
			return nil
		},
	}
}

func settleRecipe() *formula.Recipe {
	return &formula.Recipe{
		Name: "wf",
		Steps: []formula.RecipeStep{
			{ID: "wf", Title: "Workflow", Type: "task", IsRoot: true, Metadata: map[string]string{
				beadmeta.KindMetadataKey:             beadmeta.KindWorkflow,
				beadmeta.Graphv2RootKeyMetadataKey:   settleTestRootKey,
				beadmeta.InputConvoyIDMetadataKey:    "input",
				beadmeta.FormulaContractMetadataKey:  beadmeta.FormulaContractGraphV2,
				beadmeta.FormulaNameMetadataKey:      "wf",
				beadmeta.WorkflowExpandedMetadataKey: "true",
			}},
			{ID: "wf.plan", Title: "Plan", Type: "task"},
			// A loop's first attempt has a step ref that isn't its step ID.
			{ID: "wf.build", Title: "Build", Type: "task", Metadata: map[string]string{beadmeta.StepRefMetadataKey: "build.iteration.1"}},
		},
		Deps: []formula.RecipeDep{
			{StepID: "wf.build", DependsOnID: "wf.plan", Type: "blocks"},
		},
	}
}

func settleLaunch(t *testing.T, store *settleStore) (*Result, *settleClock, error) {
	t.Helper()
	store.t = t
	if store.MemStore == nil {
		store.MemStore = beads.NewMemStore()
	}
	enableGraphApplyForTest(t)
	clock := &settleClock{}
	result, err := Instantiate(context.Background(), beadstest.GraphMolecule(store), settleRecipe(), Options{Settle: clock.options()})
	return result, clock, err
}

func requireOneRoot(t *testing.T, store *settleStore, result *Result) {
	t.Helper()
	live := store.liveRootIDs()
	if len(live) != 1 {
		t.Fatalf("live roots = %v, want exactly 1", live)
	}
	if result == nil || result.RootID != live[0] {
		t.Fatalf("result = %+v, want root %s", result, live[0])
	}
	if !result.GraphWorkflow || result.Created != 3 || len(result.IDMapping) != 3 {
		t.Fatalf("result = %+v, want a graph workflow with 3 beads", result)
	}
	for _, step := range []string{"wf.plan", "wf.build"} {
		bead, err := store.Get(result.IDMapping[step])
		if err != nil {
			t.Fatalf("step %s: %v", step, err)
		}
		if got := bead.Metadata[beadmeta.RootBeadIDMetadataKey]; got != live[0] {
			t.Fatalf("step %s belongs to root %q, want %s", step, got, live[0])
		}
	}
}

func TestInstantiateAdoptsGraphWrittenByUnansweredCreate(t *testing.T) {
	tests := []struct {
		name   string
		answer settleAnswer
		waits  bool
		grow   bool
	}{
		{name: "answers 503", answer: settleAnswer{nodes: -1, err: errSettleBusy}},
		{name: "times out", answer: settleAnswer{nodes: -1, err: errSettleTimeout}},
		{name: "returns no ids", answer: settleAnswer{nodes: -1, err: errors.New("bd create --graph: graph apply result missing IDs for keys: wf.plan")}},
		{name: "visible after several lookups", answer: settleAnswer{nodes: -1, afterLookups: 5, err: errSettleBusy}, waits: true},
		{name: "partly visible first", answer: settleAnswer{nodes: 2, restAfterLookups: 5, err: errSettleTimeout}, waits: true},
		{name: "run has already grown", answer: settleAnswer{nodes: -1, err: errSettleBusy}, grow: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &settleStore{MemStore: beads.NewMemStore()}
			if tt.grow {
				tt.answer.afterWrite = func(ids map[string]string) {
					store.setStatus(ids["wf.plan"], "closed")
					for ref, failed := range map[string]string{"build.iteration.2": "true", "plan.fanout.1": ""} {
						if _, err := store.MemStore.Create(beads.Bead{Title: ref, Metadata: map[string]string{
							beadmeta.RootBeadIDMetadataKey:     ids["wf"],
							beadmeta.StepRefMetadataKey:        ref,
							beadmeta.MoleculeFailedMetadataKey: failed,
						}}); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			store.answers = []settleAnswer{tt.answer}

			result, clock, err := settleLaunch(t, store)
			if err != nil {
				t.Fatalf("Instantiate: %v", err)
			}
			requireOneRoot(t, store, result)
			if got := store.count("apply"); got != 1 {
				t.Errorf("graph creates = %d, want 1", got)
			}
			if got := store.count("create"); got != 0 {
				t.Errorf("beads created one by one = %d, want 0", got)
			}
			if got := store.count("close"); got != 0 {
				t.Errorf("closes = %d, want 0", got)
			}
			if waited := clock.slept > 0; waited != tt.waits || waited != (len(clock.notices) == 1) {
				t.Errorf("slept %s with notices %q, want a wait: %t", clock.slept, clock.notices, tt.waits)
			}
		})
	}
}

func TestInstantiateFailsWhenStoreRefusesEveryCreate(t *testing.T) {
	store := &settleStore{
		answers:   []settleAnswer{{err: errSettleBusy}},
		createErr: func(int) error { return errSettleBusy },
	}
	result, clock, err := settleLaunch(t, store)
	if err == nil {
		t.Fatalf("Instantiate = %+v, want an error", result)
	}
	if !strings.Contains(err.Error(), settleTestRootKey) || !strings.Contains(err.Error(), "503 busy") {
		t.Errorf("error = %q, want the root key and the store's last answer", err)
	}
	var unsettled *UnsettledGraphError
	if errors.As(err, &unsettled) {
		t.Errorf("error = %v, want a settled failure", err)
	}
	if open := store.open(); len(open) != 0 {
		t.Errorf("open beads = %+v, want none", open)
	}
	if want := 2 * graphSettleWait; clock.slept != want {
		t.Errorf("slept %s, want the full wait after each graph create, %s", clock.slept, want)
	}
}

func TestInstantiateClosesBeadsOfFailedSequentialCreate(t *testing.T) {
	store := &settleStore{
		answers: []settleAnswer{{err: errSettleTimeout}},
		createErr: func(create int) error {
			if create == 3 {
				return errSettleTimeout
			}
			return nil
		},
	}
	_, _, err := settleLaunch(t, store)
	if err == nil || !strings.Contains(err.Error(), settleTestRootKey) {
		t.Fatalf("Instantiate error = %v, want one that names the root key", err)
	}
	if got := store.count("create"); got != 3 {
		t.Fatalf("beads created one by one = %d, want 3", got)
	}
	if open := store.open(); len(open) != 0 {
		t.Errorf("open beads = %+v, want none", open)
	}
}

func TestInstantiateDoesNotAdoptFailedSequentialCreate(t *testing.T) {
	store := &settleStore{
		answers: []settleAnswer{{err: errSettleTimeout}},
		// The third update activates the last bead, so all of them exist.
		updateErr: func(update int) error {
			if update == 3 {
				return errSettleTimeout
			}
			return nil
		},
	}
	result, _, err := settleLaunch(t, store)
	if err == nil || !strings.Contains(err.Error(), settleTestRootKey) {
		t.Fatalf("Instantiate = %+v, %v, want an error that names the root key", result, err)
	}
	if create, update := store.count("create"), store.count("update"); create != 3 || update != 3 {
		t.Fatalf("single creates = %d and updates = %d, want 3 and 3", create, update)
	}
	if open := store.open(); len(open) != 0 {
		t.Errorf("open beads = %+v, want none", open)
	}
	if closed := store.requireOnlyMarkedFailed(""); closed != 1 {
		t.Errorf("closed roots = %d, want 1", closed)
	}
}

func TestInstantiateDoesNotAdoptHalfWiredRoot(t *testing.T) {
	var halfWired string
	store := &settleStore{MemStore: beads.NewMemStore()}
	store.answers = []settleAnswer{
		{nodes: -1, err: errSettleTimeout, afterWrite: func(ids map[string]string) {
			halfWired = ids["wf"]
			if err := store.SetMetadata(ids["wf.plan"], beadmeta.InstantiatingMetadataKey, "true"); err != nil {
				t.Fatal(err)
			}
		}},
		{nodes: -1},
	}
	result, clock, err := settleLaunch(t, store)
	if err != nil {
		t.Fatalf("Instantiate: %v", err)
	}
	requireOneRoot(t, store, result)
	if result.RootID == halfWired {
		t.Errorf("adopted the half-wired root %s", halfWired)
	}
	if closed := store.requireOnlyMarkedFailed(result.RootID); closed != 1 {
		t.Errorf("closed roots = %d, want 1", closed)
	}
	if clock.slept != graphSettleWait {
		t.Errorf("slept %s, want the full wait, %s", clock.slept, graphSettleWait)
	}
}

func TestInstantiateFallsBackAfterTwoUnansweredCreates(t *testing.T) {
	tests := []struct {
		name string
		// lateAt is the single create at which the second graph lands.
		lateAt     int
		wantClosed int
	}{
		{name: "nothing written"},
		{name: "second graph lands before the fallback's root", lateAt: 1, wantClosed: 1},
		{name: "second graph lands after the fallback's root", lateAt: 3, wantClosed: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			second := settleAnswer{err: errSettleTimeout}
			lateRoot := ""
			if tt.lateAt > 0 {
				second.nodes, second.atSingleCreate = -1, tt.lateAt
				second.afterWrite = func(ids map[string]string) { lateRoot = ids["wf"] }
			}
			store := &settleStore{answers: []settleAnswer{{err: errSettleBusy}, second}}
			result, _, err := settleLaunch(t, store)
			if err != nil {
				t.Fatalf("Instantiate: %v", err)
			}
			requireOneRoot(t, store, result)
			if keptLate := result.RootID == lateRoot; keptLate != (tt.lateAt == 1) {
				t.Errorf("kept root %s with late root %q, want the oldest", result.RootID, lateRoot)
			}
			if apply, create := store.count("apply"), store.count("create"); apply != 2 || create != 3 {
				t.Errorf("graph creates = %d and single creates = %d, want 2 and 3", apply, create)
			}
			if closed := store.requireOnlyMarkedFailed(result.RootID); closed != tt.wantClosed {
				t.Errorf("closed roots = %d, want %d", closed, tt.wantClosed)
			}
			if tt.wantClosed == 0 && store.count("close") != 0 {
				t.Errorf("closes = %d, want 0", store.count("close"))
			}
			if open := store.open(); len(open) != 3 {
				t.Errorf("open beads = %d, want only the 3 of the kept run", len(open))
			}
		})
	}
}

func TestInstantiateGoesBeadByBeadWhenSecondCreateIsUnsupported(t *testing.T) {
	newStore := func() *settleStore {
		return &settleStore{answers: []settleAnswer{
			{err: errSettleBusy},
			{err: fmt.Errorf("bd create --graph: %w", beads.ErrGraphApplyUnsupported)},
		}}
	}
	t.Run("created", func(t *testing.T) {
		store := newStore()
		result, clock, err := settleLaunch(t, store)
		if err != nil {
			t.Fatalf("Instantiate: %v", err)
		}
		requireOneRoot(t, store, result)
		if apply, create := store.count("apply"), store.count("create"); apply != 2 || create != 3 {
			t.Errorf("graph creates = %d and single creates = %d, want 2 and 3", apply, create)
		}
		if clock.slept != graphSettleWait {
			t.Errorf("slept %s, want only the wait for the first create, %s", clock.slept, graphSettleWait)
		}
		// Only the create in place of a graph apply wires the plan's ownership edges.
		deps, err := store.DepList(result.IDMapping["wf.plan"], "down")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(deps, func(d beads.Dep) bool { return d.DependsOnID == result.RootID && d.Type == "tracks" }) {
			t.Errorf("deps of the first step = %+v, want one that tracks root %s", deps, result.RootID)
		}
	})
	t.Run("rolled back", func(t *testing.T) {
		store := newStore()
		store.createErr = func(create int) error {
			if create == 3 {
				return errSettleBusy
			}
			return nil
		}
		_, _, err := settleLaunch(t, store)
		if err == nil || IsUnsettledGraphError(err) || !strings.Contains(err.Error(), settleTestRootKey) {
			t.Fatalf("Instantiate error = %v, want a settled failure that names the root key", err)
		}
		if beads := allBeads(t, store.MemStore); len(beads) != 0 {
			t.Errorf("beads = %+v, want none after the rollback", beads)
		}
	})
}

func TestInstantiateIgnoresBeadWithRootKeyThatIsNoRoot(t *testing.T) {
	store := &settleStore{MemStore: beads.NewMemStore(), answers: []settleAnswer{{nodes: -1, err: errSettleBusy}}}
	task, err := store.MemStore.Create(beads.Bead{Title: "task", Type: "task", Metadata: map[string]string{
		beadmeta.Graphv2RootKeyMetadataKey: settleTestRootKey,
	}})
	if err != nil {
		t.Fatal(err)
	}
	result, _, err := settleLaunch(t, store)
	if err != nil {
		t.Fatalf("Instantiate: %v", err)
	}
	if result.RootID == task.ID || result.Created != 3 {
		t.Errorf("result = %+v, want the written run and not task %s", result, task.ID)
	}
	if got, err := store.Get(task.ID); err != nil || got.Status != "open" {
		t.Errorf("task = %+v, %v, want it left open", got, err)
	}
	if got := strings.Join(store.calls, " "); got != "apply lookup" {
		t.Errorf("store calls = %q, want one create and one lookup", got)
	}
}

func TestInstantiateCreatesAgainAfterFullWaitWithoutRoot(t *testing.T) {
	store := &settleStore{answers: []settleAnswer{{err: errSettleBusy}, {nodes: -1}}}
	result, clock, err := settleLaunch(t, store)
	if err != nil {
		t.Fatalf("Instantiate: %v", err)
	}
	requireOneRoot(t, store, result)
	if got := store.count("apply"); got != 2 {
		t.Errorf("graph creates = %d, want 2", got)
	}
	if clock.slept != graphSettleWait {
		t.Errorf("slept %s, want %s", clock.slept, graphSettleWait)
	}
	if len(clock.notices) != 1 || !strings.Contains(clock.notices[0], settleTestRootKey) || !strings.Contains(clock.notices[0], "1m30s") {
		t.Errorf("notices = %q, want one with the wait and the root key", clock.notices)
	}
}

func TestInstantiateRepeatsFailedLookupBeforeAnyCreate(t *testing.T) {
	store := &settleStore{
		answers: []settleAnswer{{nodes: -1, err: errSettleBusy}},
		lookupErr: func(lookup int) error {
			if lookup == 1 {
				return &beads.PartialResultError{Op: "bd list", Err: errors.New("one tier could not be read")}
			}
			return nil
		},
	}
	result, _, err := settleLaunch(t, store)
	if err != nil {
		t.Fatalf("Instantiate: %v", err)
	}
	requireOneRoot(t, store, result)
	if got, want := strings.Join(store.calls, " "), "apply lookup lookup"; got != want {
		t.Errorf("store calls = %q, want %q", got, want)
	}
}

func TestInstantiateStopsWhenLookupsNeverWork(t *testing.T) {
	lookupErr := errors.New("bd list: broken")
	store := &settleStore{
		answers:   []settleAnswer{{err: errSettleBusy}},
		lookupErr: func(int) error { return lookupErr },
	}
	_, clock, err := settleLaunch(t, store)
	var unsettled *UnsettledGraphError
	if !errors.As(err, &unsettled) {
		t.Fatalf("Instantiate error = %v, want UnsettledGraphError", err)
	}
	if unsettled.RootKey != settleTestRootKey || !strings.Contains(err.Error(), "may still appear") || !strings.Contains(err.Error(), settleTestRootKey) {
		t.Errorf("error = %q, want that a run may still appear, with the root key", err)
	}
	if !errors.Is(err, errSettleBusy) || !errors.Is(err, lookupErr) {
		t.Errorf("error = %v, want both answers of the store in the chain", err)
	}
	if apply, create := store.count("apply"), store.count("create"); apply != 1 || create != 0 {
		t.Errorf("graph creates = %d and single creates = %d, want 1 and 0", apply, create)
	}
	if clock.slept != graphSettleWait {
		t.Errorf("slept %s, want %s", clock.slept, graphSettleWait)
	}
}

func TestInstantiateClosesIncompleteRootBeforeNextCreate(t *testing.T) {
	store := &settleStore{answers: []settleAnswer{{nodes: 2, err: errSettleTimeout}, {nodes: -1}}}
	result, clock, err := settleLaunch(t, store)
	if err != nil {
		t.Fatalf("Instantiate: %v", err)
	}
	requireOneRoot(t, store, result)
	if len(store.liveAtApply) != 2 || len(store.liveAtApply[1]) != 0 {
		t.Errorf("live roots at each graph create = %v, want none at the second", store.liveAtApply)
	}
	if closed := store.requireOnlyMarkedFailed(result.RootID); closed != 1 {
		t.Errorf("closed roots = %d, want 1", closed)
	}
	if open := store.open(); len(open) != 3 {
		t.Errorf("open beads = %d, want only the 3 of the new run", len(open))
	}
	if clock.slept != graphSettleWait {
		t.Errorf("slept %s, want the full wait for the rest of the graph, %s", clock.slept, graphSettleWait)
	}
}

func TestInstantiateStopsWhenIncompleteRootCannotBeClosed(t *testing.T) {
	store := &settleStore{
		answers:  []settleAnswer{{nodes: 2, err: errSettleTimeout}},
		closeErr: errors.New("bd close: broken"),
	}
	_, _, err := settleLaunch(t, store)
	var unsettled *UnsettledGraphError
	if !errors.As(err, &unsettled) {
		t.Fatalf("Instantiate error = %v, want UnsettledGraphError", err)
	}
	live := store.liveRootIDs()
	if len(live) != 1 || len(unsettled.RootIDs) != 1 || unsettled.RootIDs[0] != live[0] || !strings.Contains(err.Error(), live[0]) {
		t.Errorf("error = %v with roots %v, want it to name the live root %v", err, unsettled.RootIDs, live)
	}
	if apply, create := store.count("apply"), store.count("create"); apply != 1 || create != 0 {
		t.Errorf("graph creates = %d and single creates = %d, want 1 and 0", apply, create)
	}
}

func TestInstantiateKeepsOneOfTwoRoots(t *testing.T) {
	tests := []struct {
		name string
		// secondErr is the answer to the second create, which always writes.
		secondErr error
		// started is the create whose first step a worker has claimed.
		started int
		// parked is the create whose first step bd reports as blocked.
		parked   int
		wantRoot int
	}{
		{name: "late duplicate, none started, keeps the oldest", wantRoot: 1},
		{name: "late duplicate, keeps the started one", started: 2, wantRoot: 2},
		{name: "late duplicate, keeps the one with a parked step", parked: 2, wantRoot: 2},
		{name: "both unanswered, keeps the oldest", secondErr: errSettleTimeout, wantRoot: 1},
		{name: "both unanswered, keeps the started one", secondErr: errSettleTimeout, started: 2, wantRoot: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &settleStore{MemStore: beads.NewMemStore(), sourceStatus: map[string]string{}}
			rootOf := map[int]string{}
			written := func(create int) func(map[string]string) {
				return func(ids map[string]string) {
					rootOf[create] = ids["wf"]
					if create == tt.started {
						store.setStatus(ids["wf.plan"], "in_progress")
					}
					if create == tt.parked {
						store.sourceStatus[ids["wf.plan"]] = "blocked"
					}
				}
			}
			store.answers = []settleAnswer{
				{nodes: -1, withNextCreate: true, afterWrite: written(1), err: errSettleBusy},
				{nodes: -1, afterWrite: written(2), err: tt.secondErr},
			}
			result, _, err := settleLaunch(t, store)
			if err != nil {
				t.Fatalf("Instantiate: %v", err)
			}
			requireOneRoot(t, store, result)
			if result.RootID != rootOf[tt.wantRoot] {
				t.Errorf("kept root %s, want %s, written by create %d", result.RootID, rootOf[tt.wantRoot], tt.wantRoot)
			}
			if closed := store.requireOnlyMarkedFailed(result.RootID); closed != 1 {
				t.Errorf("closed roots = %d, want 1", closed)
			}
			if apply, create := store.count("apply"), store.count("create"); apply != 2 || create != 0 {
				t.Errorf("graph creates = %d and single creates = %d, want 2 and 0", apply, create)
			}
			if open := store.open(); len(open) != 3 {
				t.Errorf("open beads = %d, want only the 3 of the kept run", len(open))
			}
		})
	}
}

func TestInstantiateStopsWhenDuplicateCannotBeClosed(t *testing.T) {
	for _, tt := range []struct {
		name      string
		secondErr error
	}{
		{name: "second create answered"},
		{name: "both unanswered", secondErr: errSettleTimeout},
	} {
		t.Run(tt.name, func(t *testing.T) {
			closeErr := errors.New("bd close: broken")
			var kept, duplicate string
			store := &settleStore{closeErr: closeErr}
			store.answers = []settleAnswer{
				{nodes: -1, withNextCreate: true, err: errSettleBusy, afterWrite: func(ids map[string]string) { kept = ids["wf"] }},
				{nodes: -1, err: tt.secondErr, afterWrite: func(ids map[string]string) { duplicate = ids["wf"] }},
			}
			_, _, err := settleLaunch(t, store)
			var unsettled *UnsettledGraphError
			if !errors.As(err, &unsettled) {
				t.Fatalf("Instantiate error = %v, want UnsettledGraphError", err)
			}
			if len(unsettled.RootIDs) != 1 || unsettled.RootIDs[0] != duplicate || unsettled.KeptID != kept {
				t.Errorf("error has roots %v and kept %q, want duplicate %s and kept %s", unsettled.RootIDs, unsettled.KeptID, duplicate, kept)
			}
			if !strings.Contains(err.Error(), duplicate) || !strings.Contains(err.Error(), kept) {
				t.Errorf("error = %q, want it to name %s and %s", err, duplicate, kept)
			}
			wantCreateErr := errSettleBusy
			if tt.secondErr != nil {
				wantCreateErr = tt.secondErr
			}
			if !errors.Is(err, wantCreateErr) || !errors.Is(err, closeErr) {
				t.Errorf("error = %v, want the create's and the close's answers in the chain", err)
			}
		})
	}
}

func TestInstantiateReportsUncheckedDuplicate(t *testing.T) {
	store := &settleStore{answers: []settleAnswer{{err: errSettleBusy}, {nodes: -1}}}
	store.lookupErr = func(int) error {
		if store.count("apply") == 2 {
			return errors.New("bd list: broken")
		}
		return nil
	}
	result, clock, err := settleLaunch(t, store)
	if err != nil {
		t.Fatalf("Instantiate: %v", err)
	}
	requireOneRoot(t, store, result)
	last := clock.notices[len(clock.notices)-1]
	if !strings.Contains(last, "could not check") || !strings.Contains(last, settleTestRootKey) {
		t.Errorf("last notice = %q, want that the check for a second run failed", last)
	}
	checks := 0
	for i := len(store.calls) - 1; store.calls[i] == "lookup"; i-- {
		checks++
	}
	if want := 1 + duplicateCheckRetries; checks != want {
		t.Errorf("lookups after the create = %d, want %d", checks, want)
	}
}

func TestInstantiateDoesNotSettleRefusedPlan(t *testing.T) {
	store := &settleStore{answers: []settleAnswer{{err: errors.New("bd create --graph: exit status 1: bd serve at https://bd.example answered 400 invalid_request: unknown dependency type")}}}
	_, clock, err := settleLaunch(t, store)
	if err == nil {
		t.Fatal("Instantiate error = nil, want the refusal")
	}
	if got := strings.Join(store.calls, " "); got != "apply" || clock.slept != 0 {
		t.Errorf("store calls = %q after %s, want one graph create and no wait", got, clock.slept)
	}
}

func TestInstantiateAddsNoStoreCallsToAnsweredCreate(t *testing.T) {
	store := &settleStore{answers: []settleAnswer{{nodes: -1}}}
	result, clock, err := settleLaunch(t, store)
	if err != nil {
		t.Fatalf("Instantiate: %v", err)
	}
	requireOneRoot(t, store, result)
	// One graph create and nothing else, as before the lookup existed.
	if got := strings.Join(store.calls, " "); got != "apply" {
		t.Errorf("store calls = %q, want %q", got, "apply")
	}
	if clock.slept != 0 || len(clock.notices) != 0 {
		t.Errorf("slept %s with notices %q, want neither", clock.slept, clock.notices)
	}
}

func TestInstantiateStopsWaitingWhenCanceled(t *testing.T) {
	store := &settleStore{t: t, MemStore: beads.NewMemStore(), answers: []settleAnswer{{err: errSettleBusy}}}
	enableGraphApplyForTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Instantiate(ctx, beadstest.GraphMolecule(store), settleRecipe(), Options{Settle: (&settleClock{}).options()})
	var unsettled *UnsettledGraphError
	if !errors.As(err, &unsettled) || !errors.Is(err, context.Canceled) || !errors.Is(err, errSettleBusy) {
		t.Fatalf("Instantiate error = %v, want UnsettledGraphError with the cancellation and the store's answer", err)
	}
	if got := store.count("apply"); got != 1 {
		t.Errorf("graph creates = %d, want 1", got)
	}
}

func TestGraphCreateMayHaveLanded(t *testing.T) {
	const (
		bdPath    = "bd create --graph: exit status 1: graph create: applyBatch: "
		inProcess = "native graph apply: applyBatch: "
		serve     = "bd serve at https://bd.example"
		service   = "the BDP service at https://bd.example"
	)
	for _, tt := range []struct {
		text string
		want bool
	}{
		// No answer, or an answer that says nothing about the write.
		{"bd create --graph: timed out after 45s", true},
		{"bd create --graph: signal: killed", true},
		{"bd create --graph: signal: terminated", true},
		{"bd create --graph: read tcp 127.0.0.1:1->127.0.0.1:2: connection reset by peer", true},
		{"bd create --graph: exit status 1: cannot reach bd serve at https://bd.example: applyBatch: connection refused", true},
		{"native graph apply: cannot reach bd serve at https://bd.example: applyBatch: no response headers from bd.example within 1m0s; the POST was not retried because it is not idempotent (it may or may not have been applied)", true},
		{"native graph apply: cannot reach BDP service at https://bd.example: unexpected EOF", true},
		{bdPath + serve + " answered 503 busy: the store is busy", true},
		{bdPath + serve + " answered 502", true},
		{bdPath + serve + " answered 504", true},
		{bdPath + serve + " answered 500 internal: internal error (request_id r1)", true},
		{inProcess + serve + " answered 503 busy: the store is busy", true},
		{inProcess + serve + " answered 501 not_implemented", true},
		{inProcess + "BDP service at https://bd.example answered 503 busy", true},

		// A success that can't be read.
		{"bd create --graph: parsing JSON: unexpected end of JSON input", true},
		{"bd create --graph: graph apply result missing IDs for keys: wf.step", true},
		{"native graph apply: graph apply result missing IDs for keys: wf.step", true},
		{`graph apply result missing root ID for "wf"`, true},
		{"graph apply result is nil", true},
		{inProcess + serve + " answered 200 with an empty body", true},
		{inProcess + service + " answered 200 with an empty value", true},
		{inProcess + "the BDP call answered 200 with no outcome", true},
		{inProcess + `the BDP call settled as "canceled", which the v0 surface cannot express`, true},
		{inProcess + "decoding the response from " + serve + ": unexpected end of JSON input", true},
		{inProcess + "decoding the reply from " + service + ": unexpected end of JSON input", true},
		{inProcess + "response from " + serve + " exceeds the 33554432-byte limit", true},
		{"native graph apply: bd serve returned 1 batch-apply results for 3 items", true},
		{`native graph apply: bd serve bound no id to key "wf", which items[0] declares`, true},
		{"native graph apply: batchApply item 0: bd serve answered a `revision` this client cannot read as a token (\"x\"): invalid syntax", true},

		// Nothing was written.
		{"bd create --graph: exit status 1: bd serve at https://bd.example:5030 answered 400 invalid_request: issue 503 is malformed", false},
		{"bd create --graph: exit status 1: bd serve at https://bd.example answered 401 unauthorized: invalid token", false},
		{inProcess + serve + " answered 409 dependency_cycle: the plan has a cycle", false},
		{inProcess + serve + " answered 413 too_large: the request is too large", false},
		{"bd create --graph: exit status 1: node 3 has empty title", false},
		{`step "wf.step": bead title contains unresolved variable(s) x`, false},
	} {
		if got := graphCreateMayHaveLanded(errors.New(tt.text)); got != tt.want {
			t.Errorf("graphCreateMayHaveLanded(%q) = %t, want %t", tt.text, got, tt.want)
		}
	}
	for _, tt := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"deadline exceeded", fmt.Errorf("create: %w", context.DeadlineExceeded), true},
		{"canceled", fmt.Errorf("create: %w", context.Canceled), true},
		{"unsupported", fmt.Errorf("native graph apply: %w", beads.ErrGraphApplyUnsupported), false},
		{"unsupported, with the text of an unknown outcome", fmt.Errorf("%w: %w", beads.ErrGraphApplyUnsupported, errSettleBusy), false},
		{"plan too large", fmt.Errorf("native graph apply: %w", &beads.GraphApplyTooLargeError{Items: 1200, Max: 1000}), false},
	} {
		if got := graphCreateMayHaveLanded(tt.err); got != tt.want {
			t.Errorf("%s: graphCreateMayHaveLanded(%v) = %t, want %t", tt.name, tt.err, got, tt.want)
		}
	}
}

func TestGraphSettleDeadlineFollowsRequestSize(t *testing.T) {
	plan := &beads.GraphApplyPlan{}
	for i := range 60 {
		plan.Nodes = append(plan.Nodes, beads.GraphApplyNode{Key: fmt.Sprintf("n%d", i)})
	}
	plan.Edges = make([]beads.GraphApplyEdge, 38)
	plan.Nodes[1].ParentKey = "n0"
	plan.Nodes[2].Assignee, plan.Nodes[2].AssignAfterCreate = "worker", true
	if got := graphSettleDeadline(plan); got != 90*time.Second {
		t.Errorf("deadline for 100 items = %s, want 1m30s", got)
	}
	plan.Edges = append(plan.Edges, beads.GraphApplyEdge{})
	if got := graphSettleDeadline(plan); got != 6*time.Minute {
		t.Errorf("deadline for 101 items = %s, want 6m", got)
	}
}
