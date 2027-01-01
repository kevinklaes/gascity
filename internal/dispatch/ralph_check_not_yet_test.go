package dispatch

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
)

// notYetUntilReadyScript answers "not yet" (exit 118) until a file named
// "ready" stands next to it, then passes.
const notYetUntilReadyScript = `#!/bin/sh
[ -e "$(dirname "$0")/ready" ] && exit 0
echo "still running" >&2
exit 118
`

// notYetInfraStderrScript answers "not yet" with a typed infrastructure string
// on stderr, which must not turn the answer into an infrastructure outcome.
const notYetInfraStderrScript = `#!/bin/sh
echo "access denied for user" >&2
exit 118
`

// notYetLoop is a compiled check step (a control of kind ralph) whose only
// iteration has closed. The control has a single attempt, so any answer that
// costs one closes it as failed. dependent is blocked on the control.
type notYetLoop struct {
	mem       *beads.MemStore
	store     *callCountingStore
	control   beads.Bead
	dependent beads.Bead
}

func newNotYetLoop(t *testing.T, checkPath string) notYetLoop {
	t.Helper()
	mem := beads.NewMemStore()
	root := mustCreate(t, mem, beads.Bead{
		Title: "workflow",
		Metadata: map[string]string{
			beadmeta.KindMetadataKey:            beadmeta.KindWorkflow,
			beadmeta.FormulaContractMetadataKey: beadmeta.FormulaContractGraphV2,
		},
	})
	control := mustCreate(t, mem, beads.Bead{
		Title: "verify loop",
		Metadata: map[string]string{
			beadmeta.KindMetadataKey:         beadmeta.KindRalph,
			beadmeta.RootBeadIDMetadataKey:   root.ID,
			beadmeta.StepRefMetadataKey:      "mol-test.verify",
			beadmeta.StepIDMetadataKey:       "verify",
			beadmeta.MaxAttemptsMetadataKey:  "1",
			beadmeta.CheckModeMetadataKey:    beadmeta.CheckModeExec,
			beadmeta.CheckPathMetadataKey:    checkPath,
			beadmeta.CheckTimeoutMetadataKey: "30s",
		},
	})
	iteration := mustCreate(t, mem, beads.Bead{
		Title: "verify loop iteration 1",
		Metadata: map[string]string{
			beadmeta.RootBeadIDMetadataKey: root.ID,
			beadmeta.StepRefMetadataKey:    "mol-test.verify.iteration.1",
			beadmeta.AttemptMetadataKey:    "1",
			beadmeta.OutcomeMetadataKey:    beadmeta.OutcomePass,
			"review.verdict":               "approved",
			// Present but empty: the control lacks the key, so it is copied.
			"review.note": "",
		},
	})
	mustClose(t, mem, iteration.ID)
	mustDep(t, mem, control.ID, iteration.ID, "blocks")
	dependent := mustCreate(t, mem, beads.Bead{
		Title:    "downstream step",
		Metadata: map[string]string{beadmeta.RootBeadIDMetadataKey: root.ID},
	})
	mustDep(t, mem, dependent.ID, control.ID, "blocks")
	return notYetLoop{mem: mem, store: &callCountingStore{Store: mem}, control: control, dependent: dependent}
}

// askNotYet dispatches the control once, reading it again first as the
// dispatcher does, and requires the plain pending refusal. The drift-pending
// subset would write gc.control_pending_* and raise control.stalled.
func askNotYet(t *testing.T, store *callCountingStore, id, cityPath string) {
	t.Helper()
	control := mustGet(t, store.Store, id)
	result, err := ProcessControl(beadstest.Graph(store), control, ProcessOptions{Work: beadstest.Work(store), CityPath: cityPath})
	if !errors.Is(err, ErrControlPending) {
		t.Fatalf("ProcessControl = %+v, %v, want ErrControlPending", result, err)
	}
	if errors.Is(err, ErrControlDriftPending) {
		t.Fatalf("ProcessControl error = %v, want it not to match ErrControlDriftPending", err)
	}
}

func assertNotYetSpentNothing(t *testing.T, store beads.Store, id string, wantBeads int) {
	t.Helper()
	got := mustGet(t, store, id)
	if got.Status != "open" {
		t.Fatalf("control status = %q (outcome %q), want open", got.Status, got.Metadata[beadmeta.OutcomeMetadataKey])
	}
	for _, key := range []string{
		beadmeta.OutcomeMetadataKey,
		beadmeta.AttemptLogMetadataKey,
		beadmeta.FailedAttemptMetadataKey,
		beadmeta.CheckInfraRetryMetadataKey,
	} {
		if value, ok := got.Metadata[key]; ok {
			t.Errorf("%s = %q, want unset", key, value)
		}
	}
	for key, value := range got.Metadata {
		if strings.HasPrefix(key, "gc.control_pending_") {
			t.Errorf("%s = %q, want no pending record", key, value)
		}
	}
	if beadCount := countAllBeads(t, store); beadCount != wantBeads {
		t.Errorf("beads = %d, want %d (no new iteration)", beadCount, wantBeads)
	}
}

// TestProcessRalphControlNotYetSpendsNothing asks a single-attempt control more
// often than the infrastructure budget would allow, then lets it pass.
func TestProcessRalphControlNotYetSpendsNothing(t *testing.T) {
	t.Parallel()
	cityPath := t.TempDir()
	checkPath := writeCheckScript(t, cityPath, "wait.sh", notYetUntilReadyScript)
	loop := newNotYetLoop(t, checkPath)
	beadsBefore := countAllBeads(t, loop.mem)

	const asks = maxCheckInfraRetries + 5
	for ask := 1; ask <= asks; ask++ {
		loop.store.ops = nil
		askNotYet(t, loop.store, loop.control.ID, cityPath)
		if loop.store.writes != 1 {
			t.Fatalf("ask %d: writes so far = %d, want 1 (the iteration's metadata, copied on the first ask); ops: %v", ask, loop.store.writes, loop.store.ops)
		}
		if ask <= 2 {
			t.Logf("store calls of ask %d: %s", ask, strings.Join(loop.store.ops, "; "))
		}
	}

	assertNotYetSpentNothing(t, loop.mem, loop.control.ID, beadsBefore)
	if mustReadyContains(t, loop.mem, loop.dependent.ID) {
		t.Error("dependent is ready while its check has no answer")
	}
	waiting := mustGet(t, loop.mem, loop.control.ID)
	if got := waiting.Metadata["review.verdict"]; got != "approved" {
		t.Errorf("review.verdict on the control = %q, want the iteration's value", got)
	}
	if _, ok := waiting.Metadata["review.note"]; !ok {
		t.Error("review.note missing on the control, want the iteration's empty value")
	}

	if err := os.WriteFile(filepath.Join(cityPath, filepath.Dir(checkPath), "ready"), nil, 0o644); err != nil {
		t.Fatalf("marking the check ready: %v", err)
	}
	result, err := ProcessControl(beadstest.Graph(loop.store), waiting, ProcessOptions{Work: beadstest.Work(loop.store), CityPath: cityPath})
	if err != nil {
		t.Fatalf("ProcessControl after the wait: %v", err)
	}
	if !result.Processed || result.Action != "pass" {
		t.Fatalf("result = %+v, want processed pass", result)
	}
	passed := mustGet(t, loop.mem, loop.control.ID)
	if passed.Status != "closed" || passed.Metadata[beadmeta.OutcomeMetadataKey] != beadmeta.OutcomePass {
		t.Fatalf("control = status %q outcome %q, want closed/pass", passed.Status, passed.Metadata[beadmeta.OutcomeMetadataKey])
	}
	if beadCount := countAllBeads(t, loop.mem); beadCount != beadsBefore {
		t.Errorf("beads after the pass = %d, want %d (passed on iteration 1)", beadCount, beadsBefore)
	}
	if !mustReadyContains(t, loop.mem, loop.dependent.ID) {
		t.Error("dependent not ready after the check passed")
	}
}

// TestProcessRalphControlNotYetCopiesChangedMetadata covers a control that
// still carries the values of an earlier iteration: no key is missing, so only
// the differing value can cause the copy.
func TestProcessRalphControlNotYetCopiesChangedMetadata(t *testing.T) {
	t.Parallel()
	cityPath := t.TempDir()
	loop := newNotYetLoop(t, writeCheckScript(t, cityPath, "wait.sh", notYetUntilReadyScript))
	if err := loop.mem.SetMetadataBatch(loop.control.ID, map[string]string{
		"review.verdict": "iterate",
		"review.note":    "",
	}); err != nil {
		t.Fatalf("setting the earlier iteration's metadata: %v", err)
	}

	askNotYet(t, loop.store, loop.control.ID, cityPath)

	if got := mustGet(t, loop.mem, loop.control.ID).Metadata["review.verdict"]; got != "approved" {
		t.Errorf("review.verdict on the control = %q, want the new iteration's value", got)
	}
	if loop.store.writes != 1 {
		t.Errorf("writes = %d, want 1; ops: %v", loop.store.writes, loop.store.ops)
	}
}

// TestProcessRalphControlNotYetWinsOverInfraMarker pins that the exit status is
// read before stderr is searched for infrastructure strings.
func TestProcessRalphControlNotYetWinsOverInfraMarker(t *testing.T) {
	t.Parallel()
	cityPath := t.TempDir()
	loop := newNotYetLoop(t, writeCheckScript(t, cityPath, "wait.sh", notYetInfraStderrScript))
	beadsBefore := countAllBeads(t, loop.mem)

	askNotYet(t, loop.store, loop.control.ID, cityPath)

	assertNotYetSpentNothing(t, loop.mem, loop.control.ID, beadsBefore)
}

// TestProcessRalphCheckNotYetSpendsNothing covers the older lane, beads of kind
// check, which copies no metadata and so writes nothing at all.
func TestProcessRalphCheckNotYetSpendsNothing(t *testing.T) {
	t.Parallel()
	cityPath := t.TempDir()
	mem, logical, run1, check1 := newSimpleRalphLoop(t, "implement", writeCheckScript(t, cityPath, "wait.sh", notYetInfraStderrScript), 1)
	mustClose(t, mem, run1.ID)
	beadsBefore := countAllBeads(t, mem)
	store := &callCountingStore{Store: mem}

	for range 2 {
		askNotYet(t, store, check1.ID, cityPath)
	}

	if store.writes != 0 {
		t.Errorf("writes = %d, want 0; ops: %v", store.writes, store.ops)
	}
	assertNotYetSpentNothing(t, mem, check1.ID, beadsBefore)
	if got := mustGet(t, mem, logical.ID); got.Status != "open" {
		t.Errorf("logical bead status = %q, want open", got.Status)
	}
}
