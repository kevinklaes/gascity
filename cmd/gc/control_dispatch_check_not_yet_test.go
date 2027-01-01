package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/dispatch"
)

// notYetCheckScript answers "not yet" (exit 118) until a file named "ready"
// stands next to it, then passes.
const notYetCheckScript = "#!/bin/sh\n[ -e \"$(dirname \"$0\")/ready\" ] && exit 0\necho 'still running' >&2\nexit 118\n"

func writeNotYetTestScript(t *testing.T, cityDir, name, contents string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(cityDir, name), []byte(contents), 0o755); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// createCheckedRun adds a workflow whose single-attempt check step has a closed
// iteration, so its control bead is ready to run the script at checkPath. It
// returns the control bead and a step that is blocked on it.
func createCheckedRun(t *testing.T, store beads.Store, name, checkPath string) (control, dependent beads.Bead) {
	t.Helper()
	create := func(title string, metadata map[string]string) beads.Bead {
		t.Helper()
		bead, err := store.Create(beads.Bead{Title: title, Type: "task", Metadata: metadata})
		if err != nil {
			t.Fatalf("create %s: %v", title, err)
		}
		return bead
	}
	block := func(blocked, blocker beads.Bead) {
		t.Helper()
		if err := store.DepAdd(blocked.ID, blocker.ID, "blocks"); err != nil {
			t.Fatalf("block %s on %s: %v", blocked.Title, blocker.Title, err)
		}
	}
	root := create(name, map[string]string{
		beadmeta.KindMetadataKey:            beadmeta.KindWorkflow,
		beadmeta.FormulaContractMetadataKey: beadmeta.FormulaContractGraphV2,
	})
	control = create(name+" control", map[string]string{
		beadmeta.KindMetadataKey:         beadmeta.KindRalph,
		beadmeta.RootBeadIDMetadataKey:   root.ID,
		beadmeta.StepRefMetadataKey:      name + ".verify",
		beadmeta.StepIDMetadataKey:       "verify",
		beadmeta.MaxAttemptsMetadataKey:  "1",
		beadmeta.CheckModeMetadataKey:    beadmeta.CheckModeExec,
		beadmeta.CheckPathMetadataKey:    checkPath,
		beadmeta.CheckTimeoutMetadataKey: "30s",
	})
	iteration := create(name+" iteration 1", map[string]string{
		beadmeta.RootBeadIDMetadataKey: root.ID,
		beadmeta.StepRefMetadataKey:    name + ".verify.iteration.1",
		beadmeta.AttemptMetadataKey:    "1",
		beadmeta.OutcomeMetadataKey:    beadmeta.OutcomePass,
	})
	if err := store.Close(iteration.ID); err != nil {
		t.Fatalf("close iteration of %s: %v", name, err)
	}
	block(control, iteration)
	dependent = create(name+" next step", map[string]string{beadmeta.RootBeadIDMetadataKey: root.ID})
	block(dependent, control)
	return control, dependent
}

func getServeTestBead(t *testing.T, store beads.Store, id string) beads.Bead {
	t.Helper()
	bead, err := store.Get(id)
	if err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	return bead
}

// openServeQueueRows answers a ready query with the beads of ids that are still
// open, in the order given.
func openServeQueueRows(t *testing.T, store beads.Store, ids ...string) []hookBead {
	t.Helper()
	var rows []hookBead
	for _, id := range ids {
		if bead := getServeTestBead(t, store, id); bead.Status == "open" {
			rows = append(rows, hookBead{ID: id, Metadata: hookBeadMetadata(bead.Metadata)})
		}
	}
	return rows
}

// TestControlDispatchNotYetCheckLeavesNoRecord drives a check that exits 118
// through the real dispatcher disposition. With no retry budget an exit 78
// escalates on its first refusal; a check without an answer must not: no
// pending record, no quarantine and no event, however often it is asked.
func TestControlDispatchNotYetCheckLeavesNoRecord(t *testing.T) {
	cityDir, store := setUpServeSkipCity(t)
	t.Setenv("GC_CONTROL_SEMANTIC_RETRY_BUDGET", "0s")
	writeNotYetTestScript(t, cityDir, "wait.sh", notYetCheckScript)
	control, dependent := createCheckedRun(t, store, "run-a", "wait.sh")
	cfg := &config.City{Workspace: config.Workspace{Name: "test-city"}}

	for ask := 1; ask <= 2; ask++ {
		var stderr bytes.Buffer
		err := runControlDispatcherWithStoreAndConfig(cityDir, cityDir, store, control.ID, cfg, io.Discard, &stderr)
		if !errors.Is(err, dispatch.ErrControlPending) {
			t.Fatalf("ask %d: error = %v, want ErrControlPending", ask, err)
		}
		if stderr.Len() != 0 {
			t.Errorf("ask %d: stderr = %q, want nothing reported", ask, stderr.String())
		}
	}

	held := getServeTestBead(t, store, control.ID)
	if held.Status != "open" {
		t.Fatalf("control status = %q (outcome %q), want open", held.Status, held.Metadata[beadmeta.OutcomeMetadataKey])
	}
	if len(held.Labels) != 0 {
		t.Errorf("control labels = %v, want none", held.Labels)
	}
	for _, key := range []string{
		beadmeta.OutcomeMetadataKey,
		beadmeta.AttemptLogMetadataKey,
		beadmeta.FailedAttemptMetadataKey,
		beadmeta.CheckInfraRetryMetadataKey,
		beadmeta.ControlQuarantinedMetadataKey,
		beadmeta.ControlQuarantineReasonMetadataKey,
		beadmeta.ControlPendingReasonMetadataKey,
		beadmeta.ControlPendingCountMetadataKey,
		beadmeta.ControlPendingFirstSeenMetadataKey,
		beadmeta.ControlPendingStalledMetadataKey,
	} {
		if value, ok := held.Metadata[key]; ok {
			t.Errorf("%s = %q, want unset", key, value)
		}
	}
	ready, err := store.Ready()
	if err != nil {
		t.Fatalf("Ready: %v", err)
	}
	for _, bead := range ready {
		if bead.ID == dependent.ID {
			t.Error("dependent is ready while its check has no answer")
		}
	}
	log, err := os.ReadFile(filepath.Join(cityDir, ".gc", "events.jsonl"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read event log: %v", err)
	}
	if len(log) != 0 {
		t.Errorf("event log = %q, want no event of any type", log)
	}
}

// TestDrainWorkflowServeWorkServesOtherRunBehindNotYetCheck drains two runs with
// real check scripts through the real dispatcher: run A's check has no answer
// yet, and run B's check passes behind it.
func TestDrainWorkflowServeWorkServesOtherRunBehindNotYetCheck(t *testing.T) {
	cityDir, store := setUpServeSkipCity(t)
	workflowServeIdlePollAttempts = 0
	writeNotYetTestScript(t, cityDir, "wait.sh", notYetCheckScript)
	writeNotYetTestScript(t, cityDir, "pass.sh", "#!/bin/sh\nexit 0\n")
	waiting, _ := createCheckedRun(t, store, "run-a", "wait.sh")
	other, _ := createCheckedRun(t, store, "run-b", "pass.sh")
	stubServeQueue(t, func() []hookBead { return openServeQueueRows(t, store, waiting.ID, other.ID) })
	dispatches := countServeDispatches(t)

	result := drainServeSkipCity(t, cityDir)

	if !result.processedAny {
		t.Error("processedAny = false, want true: run B's check passed")
	}
	if got := getServeTestBead(t, store, other.ID); got.Status != "closed" || got.Metadata[beadmeta.OutcomeMetadataKey] != beadmeta.OutcomePass {
		t.Errorf("run B's control = status %q outcome %q, want closed/pass", got.Status, got.Metadata[beadmeta.OutcomeMetadataKey])
	}
	got := getServeTestBead(t, store, waiting.ID)
	if got.Status != "open" || got.Metadata[beadmeta.OutcomeMetadataKey] != "" || got.Metadata[beadmeta.AttemptLogMetadataKey] != "" {
		t.Errorf("run A's waiting control = status %q outcome %q attempt log %q, want open with nothing spent",
			got.Status, got.Metadata[beadmeta.OutcomeMetadataKey], got.Metadata[beadmeta.AttemptLogMetadataKey])
	}
	for name, id := range map[string]string{"run A": waiting.ID, "run B": other.ID} {
		if dispatches[id] != 1 {
			t.Errorf("%s's control dispatched %d times in one drain, want 1", name, dispatches[id])
		}
	}
}
