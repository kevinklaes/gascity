package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/dispatch"
)

// createCheckedRun adds a workflow whose single-attempt check step has a closed
// iteration, so its control bead is ready to run the script at checkPath. It
// returns the control bead's ID.
func createCheckedRun(t *testing.T, store beads.Store, name, checkPath string) string {
	t.Helper()
	create := func(title string, metadata map[string]string) string {
		bead, err := store.Create(beads.Bead{Title: title, Type: "task", Metadata: metadata})
		if err != nil {
			t.Fatalf("create %s: %v", title, err)
		}
		return bead.ID
	}
	rootID := create(name, map[string]string{beadmeta.KindMetadataKey: beadmeta.KindWorkflow})
	controlID := create(name+" control", map[string]string{
		beadmeta.KindMetadataKey:         beadmeta.KindRalph,
		beadmeta.RootBeadIDMetadataKey:   rootID,
		beadmeta.StepRefMetadataKey:      name + ".verify",
		beadmeta.StepIDMetadataKey:       "verify",
		beadmeta.MaxAttemptsMetadataKey:  "1",
		beadmeta.CheckModeMetadataKey:    beadmeta.CheckModeExec,
		beadmeta.CheckPathMetadataKey:    checkPath,
		beadmeta.CheckTimeoutMetadataKey: "30s",
	})
	iterationID := create(name+" iteration 1", map[string]string{
		beadmeta.RootBeadIDMetadataKey: rootID,
		beadmeta.StepRefMetadataKey:    name + ".verify.iteration.1",
		beadmeta.AttemptMetadataKey:    "1",
		beadmeta.OutcomeMetadataKey:    beadmeta.OutcomePass,
	})
	if err := store.Close(iterationID); err != nil {
		t.Fatalf("close iteration of %s: %v", name, err)
	}
	if err := store.DepAdd(controlID, iterationID, "blocks"); err != nil {
		t.Fatalf("block control of %s: %v", name, err)
	}
	return controlID
}

// useCheckWaitClock replaces the serve loop's clock with one the test moves.
func useCheckWaitClock(t *testing.T) *time.Time {
	t.Helper()
	now := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	prev := workflowTraceNow
	t.Cleanup(func() { workflowTraceNow = prev })
	workflowTraceNow = func() time.Time { return now }
	return &now
}

// TestDrainWorkflowServeCheckWaitServesOtherRuns drains two runs with real
// check scripts through the real dispatcher: the first run's check has no
// answer yet, the second run's check passes behind it.
func TestDrainWorkflowServeCheckWaitServesOtherRuns(t *testing.T) {
	clearGCEnv(t)
	cityPath := t.TempDir()
	tracePath := filepath.Join(t.TempDir(), "trace.log")
	t.Setenv("GC_WORKFLOW_TRACE", tracePath)
	for name, script := range map[string]string{
		"wait.sh": "#!/bin/sh\n[ -e \"$(dirname \"$0\")/ready\" ] && exit 0\necho 'still running' >&2\nexit 118\n",
		"pass.sh": "#!/bin/sh\nexit 0\n",
	} {
		if err := os.WriteFile(filepath.Join(cityPath, name), []byte(script), 0o755); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	store := beads.NewMemStore()
	waitingID := createCheckedRun(t, store, "run-a", "wait.sh")
	otherID := createCheckedRun(t, store, "run-b", "pass.sh")
	controlStatus := func(id string) (string, string) {
		t.Helper()
		bead, err := store.Get(id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		return bead.Status, bead.Metadata[beadmeta.OutcomeMetadataKey]
	}

	now := useCheckWaitClock(t)
	start := *now
	prevList, prevServe, prevAttempts := workflowServeList, controlDispatcherServe, workflowServeIdlePollAttempts
	t.Cleanup(func() {
		workflowServeList, controlDispatcherServe, workflowServeIdlePollAttempts = prevList, prevServe, prevAttempts
	})
	workflowServeIdlePollAttempts = 0
	workflowServeList = func(string, string, map[string]string) ([]hookBead, error) {
		var queue []hookBead
		for _, id := range []string{waitingID, otherID} {
			if status, _ := controlStatus(id); status == "open" {
				queue = append(queue, hookBead{ID: id, Metadata: hookBeadMetadata{beadmeta.KindMetadataKey: beadmeta.KindRalph}})
			}
		}
		return queue, nil
	}
	// Each call stands for one store open in production.
	var served []string
	cfg := &config.City{Workspace: config.Workspace{Name: "test-city"}}
	controlDispatcherServe = func(cityPath, storePath, beadID string, stdout, stderr io.Writer) error {
		served = append(served, beadID)
		if len(served) > 10 {
			return errors.New("test: the drain keeps serving a waiting check")
		}
		return runControlDispatcherWithStoreAndConfig(cityPath, storePath, store, beadID, cfg, stdout, stderr)
	}

	waits := checkWaits{}
	drain := func(at time.Duration, want workflowServeDrainResult, wantServed ...string) {
		t.Helper()
		*now = start.Add(at)
		served = nil
		got, err := drainWorkflowServeWorkWithWaits(
			config.Agent{Name: "dispatcher"}, cityPath, cityPath, "bd ready", nil, nil, waits, io.Discard)
		if err != nil {
			t.Fatalf("drain at %s: %v", at, err)
		}
		if !slices.Equal(served, wantServed) {
			t.Fatalf("drain at %s served %v, want %v", at, served, wantServed)
		}
		if got != want {
			t.Fatalf("drain at %s = %+v, want %+v", at, got, want)
		}
	}

	drain(0, workflowServeDrainResult{processedAny: true}, waitingID, otherID)
	if status, outcome := controlStatus(otherID); status != "closed" || outcome != beadmeta.OutcomePass {
		t.Fatalf("other run's control = %s/%s, want closed/pass", status, outcome)
	}
	if status, outcome := controlStatus(waitingID); status != "open" || outcome != "" {
		t.Fatalf("waiting control = %s/%s, want open without an outcome", status, outcome)
	}
	drain(29*time.Second, workflowServeDrainResult{})
	drain(30*time.Second, workflowServeDrainResult{}, waitingID)

	trace, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace: %v", err)
	}
	var answers []string
	for _, line := range strings.Split(string(trace), "\n") {
		if _, answer, found := strings.Cut(line, " serve check-not-yet "); found {
			answers = append(answers, answer)
		}
	}
	wantAnswers := []string{
		"bead=" + waitingID + ` iteration=1 waiting=0s asks=1 next_ask=30s stderr="still running\n"`,
		"bead=" + waitingID + ` iteration=1 waiting=30s asks=2 next_ask=30s stderr="still running\n"`,
	}
	if !slices.Equal(answers, wantAnswers) {
		t.Fatalf("trace answers = %q, want %q", answers, wantAnswers)
	}

	if err := os.WriteFile(filepath.Join(cityPath, "ready"), nil, 0o644); err != nil {
		t.Fatalf("mark the check ready: %v", err)
	}
	drain(60*time.Second, workflowServeDrainResult{processedAny: true}, waitingID)
	if status, outcome := controlStatus(waitingID); status != "closed" || outcome != beadmeta.OutcomePass {
		t.Fatalf("waiting control after its answer = %s/%s, want closed/pass", status, outcome)
	}
	if len(waits) != 0 {
		t.Fatalf("waits after the answer = %v, want none", waits)
	}
}

// TestRunWorkflowServeFollowCheckWaitIgnoresEventsAndBacksOff runs the
// long-lived loop with a single waiting check in the queue. The fake wait moves
// the clock, so the loop's own sleeps decide when the check is asked again.
func TestRunWorkflowServeFollowCheckWaitIgnoresEventsAndBacksOff(t *testing.T) {
	clearGCEnv(t)
	now := useCheckWaitClock(t)
	start := *now
	stubServeFollowWaits(t, nil) // supplies the event provider; the wait is replaced below

	prevList, prevServe := workflowServeList, controlDispatcherServe
	t.Cleanup(func() { workflowServeList, controlDispatcherServe = prevList, prevServe })
	lists := 0
	workflowServeList = func(string, string, map[string]string) ([]hookBead, error) {
		lists++
		if lists == 4 {
			// A drain that fails on a briefly unavailable store keeps the waits.
			return nil, errors.New("dial tcp 127.0.0.1:3306: connect: connection refused")
		}
		return []hookBead{{ID: "gc-wait", Metadata: hookBeadMetadata{beadmeta.KindMetadataKey: beadmeta.KindRalph}}}, nil
	}
	var asked []time.Duration
	controlDispatcherServe = func(_, _, beadID string, _, _ io.Writer) error {
		asked = append(asked, now.Sub(start))
		return &dispatch.CheckNotYetError{BeadID: beadID, Iteration: 1}
	}
	errStop := errors.New("test: stop the serve loop")
	var sleeps []time.Duration
	workflowServeWaitForWake = func(_ <-chan workflowWatchResult, sleep time.Duration, _ int) (bool, error) {
		sleeps = append(sleeps, sleep)
		switch {
		case len(sleeps) == 1:
			*now = now.Add(2 * time.Second)
			return true, nil // an event, 2 s after the answer
		case len(sleeps) == 10:
			return false, errStop
		default:
			*now = now.Add(sleep)
			return false, nil
		}
	}

	cityPath := t.TempDir()
	err := runWorkflowServeFollow(config.Agent{Name: "dispatcher"}, cityPath, cityPath, "bd ready", nil, io.Discard)
	if !errors.Is(err, errStop) {
		t.Fatalf("runWorkflowServeFollow = %v, want the test's stop", err)
	}
	if want := []time.Duration{0, 34 * time.Second}; !slices.Equal(asked, want) {
		t.Errorf("check asked at %v, want %v", asked, want)
	}
	wantSleeps := []time.Duration{
		time.Second, // after the first answer
		time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second,
		5 * time.Second, 5 * time.Second, 5 * time.Second, // since the event, up to the second ask
		5 * time.Second, // after the second answer
	}
	if !slices.Equal(sleeps, wantSleeps) {
		t.Errorf("sleeps = %v, want %v", sleeps, wantSleeps)
	}
}

func TestCheckWaitsRecordRestartsForAnotherIteration(t *testing.T) {
	t.Parallel()

	start := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	later := start.Add(time.Minute)
	waits := checkWaits{}
	waits.record(&dispatch.CheckNotYetError{BeadID: "gc-wait", Iteration: 1}, start)
	if got, want := waits.record(&dispatch.CheckNotYetError{BeadID: "gc-wait", Iteration: 1}, later),
		(checkWait{iteration: 1, since: start, lastAsk: later, asks: 2}); got != want {
		t.Fatalf("same iteration = %+v, want %+v", got, want)
	}
	if got, want := waits.record(&dispatch.CheckNotYetError{BeadID: "gc-wait", Iteration: 2}, later),
		(checkWait{iteration: 2, since: later, lastAsk: later, asks: 1}); got != want {
		t.Fatalf("next iteration = %+v, want %+v", got, want)
	}
}
