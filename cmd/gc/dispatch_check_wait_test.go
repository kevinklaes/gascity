package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/dispatch"
	"github.com/gastownhall/gascity/internal/events"
)

// useCheckWaitClock replaces the serve loop's clock with one the test moves.
func useCheckWaitClock(t *testing.T) *time.Time {
	t.Helper()
	now := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	prev := workflowTraceNow
	t.Cleanup(func() { workflowTraceNow = prev })
	workflowTraceNow = func() time.Time { return now }
	return &now
}

func drainWithCheckWaits(t *testing.T, cityDir string, waits checkWaits) workflowServeDrainResult {
	t.Helper()
	agent := freshnessControlAgent()
	result, err := drainWorkflowServeWorkWithWaits(agent, cityDir, cityDir, workflowServeControlReadyQuery(agent), nil, waits, io.Discard)
	if err != nil {
		t.Fatalf("drainWorkflowServeWorkWithWaits: %v", err)
	}
	return result
}

// TestDrainWorkflowServeWorkAsksWaitingCheckEveryInterval drains real check
// scripts through the real dispatcher with a clock the test moves. A waiting
// check is asked at 0 s and 30 s, not at 29 s, and passes at 60 s.
func TestDrainWorkflowServeWorkAsksWaitingCheckEveryInterval(t *testing.T) {
	cityDir, store := setUpServeSkipCity(t)
	workflowServeIdlePollAttempts = 0
	tracePath := filepath.Join(t.TempDir(), "trace.log")
	t.Setenv("GC_WORKFLOW_TRACE", tracePath)
	now := useCheckWaitClock(t)
	start := *now
	writeNotYetTestScript(t, cityDir, "wait.sh", notYetCheckScript)
	writeNotYetTestScript(t, cityDir, "pass.sh", "#!/bin/sh\nexit 0\n")
	waiting, _ := createCheckedRun(t, store, "run-a", "wait.sh")
	other, _ := createCheckedRun(t, store, "run-b", "pass.sh")
	stubServeQueue(t, func() []hookBead { return openServeQueueRows(t, store, waiting.ID, other.ID) })
	// Each dispatch is one store open in production.
	dispatches := countServeDispatches(t)

	waits := checkWaits{}
	drain := func(at time.Duration, want workflowServeDrainResult, wantWaiting, wantOther int) {
		t.Helper()
		*now = start.Add(at)
		clear(dispatches)
		if got := drainWithCheckWaits(t, cityDir, waits); got != want {
			t.Fatalf("drain at %s = %+v, want %+v", at, got, want)
		}
		if dispatches[waiting.ID] != wantWaiting || dispatches[other.ID] != wantOther {
			t.Fatalf("drain at %s dispatched the waiting check %d times and the other %d times, want %d and %d",
				at, dispatches[waiting.ID], dispatches[other.ID], wantWaiting, wantOther)
		}
	}

	drain(0, workflowServeDrainResult{processedAny: true}, 1, 1)
	drain(29*time.Second, workflowServeDrainResult{}, 0, 0)
	drain(30*time.Second, workflowServeDrainResult{}, 1, 0)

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
		"bead=" + waiting.ID + ` iteration=1 waiting=0s asks=1 next_ask=30s stderr="still running\n"`,
		"bead=" + waiting.ID + ` iteration=1 waiting=30s asks=2 next_ask=30s stderr="still running\n"`,
	}
	if !slices.Equal(answers, wantAnswers) {
		t.Fatalf("trace answers = %q, want %q", answers, wantAnswers)
	}

	writeNotYetTestScript(t, cityDir, "ready", "")
	drain(60*time.Second, workflowServeDrainResult{processedAny: true}, 1, 0)
	if got := getServeTestBead(t, store, waiting.ID); got.Status != "closed" || got.Metadata[beadmeta.OutcomeMetadataKey] != beadmeta.OutcomePass {
		t.Fatalf("control after its answer = status %q outcome %q, want closed/pass", got.Status, got.Metadata[beadmeta.OutcomeMetadataKey])
	}
	if len(waits) != 0 {
		t.Fatalf("waits after the answer = %v, want none", waits)
	}
}

// TestRunWorkflowServeFollowCheckWaitIgnoresEventsAndBacksOff runs the
// long-lived loop with a single waiting check in the queue. The fake wait moves
// the clock, so the loop's own sleeps decide when the check is asked again.
// Neither an event nor a failed queue read brings the next ask forward.
func TestRunWorkflowServeFollowCheckWaitIgnoresEventsAndBacksOff(t *testing.T) {
	cityDir, _ := setUpServeSkipCity(t)
	now := useCheckWaitClock(t)
	start := *now

	ep := newTestProvider(t, t.TempDir())
	prevProvider := workflowServeOpenEventsProvider
	prevWait := workflowServeWaitForWake
	t.Cleanup(func() {
		workflowServeOpenEventsProvider = prevProvider
		workflowServeWaitForWake = prevWait
	})
	workflowServeOpenEventsProvider = func(io.Writer) (events.Provider, error) { return ep, nil }

	lists := 0
	workflowServeList = func(string, string, map[string]string) ([]hookBead, error) {
		lists++
		if lists == 4 {
			return nil, errors.New("dial tcp 127.0.0.1:3306: connect: connection refused")
		}
		return []hookBead{{ID: "gc-wait", Metadata: hookBeadMetadata{beadmeta.KindMetadataKey: beadmeta.KindRalph}}}, nil
	}
	var asked []time.Duration
	controlDispatcherServe = func(_, _, beadID string, _, _ io.Writer, _ *executionEmitDeferral) error {
		asked = append(asked, now.Sub(start))
		// Wrapped, as the compiled check lane returns it.
		return fmt.Errorf("%s: running check: %w", beadID, &dispatch.CheckNotYetError{BeadID: beadID, Iteration: 1})
	}
	errStop := errors.New("test: stop the serve loop")
	var sleeps []time.Duration
	workflowServeWaitForWake = func(_ <-chan workflowWatchResult, sleep time.Duration, _ int) (bool, error) {
		sleeps = append(sleeps, sleep)
		switch len(sleeps) {
		case 1:
			*now = now.Add(2 * time.Second)
			return true, nil // an event, 2 s after the answer
		case 10:
			return false, errStop
		default:
			*now = now.Add(sleep)
			return false, nil
		}
	}

	agent := freshnessControlAgent()
	err := runWorkflowServeFollow(agent, cityDir, cityDir, workflowServeControlReadyQuery(agent), nil, io.Discard)
	if !errors.Is(err, errStop) {
		t.Fatalf("runWorkflowServeFollow = %v, want the test's stop", err)
	}
	if want := []time.Duration{0, 34 * time.Second}; !slices.Equal(asked, want) {
		t.Errorf("check asked at %v, want %v", asked, want)
	}
	wantSleeps := []time.Duration{
		time.Second, // after the first answer, cut short by the event
		time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second,
		5 * time.Second, 5 * time.Second, 5 * time.Second, 5 * time.Second,
		5 * time.Second, // after the second answer
	}
	if !slices.Equal(sleeps, wantSleeps) {
		t.Errorf("sleeps = %v, want %v", sleeps, wantSleeps)
	}
}

func TestCheckWaitsRecordStartsAgainForAnotherIteration(t *testing.T) {
	t.Parallel()
	start := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	later := start.Add(time.Minute)
	waits := checkWaits{}
	waits.record(&dispatch.CheckNotYetError{BeadID: "gc-wait", Iteration: 1}, start)

	got := waits.record(&dispatch.CheckNotYetError{BeadID: "gc-wait", Iteration: 1}, later)
	if want := (checkWait{iteration: 1, since: start, lastAsk: later, asks: 2}); got != want {
		t.Fatalf("same iteration = %+v, want %+v", got, want)
	}
	got = waits.record(&dispatch.CheckNotYetError{BeadID: "gc-wait", Iteration: 2}, later)
	if want := (checkWait{iteration: 2, since: later, lastAsk: later, asks: 1}); got != want {
		t.Fatalf("next iteration = %+v, want %+v", got, want)
	}
}

// TestDrainWorkflowServeWorkDoesNotPauseDriftPending pins that only a "not yet"
// answer is set aside. A check held open for a repair (exit 78, a script that
// can't be launched) runs on every sweep, so the fix is picked up at once.
func TestDrainWorkflowServeWorkDoesNotPauseDriftPending(t *testing.T) {
	cityDir, _ := setUpServeSkipCity(t)
	now := useCheckWaitClock(t)
	stubServeQueue(t, func() []hookBead {
		return []hookBead{{ID: "gc-drift", Metadata: hookBeadMetadata{beadmeta.KindMetadataKey: beadmeta.KindRalph}}}
	})
	serves := 0
	controlDispatcherServe = func(_, _, beadID string, _, _ io.Writer, _ *executionEmitDeferral) error {
		serves++
		return fmt.Errorf("%w: %s: check exited 78", dispatch.ErrControlDriftPending, beadID)
	}

	waits := checkWaits{}
	for sweep := 1; sweep <= 2; sweep++ {
		if got, want := drainWithCheckWaits(t, cityDir, waits), (workflowServeDrainResult{pendingAny: true}); got != want {
			t.Fatalf("sweep %d = %+v, want %+v", sweep, got, want)
		}
		if serves != sweep {
			t.Fatalf("after sweep %d the bead was served %d times, want %d", sweep, serves, sweep)
		}
		*now = now.Add(time.Second)
	}
	if len(waits) != 0 {
		t.Fatalf("waits = %v, want none", waits)
	}
}

// TestDrainWorkflowServeWorkProjectsRunWhileItsCheckWaits pins that a check that
// is set aside doesn't hold back the projection of its run's other finished
// controls: it won't be processed in this drain, so waiting for it would delay
// the facts until every other run in the rig is served.
func TestDrainWorkflowServeWorkProjectsRunWhileItsCheckWaits(t *testing.T) {
	cityDir, _ := setUpServeSkipCity(t)
	workflowServeIdlePollAttempts = 0
	useCheckWaitClock(t)
	row := func(id, rootID string) hookBead {
		return hookBead{ID: id, Metadata: hookBeadMetadata{
			beadmeta.KindMetadataKey:       beadmeta.KindRalph,
			beadmeta.RootBeadIDMetadataKey: rootID,
		}}
	}
	queues := [][]hookBead{
		{row("a-wait", "root-a"), row("a-done", "root-a")},
		{row("a-wait", "root-a"), row("b-done", "root-b")},
	}
	stubServeQueue(t, func() []hookBead {
		if len(queues) == 0 {
			return []hookBead{row("a-wait", "root-a")}
		}
		queue := queues[0]
		queues = queues[1:]
		return queue
	})
	var log []string
	controlDispatcherServe = func(_, _, beadID string, _, _ io.Writer, emits *executionEmitDeferral) error {
		log = append(log, "serve "+beadID)
		switch beadID {
		case "a-wait":
			return &dispatch.CheckNotYetError{BeadID: beadID, Iteration: 1}
		case "a-done":
			emits.add("root-a", false)
		case "b-done":
			emits.add("root-b", false)
		}
		return nil
	}
	prevEmit := executionEmitCurrent
	t.Cleanup(func() { executionEmitCurrent = prevEmit })
	executionEmitCurrent = func(_ events.Recorder, _ beads.GraphStore, _ beads.WorkStore, rootID, _ string) error {
		log = append(log, "project "+rootID)
		return nil
	}

	drainWithCheckWaits(t, cityDir, checkWaits{})

	want := []string{"serve a-wait", "serve a-done", "project root-a", "serve b-done", "project root-b"}
	if !slices.Equal(log, want) {
		t.Fatalf("order = %v, want %v", log, want)
	}
}
