package main

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
)

// TestDoHookClaimAfterTheRunsOwnDrain runs a whole claim over the state that a
// build leaves when its implementation is finished: the root names the
// implementation convoy, every member of it is closed, and a later step is
// open. The claim must go on with that step (gastownhall/gascity#9325). When the
// drain that took the convoy belongs to another run, the same state is input
// that somebody else finished, and the run is still ended.
func TestDoHookClaimAfterTheRunsOwnDrain(t *testing.T) {
	for _, tc := range []struct {
		name    string
		drained bool
	}{
		{name: "the run's own drain finished the input", drained: true},
		{name: "a drain of another run finished the input", drained: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cityDir, cfg := purgeProofCity(t, "")
			w := seedDrainedBuildWorkflow(t, beadmeta.DrainContextSeparate)
			if !tc.drained {
				if err := w.store.SetMetadata(w.drain.ID, beadmeta.RootBeadIDMetadataKey, "another-run"); err != nil {
					t.Fatalf("give the drain to another run: %v", err)
				}
			}
			ops, claimed := purgeClaimOps(t, cityDir, cfg, w.store, []beads.Bead{w.summarize})

			var stdout, stderr bytes.Buffer
			code := doHookClaim("query", cityDir, hookClaimOptions{
				Assignee:           "worker-1",
				IdentityCandidates: []string{"worker-1"},
				RouteTargets:       []string{"rig/worker"},
				DrainAck:           true,
				JSON:               true,
			}, ops, &stdout, &stderr)
			if code != 0 {
				t.Fatalf("doHookClaim = %d, want 0 (stderr=%q)", code, stderr.String())
			}

			wantClaimed, wantStdout := []string{w.summarize.ID}, `"bead_id":"`+w.summarize.ID+`"`
			wantClosed, wantOutcome, wantReason := false, "", ""
			if !tc.drained {
				wantClaimed, wantStdout = nil, `"reason":"no_work"`
				wantClosed, wantOutcome, wantReason = true, beadmeta.OutcomeSkipped, hookSkipDoneWorkflowCloseReason
			}
			if !slices.Equal(*claimed, wantClaimed) {
				t.Errorf("claimed %v, want %v (stderr=%q)", *claimed, wantClaimed, stderr.String())
			}
			if !strings.Contains(stdout.String(), wantStdout) {
				t.Errorf("stdout = %q, want it to contain %s", stdout.String(), wantStdout)
			}
			for _, id := range []string{w.root.ID, w.summarize.ID} {
				got, err := w.store.Get(id)
				if err != nil {
					t.Fatalf("get %s: %v", id, err)
				}
				if closed := got.Status == "closed"; closed != wantClosed {
					t.Errorf("%s (%s) status = %q, want closed = %t", id, got.Title, got.Status, wantClosed)
				}
				if outcome := got.Metadata[beadmeta.OutcomeMetadataKey]; outcome != wantOutcome {
					t.Errorf("%s (%s) gc.outcome = %q, want %q", id, got.Title, outcome, wantOutcome)
				}
				if reason := got.Metadata["close_reason"]; reason != wantReason {
					t.Errorf("%s (%s) close_reason = %q, want %q", id, got.Title, reason, wantReason)
				}
			}
		})
	}
}
