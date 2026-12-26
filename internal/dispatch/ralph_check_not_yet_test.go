package dispatch

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
)

// notYetUntilReadyScript answers "not yet" until a file named "ready" stands
// next to it, then passes. Its stderr carries a typed infrastructure string,
// which must not turn the answer into an infrastructure outcome.
const notYetUntilReadyScript = `#!/bin/bash
if [ -e "$(dirname "$0")/ready" ]; then
  exit 0
fi
echo "access denied for user" >&2
exit 118
`

// writeCountingStore counts every write to any bead.
type writeCountingStore struct {
	beads.Store
	writes int
}

func (s *writeCountingStore) Create(b beads.Bead) (beads.Bead, error) {
	s.writes++
	return s.Store.Create(b)
}

func (s *writeCountingStore) Update(id string, opts beads.UpdateOpts) error {
	s.writes++
	return s.Store.Update(id, opts)
}

func (s *writeCountingStore) Close(id string) error {
	s.writes++
	return s.Store.Close(id)
}

func (s *writeCountingStore) CloseAll(ids []string, metadata map[string]string) (int, error) {
	s.writes++
	return s.Store.CloseAll(ids, metadata)
}

func (s *writeCountingStore) SetMetadata(id, key, value string) error {
	s.writes++
	return s.Store.SetMetadata(id, key, value)
}

func (s *writeCountingStore) SetMetadataBatch(id string, kvs map[string]string) error {
	s.writes++
	return s.Store.SetMetadataBatch(id, kvs)
}

func (s *writeCountingStore) DepAdd(issueID, dependsOnID, depType string) error {
	s.writes++
	return s.Store.DepAdd(issueID, dependsOnID, depType)
}

// newRalphControlWithClosedIteration builds a control bead of kind ralph, the
// kind the compiler gives every formula check, whose only iteration has closed.
// The control has a single attempt, so any answer but pass that costs an
// attempt closes it as failed.
func newRalphControlWithClosedIteration(t *testing.T, checkPath, checkTimeout string) (*writeCountingStore, beads.Bead, beads.Bead) {
	t.Helper()
	mem := beads.NewMemStore()
	root := mustCreate(t, mem, beads.Bead{
		Title:    "workflow",
		Metadata: map[string]string{beadmeta.KindMetadataKey: beadmeta.KindWorkflow},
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
			beadmeta.CheckTimeoutMetadataKey: checkTimeout,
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
	return &writeCountingStore{Store: mem}, control, root
}

func assertControlUntouchedByNotYet(t *testing.T, got beads.Bead) {
	t.Helper()
	if got.Status != "open" {
		t.Fatalf("control status = %q, want open", got.Status)
	}
	for _, key := range []string{
		beadmeta.OutcomeMetadataKey,
		beadmeta.AttemptLogMetadataKey,
		beadmeta.CheckInfraRetryMetadataKey,
		beadmeta.FailedAttemptMetadataKey,
	} {
		if value := got.Metadata[key]; value != "" {
			t.Errorf("%s = %q, want unset", key, value)
		}
	}
}

func assertCheckNotYetError(t *testing.T, err error, beadID string) {
	t.Helper()
	var notYet *CheckNotYetError
	if !errors.As(err, &notYet) {
		t.Fatalf("error = %v, want a CheckNotYetError", err)
	}
	want := CheckNotYetError{BeadID: beadID, Iteration: 1, Stderr: "access denied for user\n"}
	if *notYet != want {
		t.Fatalf("answer = %+v, want %+v", *notYet, want)
	}
}

// TestProcessRalphControlNotYetCostsNothing drives a single-attempt control
// through more "not yet" answers than the infrastructure budget holds.
func TestProcessRalphControlNotYetCostsNothing(t *testing.T) {
	t.Parallel()

	cityPath := t.TempDir()
	checkPath := writeCheckScript(t, cityPath, "wait.sh", notYetUntilReadyScript)
	store, control, root := newRalphControlWithClosedIteration(t, checkPath, "30s")
	membersBefore, err := beads.DirectMembers(store, root.ID)
	if err != nil {
		t.Fatalf("listing workflow members: %v", err)
	}

	const asks = 25
	for ask := 1; ask <= asks; ask++ {
		result, err := ProcessControl(store, mustGet(t, store, control.ID), ProcessOptions{CityPath: cityPath})
		if !errors.Is(err, ErrControlPending) {
			t.Fatalf("ask %d: ProcessControl = %+v, %v, want ErrControlPending", ask, result, err)
		}
		assertCheckNotYetError(t, err, control.ID)
		if store.writes != 1 {
			t.Fatalf("ask %d: writes so far = %d, want 1 (the iteration's metadata, copied on the first ask)", ask, store.writes)
		}
	}

	waiting := mustGet(t, store, control.ID)
	assertControlUntouchedByNotYet(t, waiting)
	if got := waiting.Metadata["review.verdict"]; got != "approved" {
		t.Errorf("review.verdict on the control = %q, want the iteration's value", got)
	}
	if _, ok := waiting.Metadata["review.note"]; !ok {
		t.Error("review.note missing on the control, want the iteration's empty value")
	}
	membersAfter, err := beads.DirectMembers(store, root.ID)
	if err != nil {
		t.Fatalf("listing workflow members: %v", err)
	}
	if len(membersAfter) != len(membersBefore) {
		t.Errorf("workflow members = %d, want %d (no second iteration)", len(membersAfter), len(membersBefore))
	}

	if err := os.WriteFile(filepath.Join(cityPath, filepath.Dir(checkPath), "ready"), nil, 0o644); err != nil {
		t.Fatalf("marking the check ready: %v", err)
	}
	result, err := ProcessControl(store, waiting, ProcessOptions{CityPath: cityPath})
	if err != nil {
		t.Fatalf("ProcessControl after the wait: %v", err)
	}
	if !result.Processed || result.Action != "pass" {
		t.Fatalf("result = %+v, want processed pass", result)
	}
	passed := mustGet(t, store, control.ID)
	if passed.Status != "closed" || passed.Metadata[beadmeta.OutcomeMetadataKey] != beadmeta.OutcomePass {
		t.Fatalf("control = status %q outcome %q, want closed/pass", passed.Status, passed.Metadata[beadmeta.OutcomeMetadataKey])
	}
}

// TestProcessRalphCheckNotYetCostsNothing covers the other check path, control
// beads of kind check.
func TestProcessRalphCheckNotYetCostsNothing(t *testing.T) {
	t.Parallel()

	cityPath := t.TempDir()
	checkPath := writeCheckScript(t, cityPath, "wait.sh", notYetUntilReadyScript)
	mem, _, run1, check1 := newSimpleRalphLoop(t, "implement", checkPath, 1)
	mustClose(t, mem, run1.ID)
	store := &writeCountingStore{Store: mem}

	_, err := ProcessControl(store, mustGet(t, store, check1.ID), ProcessOptions{CityPath: cityPath})
	if !errors.Is(err, ErrControlPending) {
		t.Fatalf("ProcessControl = %v, want ErrControlPending", err)
	}
	assertCheckNotYetError(t, err, check1.ID)
	if store.writes != 0 {
		t.Errorf("writes = %d, want 0", store.writes)
	}
	assertControlUntouchedByNotYet(t, mustGet(t, store, check1.ID))
}

// TestProcessRalphControlOtherAnswersBesideNotYet pins what every other answer
// does to a control bead of kind ralph. Exit 75 and a timeout spend an attempt
// here, unlike on the check path.
func TestProcessRalphControlOtherAnswersBesideNotYet(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		script  string
		timeout string
		want    string
	}{
		{name: "exit 0", script: "#!/bin/bash\nexit 0\n", timeout: "30s", want: beadmeta.OutcomePass},
		{name: "exit 1", script: "#!/bin/bash\nexit 1\n", timeout: "30s", want: beadmeta.OutcomeFail},
		{name: "exit 42", script: "#!/bin/bash\nexit 42\n", timeout: "30s", want: beadmeta.OutcomeFail},
		{name: "exit 75", script: "#!/bin/bash\nexit 75\n", timeout: "30s", want: beadmeta.OutcomeFail},
		{name: "timeout", script: "#!/bin/bash\nsleep 30\n", timeout: "100ms", want: beadmeta.OutcomeFail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cityPath := t.TempDir()
			checkPath := writeCheckScript(t, cityPath, "answer.sh", tc.script)
			store, control, _ := newRalphControlWithClosedIteration(t, checkPath, tc.timeout)

			result, err := ProcessControl(store, control, ProcessOptions{CityPath: cityPath})
			if err != nil {
				t.Fatalf("ProcessControl: %v", err)
			}
			if !result.Processed || result.Action != tc.want {
				t.Fatalf("result = %+v, want processed %s", result, tc.want)
			}
			got := mustGet(t, store, control.ID)
			if got.Status != "closed" || got.Metadata[beadmeta.OutcomeMetadataKey] != tc.want {
				t.Errorf("control = status %q outcome %q, want closed/%s", got.Status, got.Metadata[beadmeta.OutcomeMetadataKey], tc.want)
			}
			if got.Metadata[beadmeta.AttemptLogMetadataKey] == "" {
				t.Error("gc.attempt_log is empty, want the spent attempt")
			}
			wantFailedAttempt := ""
			if tc.want == beadmeta.OutcomeFail {
				wantFailedAttempt = "1"
			}
			if failed := got.Metadata[beadmeta.FailedAttemptMetadataKey]; failed != wantFailedAttempt {
				t.Errorf("gc.failed_attempt = %q, want %q", failed, wantFailedAttempt)
			}
		})
	}
}
