//go:build !windows

package beads

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/processgroup/processgrouptest"
)

// writeStubBD installs a stub bd in its own folder and returns its path.
func writeStubBD(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bd")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("write stub bd: %v", err)
	}
	return path
}

func useBoundedExec(t *testing.T, b *boundedExec) *boundedExec {
	t.Helper()
	old := bdBoundedExec
	bdBoundedExec = b
	t.Cleanup(func() { bdBoundedExec = old })
	return b
}

func setBDTimeout(t *testing.T, limit *time.Duration, d time.Duration) {
	t.Helper()
	old := *limit
	*limit = d
	t.Cleanup(func() { *limit = old })
}

// requireRecordedPIDsGone waits until every process that wrote its pid to file
// has ended, and kills what is left so that a failing test leaks nothing.
func requireRecordedPIDsGone(t *testing.T, file string, want int) {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("read pids: %v", err)
	}
	pids := strings.Fields(string(data))
	if len(pids) != want {
		t.Fatalf("recorded pids = %v, want %d", pids, want)
	}
	for _, raw := range pids {
		pid, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("parse pid %q: %v", raw, err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for !errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			if time.Now().After(deadline) {
				_ = syscall.Kill(pid, syscall.SIGKILL)
				t.Errorf("process %d is still running", pid)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

const stubBDTree = `trap '' TERM
( trap '' TERM; while :; do sleep 0.1; done ) &
echo "$$ $!" >> "$STUB_PIDS"
while :; do sleep 0.1; done
`

func TestBoundedExecKillsTreeThatIgnoresSIGTERM(t *testing.T) {
	processgrouptest.RequireRealProcessSignals(t)
	setBDTimeout(t, &bdReadCommandTimeout, time.Second)
	dir := t.TempDir()
	pids := filepath.Join(dir, "pids")
	run := ExecCommandRunnerWithEnv(map[string]string{
		"BD_BIN": writeStubBD(t, stubBDTree), "STUB_PIDS": pids, "BEADS_DIR": filepath.Join(dir, ".beads"),
	})

	start := time.Now()
	_, err := run(dir, "bd", "list")
	var timeout *CommandTimeoutError
	if !errors.As(err, &timeout) || !strings.Contains(err.Error(), "timed out after 1s") {
		t.Fatalf("error = %v, want a 1s CommandTimeoutError", err)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("call took %s", took)
	}
	requireRecordedPIDsGone(t, pids, 2)
}

func TestBoundedExecPurgeKillsTree(t *testing.T) {
	processgrouptest.RequireRealProcessSignals(t)
	setBDTimeout(t, &bdPurgeCommandTimeout, time.Second)
	dir := t.TempDir()
	pids := filepath.Join(dir, "pids")
	t.Setenv("STUB_PIDS", pids)
	t.Setenv("PATH", filepath.Dir(writeStubBD(t, stubBDTree))+":"+os.Getenv("PATH"))

	_, err := (&BdStore{}).Purge(filepath.Join(dir, ".beads"), false)
	if err == nil || !strings.Contains(err.Error(), "timed out after") {
		t.Fatalf("Purge error = %v, want a timeout", err)
	}
	requireRecordedPIDsGone(t, pids, 2)
}

func TestBoundedExecReturnsWithoutReapingAndCapsChildren(t *testing.T) {
	processgrouptest.RequireRealProcessSignals(t)
	setBDTimeout(t, &bdReadCommandTimeout, 200*time.Millisecond)
	release := make(chan struct{})
	b := newBoundedExec()
	b.grace = 100 * time.Millisecond
	b.wait = func(cmd *exec.Cmd) error {
		<-release
		return cmd.Wait()
	}
	useBoundedExec(t, b)

	dir := t.TempDir()
	starts := filepath.Join(dir, "starts")
	stub := writeStubBD(t, "echo $$ >> \"$STUB_PIDS\"\nexec sleep 60\n")
	runnerFor := func(store string) CommandRunner {
		return ExecCommandRunnerWithEnv(map[string]string{
			"BD_BIN": stub, "STUB_PIDS": starts, "BEADS_DIR": filepath.Join(dir, store),
		})
	}
	for i := range boundedExecUnreapedLimit {
		start := time.Now()
		_, err := runnerFor("a")(dir, "bd", "list")
		var timeout *CommandTimeoutError
		if !errors.As(err, &timeout) {
			t.Fatalf("call %d error = %v, want CommandTimeoutError", i, err)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Fatalf("call %d took %s", i, took)
		}
	}

	before, err := os.ReadFile(starts)
	if err != nil {
		t.Fatalf("read starts: %v", err)
	}
	start := time.Now()
	_, err = runnerFor("a")(dir, "bd", "list")
	var capped *UnreapedChildrenError
	if !errors.As(err, &capped) || capped.Count != boundedExecUnreapedLimit {
		t.Fatalf("error at the cap = %v, want UnreapedChildrenError with %d", err, boundedExecUnreapedLimit)
	}
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Fatalf("refusal took %s, want it at once", took)
	}
	after, err := os.ReadFile(starts)
	if err != nil || string(after) != string(before) {
		t.Fatalf("a process was started at the cap: %q -> %q (%v)", before, after, err)
	}
	if err := b.admit(storeFolderOf(dir, []string{"BEADS_DIR=" + filepath.Join(dir, "b")})); err != nil {
		t.Fatalf("another store is refused too: %v", err)
	}

	close(release)
	store := storeFolderOf(dir, []string{"BEADS_DIR=" + filepath.Join(dir, "a")})
	deadline := time.Now().Add(5 * time.Second)
	for {
		b.mu.Lock()
		left := b.unreaped[store]
		b.mu.Unlock()
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d children still counted after they exited", left)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := b.admit(store); err != nil {
		t.Fatalf("store still refused after its children exited: %v", err)
	}
}

func TestBoundedExecCallerCancelKeepsItsError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	dir := t.TempDir()
	_, err := ExecCommandRunnerWithEnvContext(ctx, map[string]string{
		"BD_BIN": writeStubBD(t, "exec sleep 60\n"),
	})(dir, "bd", "list")
	var timeout *CommandTimeoutError
	if err == nil || errors.As(err, &timeout) {
		t.Fatalf("error = %v, want a failure that is no timeout", err)
	}
}

func TestBoundedExecStoreFolder(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	real := filepath.Join(root, "real")
	if err := os.MkdirAll(filepath.Join(real, ".beads"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(real, ".beads")
	for name, got := range map[string]string{
		"environment":        storeFolderOf("/elsewhere", []string{"BEADS_DIR=" + want}),
		"last value wins":    storeFolderOf("/elsewhere", []string{"BEADS_DIR=/old", "BEADS_DIR=" + want}),
		"through a link":     storeFolderOf("", []string{"BEADS_DIR=" + filepath.Join(link, ".beads")}),
		"working folder":     storeFolderOf(link, nil),
		"relative to folder": storeFolderOf(real, []string{"BEADS_DIR=.beads"}),
	} {
		if got != want {
			t.Errorf("%s: folder = %q, want %q", name, got, want)
		}
	}
	if got := storeFolderOf(filepath.Join(link, "new"), nil); got != filepath.Join(link, "new", ".beads") {
		t.Errorf("missing folder = %q, want it unchanged", got)
	}
}

func TestBoundedExecStoreFolderLookupIsBounded(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	c := &storeFolderCache{
		limit:  20 * time.Millisecond,
		lookup: func(string) (string, error) { <-release; return "/late", nil },
		known:  map[string]string{},
	}
	if got := c.resolve("/hung/.beads"); got != "/hung/.beads" {
		t.Fatalf("folder = %q, want the path as given", got)
	}
	start := time.Now()
	c.limit = time.Hour
	if got := c.resolve("/hung/.beads"); got != "/hung/.beads" || time.Since(start) > time.Second {
		t.Fatalf("second lookup = %q after %s, want the kept answer at once", got, time.Since(start))
	}
}
