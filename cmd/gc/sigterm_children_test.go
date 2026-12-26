//go:build !windows

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/processgroup/processgrouptest"
)

// hungBdCity makes a bd-backed city whose bd records its pid and then hangs on
// the given subcommand, deaf to SIGTERM. Other subcommands answer at once.
func hungBdCity(t *testing.T, hangsOn string) (cityDir, pidFile string, env []string) {
	t.Helper()
	processgrouptest.RequireRealProcessSignals(t)
	_, cityDir = bdSQLRefusalCityDir(t, "")
	pidFile = filepath.Join(t.TempDir(), "bd.pid")
	binDir := t.TempDir()
	stub := "#!/bin/sh\n[ \"$1\" = " + hangsOn + " ] || exit 0\n" +
		"trap '' TERM\necho $$ >> '" + pidFile + "'\nwhile :; do sleep 0.1; done\n"
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, pid := range recordedPIDs(t, pidFile) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	return cityDir, pidFile, []string{
		"PATH=" + binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"GC_BEADS=bd", "GC_CITY_PATH=" + cityDir, "GC_CITY=" + cityDir, "BD_BIN=",
	}
}

func recordedPIDs(t *testing.T, pidFile string) []int {
	t.Helper()
	data, err := os.ReadFile(pidFile)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var pids []int
	for _, raw := range strings.Fields(string(data)) {
		pid, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatal(err)
		}
		pids = append(pids, pid)
	}
	return pids
}

func requireNoBdLeft(t *testing.T, pidFile string) {
	t.Helper()
	pids := recordedPIDs(t, pidFile)
	if len(pids) == 0 {
		t.Fatal("bd was never started")
	}
	for _, pid := range pids {
		deadline := time.Now().Add(3 * time.Second)
		for !errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			if time.Now().After(deadline) {
				t.Errorf("bd %d outlived the gc that started it", pid)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// An order script that times out has its process group ended. The bd of a gc in
// that script is in another group, so only gc can end it.
func TestSigtermOrderScriptLeavesNoBd(t *testing.T) {
	// close reads the bead first, through the bd runner and its process group.
	cityDir, pidFile, env := hungBdCity(t, "show")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	type result struct {
		out []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := shellExecRunner(ctx, "gc bd close demo-a; true", cityDir, env)
		done <- result{out, err}
	}()
	for len(recordedPIDs(t, pidFile)) == 0 {
		select {
		case res := <-done:
			t.Fatalf("script ended before bd hung: %v\n%s", res.err, res.out)
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	res := <-done
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("script error = %v, want canceled\n%s", res.err, res.out)
	}
	requireNoBdLeft(t, pidFile)
}

// Both ways gc runs bd: as a passthrough in its own process group, and through
// the runner in a group of bd's own. gc still dies from the signal.
func TestSigtermEndsBdAndKeepsExitStatus(t *testing.T) {
	for name, tc := range map[string]struct{ hangsOn, command string }{
		"passthrough": {"list", "gc bd list"},
		"runner":      {"show", "gc bd close demo-a"},
	} {
		t.Run(name, func(t *testing.T) {
			cityDir, pidFile, env := hungBdCity(t, tc.hangsOn)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			script := tc.command + " & gc=$!\n" +
				"while [ ! -s '" + pidFile + "' ]; do sleep 0.05; done\n" +
				"kill -TERM $gc; wait $gc; echo \"status=$?\"\n"
			out, err := shellExecRunner(ctx, script, cityDir, env)
			if err != nil {
				t.Fatalf("script: %v\n%s", err, out)
			}
			if want := "status=" + strconv.Itoa(128+int(syscall.SIGTERM)); !strings.Contains(string(out), want) {
				t.Fatalf("output = %q, want %s", out, want)
			}
			requireNoBdLeft(t, pidFile)
		})
	}
}

func TestSigtermClaims(t *testing.T) {
	if got := currentSigtermAction(); got != sigtermDie {
		t.Fatalf("action without a claim = %d, want sigtermDie", got)
	}
	releaseEnd := claimSigterm(sigtermEndChildren)
	releaseLeave := claimSigterm(sigtermLeave)
	if got := currentSigtermAction(); got != sigtermLeave {
		t.Fatalf("action = %d, want sigtermLeave to win", got)
	}
	releaseLeave()
	releaseLeave()
	if got := currentSigtermAction(); got != sigtermEndChildren {
		t.Fatalf("action = %d, want sigtermEndChildren", got)
	}
	releaseEnd()
	if got := currentSigtermAction(); got != sigtermDie {
		t.Fatalf("action after release = %d, want sigtermDie", got)
	}
}

// TestSigtermHandlersAreClaimed fails when a file starts to handle signals
// without a decision about gc's bd children.
func TestSigtermHandlersAreClaimed(t *testing.T) {
	const beforeMain = "runs in init, before the handler exists"
	decided := map[string]string{
		"sigterm_children.go":        "the handler itself",
		"cmd_supervisor.go":          "claimSigterm(sigtermLeave)",
		"controller.go":              "claimSigterm(sigtermLeave)",
		"cmd_start.go":               "claimSigterm(sigtermLeave)",
		"dolt_scope_watchdog.go":     beforeMain,
		"dolt_start_managed.go":      beforeMain,
		"cmd_convoy_dispatch.go":     "claimSigterm(sigtermEndChildren)",
		"cmd_bd_show_watch.go":       "claimSigterm(sigtermEndChildren)",
		"cmd_runtime_check.go":       "claimSigterm(sigtermEndChildren)",
		"cmd_runtime_conformance.go": "claimSigterm(sigtermEndChildren)",
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	notify := regexp.MustCompile(`\bsignal\.Notify`)
	seen := map[string]bool{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !notify.Match(data) {
			continue
		}
		seen[file] = true
		decision, ok := decided[file]
		if !ok {
			t.Errorf("%s handles signals but isn't listed: decide what SIGTERM does to gc's bd children there", file)
			continue
		}
		if strings.HasPrefix(decision, "claimSigterm(") && !strings.Contains(string(data), decision) {
			t.Errorf("%s doesn't call %s", file, decision)
		}
	}
	for file := range decided {
		if !seen[file] {
			t.Errorf("%s is listed but handles no signals", file)
		}
	}
}
