//go:build !windows

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/runtime"
)

// stubStoreCity is a city whose stores are served by a stub bd. The stub logs
// every call and never answers for a store that hangs.
type stubStoreCity struct {
	t     *testing.T
	path  string
	calls string
	cr    *CityRuntime
	sp    *runtime.Fake
	ctx   context.Context
	// log is what the city's runtime writes to stderr.
	log *syncBuffer

	dirty    atomic.Bool
	provider string
	pools    map[string]bool
}

// stubStoreBD makes every bd call of the test go to a stub.
func stubStoreBD(t *testing.T) (calls string) {
	t.Helper()
	dir := t.TempDir()
	calls = filepath.Join(dir, "calls")
	stub := filepath.Join(dir, "bd")
	body := `#!/bin/sh
echo "$BEADS_DIR $*" >> "` + calls + `"
[ -e "$BEADS_DIR/hang" ] && exec sleep 120
case "$1" in
version|--version) echo "bd version 1.3.4" ;;
list|show) cat "$BEADS_DIR/list.json" 2>/dev/null || echo "[]" ;;
create) echo '{"id":"new-1","title":"new","status":"open","issue_type":"task","created_at":"'"$(date -u +%Y-%m-%dT%H:%M:%SZ)"'"}' ;;
*) echo "[]" ;;
esac
`
	if err := os.WriteFile(stub, []byte(body), 0o755); err != nil { //nolint:gosec // the stub must be executable
		t.Fatal(err)
	}
	t.Setenv("BD_BIN", stub)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return calls
}

func newStubStoreCity(t *testing.T, calls, name string, rigs ...string) *stubStoreCity {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	c := &stubStoreCity{t: t, path: filepath.Join(root, name), calls: calls, sp: runtime.NewFake(), log: newSyncBuffer()}
	const metadata = `{"database":"dolt","backend":"dolt","dolt_mode":"proxied-server","dolt_database":"hq"}`
	writeScopeBeadsMetadata(t, c.path, metadata)
	toml := fmt.Sprintf("[workspace]\nname = %q\n\n[beads]\nprovider = \"bd\"\n", name)
	for _, rig := range rigs {
		writeScopeBeadsMetadata(t, c.rigPath(rig), metadata)
		if err := os.MkdirAll(filepath.Join(c.rigPath(rig), "formulas"), 0o755); err != nil {
			t.Fatal(err)
		}
		toml += fmt.Sprintf("\n[[rigs]]\nname = %q\npath = %q\nprefix = %q\nformulas_dir = %q\n", rig, c.rigPath(rig), rig[:2], filepath.Join(c.rigPath(rig), "formulas"))
		toml += fmt.Sprintf("\n[[agent]]\nname = \"worker\"\ndir = %q\nstart_command = \"true\"\nmin_active_sessions = 0\nmax_active_sessions = 2\n", rig)
	}
	if err := os.WriteFile(filepath.Join(c.path, "city.toml"), []byte(toml), 0o600); err != nil {
		t.Fatal(err)
	}
	return c
}

// addLead gives the city a named session that is told about silent stores.
func (c *stubStoreCity) addLead() {
	c.t.Helper()
	file, err := os.OpenFile(filepath.Join(c.path, "city.toml"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		c.t.Fatal(err)
	}
	defer file.Close() //nolint:errcheck // the write is checked
	const lead = `
[daemon]
store_alert_to = "lead"

[[agent]]
name = "lead"
start_command = "true"

[[named_session]]
template = "lead"
mode = "on_demand"
`
	if _, err := file.WriteString(lead); err != nil {
		c.t.Fatal(err)
	}
}

func (c *stubStoreCity) rigPath(rig string) string {
	return filepath.Join(filepath.Dir(c.path), "rigs", rig)
}

// store returns the store folder of a rig, or of the city for an empty name.
func (c *stubStoreCity) store(rig string) string {
	if rig == "" {
		return filepath.Join(c.path, ".beads")
	}
	return filepath.Join(c.rigPath(rig), ".beads")
}

// setBeads makes a store list these beads, given as JSON.
func (c *stubStoreCity) setBeads(rig, list string) {
	c.t.Helper()
	if err := os.WriteFile(filepath.Join(c.store(rig), "list.json"), []byte(list), 0o600); err != nil {
		c.t.Fatal(err)
	}
}

// addOrder gives a rig an order that is due at once and then not for an hour. It
// returns the file to which every run adds a line.
func (c *stubStoreCity) addOrder(rig string) (runs string) {
	c.t.Helper()
	if err := os.MkdirAll(filepath.Join(c.rigPath(rig), "orders"), 0o755); err != nil {
		c.t.Fatal(err)
	}
	runs = filepath.Join(c.rigPath(rig), "runs")
	order := fmt.Sprintf("[order]\nexec = %q\ntrigger = \"cooldown\"\ninterval = \"1h\"\n", "echo ran >> '"+runs+"'")
	if err := os.WriteFile(filepath.Join(c.rigPath(rig), "orders", "ping.toml"), []byte(order), 0o600); err != nil {
		c.t.Fatal(err)
	}
	return runs
}

func (c *stubStoreCity) hang(rig string) {
	c.t.Helper()
	if err := os.WriteFile(filepath.Join(c.store(rig), "hang"), nil, 0o600); err != nil {
		c.t.Fatal(err)
	}
}

func (c *stubStoreCity) answer(rig string) {
	c.t.Helper()
	if err := os.Remove(filepath.Join(c.store(rig), "hang")); err != nil {
		c.t.Fatal(err)
	}
}

// start builds the city's runtime the way the supervisor does. Its caches
// refresh only on the tick, so the number of bd calls depends on nothing else.
func (c *stubStoreCity) start() {
	c.t.Helper()
	cfg, err := loadCityConfig(c.path, io.Discard)
	if err != nil {
		c.t.Fatal(err)
	}
	name := filepath.Base(c.path)
	c.ctx = context.Background()
	c.cr = newTestCityRuntime(c.t, CityRuntimeParams{
		CityPath: c.path, CityName: name, TomlPath: filepath.Join(c.path, "city.toml"),
		Cfg: cfg, SP: c.sp, Dops: newDrainOps(c.sp), Rec: events.Discard,
		BuildFn:                 supervisorBuildAgentsFn(c.path, name, io.Discard),
		BuildFnWithSessionBeads: supervisorBuildAgentsFnWithSessionBeads(c.path, name, io.Discard),
		LogPrefix:               "gc test", Stdout: io.Discard, Stderr: c.log,
	})
	c.cr.setControllerState(newControllerState(c.ctx, cfg, c.sp, events.NewFake(), name, c.path))
}

// reconcileSessions makes the ticks reconcile sessions too, as they do once the
// supervisor runs the city.
func (c *stubStoreCity) reconcileSessions() { c.cr.sessionDrains = newDrainTracker() }

func (c *stubStoreCity) tick() {
	c.cr.tick(c.ctx, &c.dirty, &c.provider, c.path, &c.pools, "patrol")
}

// bdCalls counts the bd calls to a store.
func (c *stubStoreCity) bdCalls(rig string) int {
	c.t.Helper()
	data, err := os.ReadFile(c.calls)
	if err != nil && !os.IsNotExist(err) {
		c.t.Fatal(err)
	}
	n := 0
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, c.store(rig)+" ") {
			n++
		}
	}
	return n
}
