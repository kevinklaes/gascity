//go:build !windows

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/api"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/runtime"
)

// stubCallLimit is the time limit of a bd call in these tests.
const stubCallLimit = time.Second

// enableStoreWatch switches a fresh watch on, as only the supervisor does.
func enableStoreWatch(t *testing.T) *beads.StoreWatch {
	t.Helper()
	restore := beads.SetStoreTimesForTesting(stubCallLimit, 100*time.Millisecond)
	watch := beads.DefaultStoreWatch()
	disable := watch.Enable()
	t.Cleanup(func() {
		disable()
		restore()
	})
	return watch
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	if !pollUntil(20*time.Second, ok) {
		t.Fatalf("timed out waiting for: %s", what)
	}
}

// pollUntil reports whether ok became true in time.
func pollUntil(limit time.Duration, ok func() bool) bool {
	for deadline := time.Now().Add(limit); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

func silentStores(watch *beads.StoreWatch) string {
	var out []string
	for _, outage := range watch.Outages() {
		if !outage.Refused {
			continue
		}
		out = append(out, storeOutageName(outage))
	}
	return strings.Join(out, ",")
}

func TestStoreOutageHealthyCityMakesNoExtraCalls(t *testing.T) {
	watch := enableStoreWatch(t)
	c := newStubStoreCity(t, stubStoreBD(t), "alpha", "one", "two")
	c.start()
	for range 5 {
		c.tick()
	}
	// Counted with the same city before gc kept track of silent stores.
	for rig, want := range map[string]int{"": baseCityCalls, "one": baseRigCalls, "two": baseRigCalls} {
		if got := c.bdCalls(rig); got != want {
			t.Errorf("bd calls for store %q = %d, want %d", rig, got, want)
		}
	}
	if got := watch.Outages(); len(got) != 0 {
		t.Errorf("outages of a healthy city = %+v", got)
	}
}

// The numbers of bd calls that five ticks of the stub city make.
const (
	baseCityCalls = 29
	baseRigCalls  = 21
)

func TestStoreOutageOfOneRigLeavesTheOthersAlone(t *testing.T) {
	watch := enableStoreWatch(t)
	c := newStubStoreCity(t, stubStoreBD(t), "alpha", "one", "two")
	c.start()
	c.reconcileSessions()
	c.tick()
	c.hang("one")
	runs := c.addOrder("two")
	c.cr.orderRescanLast = time.Time{} // The next tick finds the order.
	due := time.Now()
	c.tick()
	waitFor(t, "the order of the other rig", func() bool { return fileLines(t, runs) > 0 })
	// The limit of one call and of one trial call, and as much again for a busy machine.
	if took := time.Since(due); took > 4*stubCallLimit {
		t.Errorf("the other rig's order came %s late", took)
	}
	waitFor(t, "the rig's store to be refused", func() bool {
		c.tick()
		return silentStores(watch) == "one"
	})
	for range 3 {
		before, began := c.bdCalls("two"), time.Now()
		c.tick()
		if took := time.Since(began); took >= stubCallLimit {
			t.Errorf("tick took %s: it still waits for the silent store", took)
		}
		if c.bdCalls("two") == before {
			t.Error("the tick made no call to the other rig's store")
		}
	}
	if got := fileLines(t, runs); got != 1 {
		t.Errorf("the other rig's order ran %d times, want once", got)
	}
	c.answer("one")
	waitFor(t, "the rig's store to be used again", func() bool { return len(watch.Outages()) == 0 })
	before := c.bdCalls("one")
	c.tick()
	if c.bdCalls("one") == before {
		t.Error("no call to the store after it answered")
	}
}

// fileLines counts the lines of a file that may not exist yet.
func fileLines(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return strings.Count(string(data), "\n")
}

// TestStoreOutageKeepsClaimedWork has a pool session that works on a bead of a
// rig. Without the rig's store nothing shows that the session has work; without
// the city's store nothing shows that the bead's session exists.
func TestStoreOutageKeepsClaimedWork(t *testing.T) {
	const (
		worker  = "worker-1"
		session = `[{"id":"al-1","title":"worker","status":"open","issue_type":"session","labels":["gc:session","template:one/worker"],` +
			`"created_at":"2026-01-01T00:00:00Z","metadata":{"session_name":"worker-1","template":"one/worker","agent_name":"one/worker-1",` +
			`"pool_slot":"1","pool_managed":"true","session_origin":"ephemeral","state":"active"}}]`
		work = `[{"id":"on-1","title":"work","status":"in_progress","issue_type":"task","assignee":"worker-1",` +
			`"created_at":"2026-01-01T00:00:00Z","metadata":{"gc.routed_to":"one/worker"}}]`
	)
	for name, tc := range map[string]struct {
		silent string
		// cold makes the store fall silent before gc has read any bead of it.
		// Later on, what gc remembers of the store protects the session too.
		cold bool
	}{
		"rig":      {"one", false},
		"cold rig": {"one", true},
		"city":     {"", false},
	} {
		t.Run(name, func(t *testing.T) {
			watch := enableStoreWatch(t)
			c := newStubStoreCity(t, stubStoreBD(t), "alpha", "one")
			c.setBeads("", session)
			c.setBeads("one", work)
			if err := c.sp.Start(context.Background(), worker, runtime.Config{}); err != nil {
				t.Fatal(err)
			}
			if tc.cold {
				c.hang(tc.silent)
			}
			c.start()
			c.reconcileSessions()
			check := func(when string) {
				t.Helper()
				if got := c.log.String(); strings.Contains(got, "released orphaned pool work") {
					t.Fatalf("%s: claimed work was released:\n%s", when, got)
				}
				if !c.sp.IsRunning(worker) || c.sp.CountCalls("Stop", worker) != 0 || c.sp.CountCalls("Interrupt", worker) != 0 {
					t.Fatalf("%s: the session was stopped:\n%s", when, c.log.String())
				}
				if drain := c.cr.sessionDrains.get("al-1"); drain != nil {
					t.Fatalf("%s: the session is drained: %s", when, drain.reason)
				}
				if draining, err := c.cr.dops.isDraining(worker); err != nil || draining {
					t.Fatalf("%s: the session is draining = %v, %v", when, draining, err)
				}
			}
			if !tc.cold {
				c.tick()
				check("healthy")
				c.hang(tc.silent)
			}
			waitFor(t, "the store to be refused", func() bool {
				c.tick()
				return silentStores(watch) != ""
			})
			for range 3 {
				c.tick()
			}
			check("silent")
		})
	}
}

func TestStoreOutageOfOneCityLeavesTheOtherAlone(t *testing.T) {
	watch := enableStoreWatch(t)
	calls := stubStoreBD(t)
	alpha, beta := newStubStoreCity(t, calls, "alpha", "one"), newStubStoreCity(t, calls, "beta", "one")
	for _, c := range []*stubStoreCity{alpha, beta} {
		c.start()
		c.reconcileSessions()
	}
	alpha.hang("")
	alpha.hang("one")
	before, blocked := alpha.bdCalls(""), make(chan struct{})
	began := time.Now()
	go func() {
		defer close(blocked)
		alpha.tick()
	}()
	waitFor(t, "a call that hangs", func() bool { return alpha.bdCalls("") > before })
	requireTick := func() {
		t.Helper()
		before, began := beta.bdCalls("")+beta.bdCalls("one"), time.Now()
		beta.tick()
		if took := time.Since(began); took >= stubCallLimit {
			t.Errorf("the other city's tick took %s", took)
		}
		if beta.bdCalls("")+beta.bdCalls("one") == before {
			t.Error("the other city made no bd call")
		}
	}
	requireTick()
	select {
	case <-blocked:
		t.Error("the silent city's tick was over before the other city's: nothing was shown")
	default:
	}
	<-blocked
	waitFor(t, "both stores of the city to be refused", func() bool {
		alpha.tick()
		return silentStores(watch) == "city,one" || silentStores(watch) == "one,city"
	})
	// Each store may cost its time limit and one trial, but no pauses of a cache
	// that tries again and again.
	if took := time.Since(began); took > 12*stubCallLimit {
		t.Errorf("the silent stores held the city up for %s", took)
	}
	for _, outage := range watch.Outages() {
		if outage.City != alpha.path {
			t.Errorf("outage %+v is not the first city's", outage)
		}
	}
	requireTick()
}

func TestStoreOutageEndsScaleCheck(t *testing.T) {
	watch := enableStoreWatch(t)
	c := newStubStoreCity(t, stubStoreBD(t), "alpha", "one")
	env := map[string]string{"BEADS_DIR": c.store("one"), "GC_CITY_PATH": c.path, "GC_RIG": "one"}
	c.hang("one")
	done := make(chan error, 1)
	go func() {
		_, err := shellScaleCheck("exec sleep 120", c.rigPath("one"), env)
		done <- err
	}()
	if _, err := beads.ExecCommandRunnerWithEnv(env)(c.rigPath("one"), "bd", "list"); err == nil {
		t.Fatal("the stub should hang")
	}
	var silent *beads.StoreSilentError
	select {
	case err := <-done:
		if !errors.As(err, &silent) {
			t.Fatalf("scale check = %v, want the refusal", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the scale check goes on although its store is silent")
	}
	waitFor(t, "the refusal", func() bool { return silentStores(watch) == "one" })
	ran := filepath.Join(t.TempDir(), "ran")
	if _, err := shellScaleCheck("touch "+ran, c.rigPath("one"), env); !errors.As(err, &silent) {
		t.Fatalf("next scale check = %v, want the refusal", err)
	}
	if _, err := os.Stat(ran); err == nil {
		t.Fatal("the refused scale check ran")
	}
}

// serveCities answers /v0/cities the way the supervisor does, and points the
// status commands at it.
func serveCities(t *testing.T, cities *cityRegistry) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v0/cities" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		items := cities.ListCities()
		json.NewEncoder(w).Encode(map[string]any{"items": items, "total": len(items)}) //nolint:errcheck // test server
	}))
	t.Cleanup(server.Close)
	host, port, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GC_HOME", t.TempDir())
	oldURL, oldAlive := effectiveAPIBaseURLHook, supervisorAliveHook
	effectiveAPIBaseURLHook = func() (string, error) { return "http://" + net.JoinHostPort(host, strconv.Itoa(number)), nil }
	supervisorAliveHook = os.Getpid
	t.Cleanup(func() { effectiveAPIBaseURLHook, supervisorAliveHook = oldURL, oldAlive })
}

func TestStoreOutageInStatus(t *testing.T) {
	t.Setenv("GC_SESSION", "fake")
	watch := enableStoreWatch(t)
	c := newStubStoreCity(t, stubStoreBD(t), "alpha", "one")
	cities := newCityRegistry()
	cities.BatchUpdate(func(_ map[string]*managedCity, status map[string]cityInitProgress, _ map[string]*initFailRecord, _ map[string]*panicRecord) {
		status[c.path] = cityInitProgress{name: "alpha", status: "starting_bead_store"}
	})
	serveCities(t, cities)

	status := func(asJSON bool) string {
		t.Helper()
		var stdout, stderr strings.Builder
		began := time.Now()
		cmdCityStatus([]string{c.path}, asJSON, &stdout, &stderr)
		if took := time.Since(began); took > 5*time.Second {
			t.Errorf("gc status took %s; stderr: %s", took, stderr.String())
		}
		return stdout.String()
	}
	oldManager, oldReachable := supervisorServiceManagerActive, supervisorAPIReachable
	supervisorServiceManagerActive = func() bool { return false }
	supervisorAPIReachable = func() bool { return true }
	t.Cleanup(func() { supervisorServiceManagerActive, supervisorAPIReachable = oldManager, oldReachable })
	supervisorStatus := func(asJSON bool) string {
		t.Helper()
		var stdout, stderr strings.Builder
		if code := supervisorStatusWithOptions(&stdout, &stderr, asJSON); code != 0 || stderr.String() != "" {
			t.Fatalf("gc supervisor status = %d, stderr: %s", code, stderr.String())
		}
		return stdout.String()
	}
	healthy, healthySupervisor := status(false), supervisorStatus(false)
	healthySupervisorJSON := supervisorStatus(true)
	for _, text := range []string{healthy, healthySupervisor, healthySupervisorJSON} {
		if strings.Contains(text, "not answered") || strings.Contains(text, "store_outages") {
			t.Fatalf("a healthy city shows an outage:\n%s", text)
		}
	}

	c.hang("")
	c.hang("one")
	for rig, dir := range map[string]string{"": c.path, "one": c.rigPath("one")} {
		env := map[string]string{"BEADS_DIR": c.store(rig), "GC_CITY_PATH": c.path, "GC_RIG": rig}
		if _, err := beads.ExecCommandRunnerWithEnv(env)(dir, "bd", "list"); err == nil {
			t.Fatal("the stub should hang")
		}
	}
	waitFor(t, "both stores to be refused", func() bool { return len(silentStores(watch)) == len("city,one") })
	if got := supervisorStatus(false); got != healthySupervisor {
		t.Fatalf("shown before it was announced:\n%s", got)
	}
	for _, outage := range watch.Outages() {
		watch.MarkAnnounced(outage)
	}

	text := status(false)
	lines := strings.SplitN(text, "\n", 3)
	if len(lines) < 3 || !strings.HasPrefix(lines[0], "Store city: bd has not answered since ") ||
		!strings.HasPrefix(lines[1], "Store one: bd has not answered since ") || !strings.Contains(text, "bd list timed out after 1s") {
		t.Fatalf("gc status =\n%s", text)
	}
	var decoded struct {
		Partial      bool              `json:"partial"`
		StoreOutages []api.StoreOutage `json:"store_outages"`
	}
	if err := json.Unmarshal([]byte(status(true)), &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Partial || len(decoded.StoreOutages) != 2 || decoded.StoreOutages[0].Path != c.store("") || decoded.StoreOutages[0].Since.IsZero() {
		t.Fatalf("gc status --json = %+v", decoded)
	}
	text = supervisorStatus(false)
	if !strings.HasPrefix(text, healthySupervisor+"Store alpha/city: bd has not answered since ") ||
		!strings.Contains(text, "\nStore alpha/one: bd has not answered since ") {
		t.Fatalf("gc supervisor status =\n%s", text)
	}
	var supervisorJSON struct {
		StoreOutages []cityStoreOutage `json:"store_outages"`
	}
	if err := json.Unmarshal([]byte(supervisorStatus(true)), &supervisorJSON); err != nil {
		t.Fatal(err)
	}
	if got := supervisorJSON.StoreOutages; len(got) != 2 || got[0].City != "alpha" || got[0].Store != "city" ||
		got[1].Store != "one" || got[1].Path != c.store("one") || got[1].Since.IsZero() || got[1].LastError == "" {
		t.Fatalf("gc supervisor status --json = %+v", got)
	}

	c.answer("")
	c.answer("one")
	waitFor(t, "the recovery", func() bool { return len(watch.Outages()) == 0 })
	if got := status(false); got != healthy {
		t.Fatalf("gc status after the recovery =\n%s\nwant as before the outage:\n%s", got, healthy)
	}
	if got := supervisorStatus(false); got != healthySupervisor {
		t.Fatalf("gc supervisor status after the recovery =\n%s", got)
	}
	if got := supervisorStatus(true); got != healthySupervisorJSON {
		t.Fatalf("gc supervisor status --json after the recovery =\n%s", got)
	}
}

// TestStoreOutageStatusSaysWhenItCouldNotAsk runs both status commands next to a
// supervisor whose API gives no usable answer.
func TestStoreOutageStatusSaysWhenItCouldNotAsk(t *testing.T) {
	t.Setenv("GC_SESSION", "fake")
	enableStoreWatch(t)
	c := newStubStoreCity(t, stubStoreBD(t), "alpha")
	serveCities(t, newCityRegistry())
	oldManager, oldReachable := supervisorServiceManagerActive, supervisorAPIReachable
	supervisorServiceManagerActive = func() bool { return false }
	supervisorAPIReachable = func() bool { return true }
	t.Cleanup(func() { supervisorServiceManagerActive, supervisorAPIReachable = oldManager, oldReachable })
	release := make(chan struct{})
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "broken", http.StatusInternalServerError)
	}))
	t.Cleanup(broken.Close)
	hanging := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(hanging.Close)
	t.Cleanup(func() { close(release) })

	for name, tc := range map[string]struct {
		url   func() (string, error)
		noAPI string
		want  string
	}{
		"no address":     {func() (string, error) { return "", errors.New("no address") }, "", "no address"},
		"failed request": {func() (string, error) { return broken.URL, nil }, "", "asking the supervisor"},
		"no answer":      {func() (string, error) { return hanging.URL, nil }, "", "did not answer within 2s"},
		"switched off":   {func() (string, error) { return broken.URL, nil }, "1", ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("GC_NO_API", tc.noAPI)
			effectiveAPIBaseURLHook = tc.url // serveCities puts it back.
			for command, run := range map[string]func(stdout, stderr *strings.Builder){
				"gc status":            func(stdout, stderr *strings.Builder) { cmdCityStatus([]string{c.path}, false, stdout, stderr) },
				"gc supervisor status": func(stdout, stderr *strings.Builder) { supervisorStatusWithOptions(stdout, stderr, false) },
			} {
				var stdout, stderr strings.Builder
				run(&stdout, &stderr)
				warning := command + ": warning: silent stores not checked: "
				want := 1
				if tc.want == "" {
					want = 0
				}
				if got := strings.Count(stderr.String(), warning); got != want || !strings.Contains(stderr.String(), tc.want) {
					t.Errorf("%s: %d warnings, want %d with %q; stderr:\n%s", command, got, want, tc.want, stderr.String())
				}
				if strings.Contains(stdout.String(), "not checked") {
					t.Errorf("%s: the warning is on stdout", command)
				}
			}
		})
	}
}

func TestStoreOutageStatusHonorsAPISwitch(t *testing.T) {
	old := effectiveAPIBaseURLHook
	t.Cleanup(func() { effectiveAPIBaseURLHook = old })
	effectiveAPIBaseURLHook = func() (string, error) {
		t.Error("the supervisor was asked although GC_NO_API is set")
		return "", context.Canceled
	}
	t.Setenv("GC_NO_API", "1")
	if got, err := supervisorStoreOutages(); got != nil || err != nil {
		t.Fatalf("outages = %+v, %v", got, err)
	}
}
