//go:build !windows

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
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
	for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
	}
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
	work := `[{"id":"on-1","title":"work","status":"in_progress","issue_type":"task","assignee":"worker-1","metadata":{}}]`
	if err := os.WriteFile(filepath.Join(c.store("one"), "list.json"), []byte(work), 0o600); err != nil {
		t.Fatal(err)
	}
	c.start()
	c.tick()
	c.hang("one")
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
	calls, err := os.ReadFile(c.calls)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(calls), "\n") {
		if fields := strings.Fields(line); len(fields) > 1 && (fields[1] == "update" || fields[1] == "close") && strings.Contains(line, "on-1") {
			t.Errorf("claimed work in the silent store was touched: %s", line)
		}
	}
	c.answer("one")
	waitFor(t, "the rig's store to be used again", func() bool { return len(watch.Outages()) == 0 })
	before := c.bdCalls("one")
	c.tick()
	if c.bdCalls("one") == before {
		t.Error("no call to the store after it answered")
	}
}

func TestStoreOutageOfOneCityLeavesTheOtherAlone(t *testing.T) {
	watch := enableStoreWatch(t)
	calls := stubStoreBD(t)
	alpha, beta := newStubStoreCity(t, calls, "alpha", "one"), newStubStoreCity(t, calls, "beta", "one")
	alpha.start()
	beta.start()
	alpha.hang("")
	alpha.hang("one")
	began := time.Now()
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
	before := beta.bdCalls("") + beta.bdCalls("one")
	began = time.Now()
	beta.tick()
	if took := time.Since(began); took >= stubCallLimit {
		t.Errorf("the other city's tick took %s", took)
	}
	if beta.bdCalls("")+beta.bdCalls("one") == before {
		t.Error("the other city made no bd call")
	}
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
