package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// fanoutTestCity builds a proxied city with two proxied rigs, a and b, whose
// provider script records every scope it is invoked for and refuses the one
// named by refuse ("city", "a", "b", or "" for none) the way bd refuses a
// proxy record it cannot verify without --force.
type fanoutCity struct {
	path    string
	rigA    string
	rigB    string
	logPath string
}

func newFanoutTestCity(t *testing.T, refuse string) fanoutCity {
	t.Helper()
	city := fanoutCity{path: t.TempDir()}
	city.rigA = filepath.Join(city.path, "rigs", "a")
	city.rigB = filepath.Join(city.path, "rigs", "b")
	city.logPath = filepath.Join(city.path, "provider-ops")
	for _, dir := range []string{city.rigA, city.rigB} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	refused := map[string]string{"city": city.path, "a": city.rigA, "b": city.rigB}[refuse]
	script := filepath.Join(city.path, "provider.sh")
	body := "#!/bin/sh\nprintf '%s\\n' \"$BEADS_DIR\" >> \"" + city.logPath + "\"\n"
	if refused != "" {
		body += "if [ \"$BEADS_DIR\" = \"" + filepath.Join(normalizePathForCompare(refused), ".beads") + "\" ]; then\n" +
			"  echo 'proxy process identity is unverifiable' >&2\n  exit 1\nfi\n"
	}
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil { //nolint:gosec // test fixture must be executable
		t.Fatal(err)
	}
	cityTOML := "[workspace]\nname = \"t\"\n[beads]\nprovider = \"exec:" + script + "\"\n" +
		"[[rigs]]\nname = \"a\"\npath = \"" + city.rigA + "\"\n" +
		"[[rigs]]\nname = \"b\"\npath = \"" + city.rigB + "\"\n"
	if err := os.WriteFile(filepath.Join(city.path, "city.toml"), []byte(cityTOML), 0o644); err != nil { //nolint:gosec // fixture config
		t.Fatal(err)
	}
	for _, scope := range []string{city.path, city.rigA, city.rigB} {
		writeScopeBeadsMetadata(t, scope, `{"database":"dolt","backend":"dolt","dolt_mode":"proxied-server","dolt_database":"hq"}`)
		if err := os.MkdirAll(filepath.Join(scope, ".beads", "dolt"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return city
}

func beadsDirsFor(roots ...string) []string {
	dirs := make([]string, 0, len(roots))
	for _, root := range roots {
		dirs = append(dirs, filepath.Join(normalizePathForCompare(root), ".beads"))
	}
	return dirs
}

// A retiring op must attempt every provider-owned scope. Returning at the
// first failure left the proxy and Dolt child of every later scope resident,
// and rerunning `gc stop` repeated the same short-circuit because the failing
// scope is still visited first. Health reports the same way: one bad scope
// must not hide the state of the others.
func TestProviderOwnedRetiringOpVisitsEveryScopeAndAggregatesFailures(t *testing.T) {
	for _, op := range []string{"stop", "shutdown", "health"} {
		t.Run(op, func(t *testing.T) {
			city := newFanoutTestCity(t, "a")
			err := runProviderOwnedScopesLifecycleOp(city.path, op)
			if err == nil {
				t.Fatalf("%s hid a failing scope", op)
			}
			if !strings.Contains(err.Error(), city.rigA) {
				t.Errorf("%s error does not name the failing scope: %v", op, err)
			}
			data, readErr := os.ReadFile(city.logPath)
			if readErr != nil {
				t.Fatal(readErr)
			}
			want := beadsDirsFor(city.path, city.rigA, city.rigB)
			if got := strings.Fields(string(data)); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s fan-out = %#v, want every scope %#v", op, got, want)
			}
		})
	}
}

// A starting op keeps its fail-fast contract: initializing a rig under a city
// scope that just refused is not a recovery, it is a second owner.
func TestProviderOwnedStartOpStillStopsAtTheFirstFailure(t *testing.T) {
	city := newFanoutTestCity(t, "city")
	if err := runProviderOwnedScopesLifecycleOp(city.path, "start"); err == nil {
		t.Fatal("start reported success for a failing scope")
	}
	data, err := os.ReadFile(city.logPath)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Fields(string(data)), beadsDirsFor(city.path); !reflect.DeepEqual(got, want) {
		t.Fatalf("start fan-out = %#v, want %#v", got, want)
	}
}

// visited returns the scopes the provider script ran for since the last call.
func (c fanoutCity) visited(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(c.logPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(c.logPath); err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(data))
}

// The periodic health op leaves a suspended rig alone: it is neither checked
// nor recovered, and its state does not fail the city's health. The first
// health op after resume covers it again.
func TestProviderOwnedHealthSkipsSuspendedRig(t *testing.T) {
	city := newFanoutTestCity(t, "b")
	setRigSuspendedForTest(t, city.path, "b", true)
	if err := healthBeadsProviderContext(context.Background(), city.path, false); err != nil {
		t.Fatalf("health with the failing rig suspended: %v", err)
	}
	if got, want := city.visited(t), beadsDirsFor(city.path, city.rigA); !reflect.DeepEqual(got, want) {
		t.Fatalf("health visited %#v, want %#v", got, want)
	}

	setRigSuspendedForTest(t, city.path, "b", false)
	if err := healthBeadsProviderContext(context.Background(), city.path, false); err == nil {
		t.Fatal("health hid the failing rig after it was resumed")
	}
	rigB := beadsDirsFor(city.rigB)[0]
	if got := strings.Join(city.visited(t), "\n"); !strings.Contains(got, rigB) {
		t.Fatalf("health after resume never visited %s:\n%s", rigB, got)
	}
}

// Suspending a rig must not strand its store processes or leave them
// unmanaged, so every other op still reaches it.
func TestProviderOwnedOtherOpsStillVisitSuspendedRig(t *testing.T) {
	for _, op := range []string{"start", "stop", "shutdown", "recover"} {
		t.Run(op, func(t *testing.T) {
			city := newFanoutTestCity(t, "")
			setRigSuspendedForTest(t, city.path, "b", true)
			if err := runProviderOwnedScopesLifecycleOp(city.path, op); err != nil {
				t.Fatalf("%s: %v", op, err)
			}
			if got, want := city.visited(t), beadsDirsFor(city.path, city.rigA, city.rigB); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s visited %#v, want %#v", op, got, want)
			}
		})
	}
}

// A store root is dormant only when every rig that uses it is suspended.
func TestProviderOwnedHealthVisitsRootSharedWithActiveRig(t *testing.T) {
	cityPath := t.TempDir()
	shared := filepath.Join(cityPath, "shared")
	cityTOML := "[workspace]\nname = \"t\"\n" +
		"[[rigs]]\nname = \"a\"\npath = \"" + shared + "\"\nprefix = \"aa\"\n" +
		"[[rigs]]\nname = \"b\"\npath = \"" + shared + "\"\nprefix = \"bb\"\n"
	if err := os.WriteFile(filepath.Join(cityPath, "city.toml"), []byte(cityTOML), 0o644); err != nil { //nolint:gosec // fixture config
		t.Fatal(err)
	}
	setRigSuspendedForTest(t, cityPath, "a", true)
	got, err := providerOwnedLifecycleScopeRoots(cityPath, "health")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{normalizePathForCompare(cityPath), normalizePathForCompare(shared)}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("health scope roots = %#v, want %#v", got, want)
	}

	setRigSuspendedForTest(t, cityPath, "b", true)
	got, err = providerOwnedLifecycleScopeRoots(cityPath, "health")
	if err != nil {
		t.Fatal(err)
	}
	if want = want[:1]; !reflect.DeepEqual(got, want) {
		t.Fatalf("health scope roots with both rigs suspended = %#v, want %#v", got, want)
	}
}
