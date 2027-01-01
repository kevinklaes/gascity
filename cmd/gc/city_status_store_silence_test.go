package main

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/api"
)

// TestCityStatusShowsSilentStores: what the server says about silent stores
// reaches the reader of gc status, as text and as JSON.
func TestCityStatusShowsSilentStores(t *testing.T) {
	lines := []string{
		"city: store silent since 08:12 (the store could not be opened)",
		"rig orchard: store silent since 08:12 (answered 503)",
	}
	view := api.StatusView{
		CityName:      "alpha",
		CityPath:      t.TempDir(),
		Partial:       true,
		PartialErrors: lines,
		Agents:        []api.StatusAgentView{{Name: "worker", QualifiedName: "worker", Scope: "city", Running: true}},
		Summary:       api.StatusSummaryView{TotalAgents: 1, RunningAgents: 1},
	}
	render := func(asJSON bool) string {
		t.Helper()
		var out bytes.Buffer
		if code := renderCityStatusFromAPI(view.CityPath, nil, api.CachedRead[api.StatusView]{Body: view}, newFakeDrainOps(), asJSON, &out, io.Discard); code != 0 {
			t.Fatalf("code = %d, want 0", code)
		}
		return out.String()
	}
	text := render(false)
	for _, line := range lines {
		if !strings.Contains(text, "  ("+line+")\n") {
			t.Errorf("status doesn't show %q:\n%s", line, text)
		}
	}
	var status StatusJSON
	if err := json.Unmarshal([]byte(render(true)), &status); err != nil {
		t.Fatal(err)
	}
	if !status.Partial || !slices.Equal(status.PartialErrors, lines) {
		t.Errorf("JSON: partial %v, errors %q, want %q", status.Partial, status.PartialErrors, lines)
	}
}
