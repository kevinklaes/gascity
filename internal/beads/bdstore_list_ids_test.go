package beads_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
)

// idLookupRow is one bead in the ledger idLookupBD serves.
type idLookupRow struct {
	ID        string            `json:"id"`
	Title     string            `json:"title"`
	Status    string            `json:"status"`
	Type      string            `json:"issue_type"`
	Priority  *int              `json:"priority,omitempty"`
	CreatedAt time.Time         `json:"created_at"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Ephemeral bool              `json:"ephemeral,omitempty"`

	// unreadable serves the row with a title gc can't decode.
	unreadable bool
}

// idLookupBD answers `bd ready`, `bd list` and `bd query` as bd does for the
// selectors a lookup by ids uses, and records every list and query command.
type idLookupBD struct {
	t     *testing.T
	ready string
	rows  []idLookupRow
	// wispsOnlyInQuery keeps ephemeral rows out of `bd list`.
	wispsOnlyInQuery bool
	// failList and failQuery fail the n-th command of a leg, counted from 1.
	failList, failQuery int

	lists, queries [][]string
}

var errIDLookupChunk = errors.New("bead server refused the read")

func (f *idLookupBD) run(_, name string, args ...string) ([]byte, error) {
	if name != "bd" || len(args) == 0 {
		return nil, fmt.Errorf("unexpected command: %s %v", name, args)
	}
	switch args[0] {
	case "ready":
		return []byte(f.ready), nil
	case "list":
		f.lists = append(f.lists, args)
		if len(f.lists) == f.failList {
			return nil, errIDLookupChunk
		}
		return f.answer(args, idLookupListStatus(args), listIDs(args), func(r idLookupRow) bool {
			return !r.Ephemeral || !f.wispsOnlyInQuery
		})
	case "query":
		f.queries = append(f.queries, args)
		if len(f.queries) == f.failQuery {
			return nil, errIDLookupChunk
		}
		status := ""
		if m := regexp.MustCompile(`status=(\S+)`).FindStringSubmatch(args[2]); m != nil {
			status = m[1]
		}
		return f.answer(args, status, queryIDs(args), func(r idLookupRow) bool { return r.Ephemeral })
	}
	return nil, fmt.Errorf("unexpected command: bd %v", args)
}

// answer returns the rows that match, in bd's default order. No ids means no
// id filter, which is also what bd makes of an empty `--id=`.
func (f *idLookupBD) answer(args []string, status string, ids []string, visible func(idLookupRow) bool) ([]byte, error) {
	f.t.Helper()
	if limit := slices.Index(args, "--limit"); limit < 0 || args[limit+1] != "0" {
		f.t.Errorf("command %q has a bd-side limit; only gc can limit a lookup by ids", args)
	}
	var found []idLookupRow
	for _, r := range f.rows {
		if !visible(r) || (len(ids) > 0 && !slices.Contains(ids, r.ID)) {
			continue
		}
		if status != "" && r.Status != status {
			continue
		}
		if status == "" && r.Status == "closed" && !slices.Contains(args, "--all") {
			continue
		}
		found = append(found, r)
	}
	sort.SliceStable(found, func(i, j int) bool {
		a, b := found[i], found[j]
		if pa, pb := idLookupPriority(a), idLookupPriority(b); pa != pb {
			return pa < pb
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.After(b.CreatedAt)
		}
		return a.ID < b.ID
	})
	out := make([]json.RawMessage, 0, len(found))
	for _, r := range found {
		if r.unreadable {
			out = append(out, json.RawMessage(fmt.Sprintf(`{"id":%q,"title":7}`, r.ID)))
			continue
		}
		data, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		out = append(out, data)
	}
	return json.Marshal(out)
}

func idLookupPriority(r idLookupRow) int {
	if r.Priority == nil {
		return 2
	}
	return *r.Priority
}

func idLookupListStatus(args []string) string {
	for _, arg := range args {
		if status, ok := strings.CutPrefix(arg, "--status="); ok {
			return status
		}
	}
	return ""
}

// listIDs returns the ids a `bd list` command names, split as bd splits them.
func listIDs(args []string) []string {
	var ids []string
	for _, arg := range args {
		value, ok := strings.CutPrefix(arg, "--id=")
		if !ok {
			continue
		}
		for _, id := range strings.Split(value, ",") {
			if id = strings.TrimSpace(id); id != "" {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

var queryIDClause = regexp.MustCompile(`\bid="([^"]*)"`)

// queryIDs returns the ids a `bd query` command names in quotes.
func queryIDs(args []string) []string {
	var ids []string
	for _, m := range queryIDClause.FindAllStringSubmatch(args[2], -1) {
		ids = append(ids, m[1])
	}
	return ids
}

// legs returns the ids each recorded command names, per leg.
func (f *idLookupBD) legs() map[string][][]string {
	legs := map[string][][]string{"bd list": nil, "bd query": nil}
	for _, args := range f.lists {
		legs["bd list"] = append(legs["bd list"], listIDs(args))
	}
	for _, args := range f.queries {
		legs["bd query"] = append(legs["bd query"], queryIDs(args))
	}
	return legs
}

// checkIDSyntax fails on a command whose ids bd would read as something else.
func (f *idLookupBD) checkIDSyntax() {
	f.t.Helper()
	for _, args := range f.lists {
		named := 0
		for _, arg := range args {
			if arg == "--id=" || arg == "--id" {
				f.t.Errorf("command %q has an --id without a value, which bd reads as no filter", args)
			}
			if strings.HasPrefix(arg, "--id=") {
				named++
			}
		}
		if named > 1 {
			f.t.Errorf("command %q repeats --id; bd 1.3.x keeps only the last one", args)
		}
	}
	for _, args := range f.queries {
		if strings.Contains(args[2], " OR ") {
			f.t.Errorf("query %q has an OR, which makes bd read every closed wisp", args[2])
		}
		if quoted, all := len(queryIDClause.FindAllString(args[2], -1)), strings.Count(args[2], " id="); quoted != all {
			f.t.Errorf("query %q has an unquoted id", args[2])
		}
		for _, id := range queryIDs(args) {
			if strings.HasSuffix(id, "*") {
				f.t.Errorf("query %q asks for the prefix %q, not an id", args[2], id)
			}
		}
	}
}

// readyBlockedBy is a `bd ready` answer with one dependent, bd-dependent, whose
// blocking dependencies are blockers. The count that matches the inline edges
// is what makes gc trust them.
func readyBlockedBy(t *testing.T, blockers ...string) string {
	t.Helper()
	deps := make([]map[string]string, 0, len(blockers))
	for _, id := range blockers {
		deps = append(deps, map[string]string{"issue_id": "bd-dependent", "depends_on_id": id, "type": "blocks"})
	}
	return mustJSON(t, []map[string]any{{
		"id": "bd-dependent", "title": "dependent", "status": "open", "issue_type": "task",
		"created_at": "2025-01-15T10:30:00Z", "dependency_count": len(blockers), "dependencies": deps,
	}})
}

func closedRow(id string) idLookupRow {
	return idLookupRow{
		ID: id, Title: id, Status: "closed", Type: "task",
		CreatedAt: time.Date(2025, 1, 15, 10, 0, 0, 0, time.UTC),
	}
}

func blockedRow(id string) idLookupRow {
	r := closedRow(id)
	r.Metadata = map[string]string{"gc.work_outcome": "blocked"}
	return r
}

func numberedIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("bd-%03d", i)
	}
	return ids
}

// TestBdStoreReadyNamesOnlyTheBlocker pins what the blocker lookup costs: bd is
// asked for the one blocker, in both legs, and never for every closed bead.
func TestBdStoreReadyNamesOnlyTheBlocker(t *testing.T) {
	bd := &idLookupBD{t: t, ready: readyBlockedBy(t, "bd-1"), rows: []idLookupRow{closedRow("bd-1"), closedRow("bd-2")}}
	got, err := beads.NewBdStore("/city", bd.run).Ready()
	if err != nil {
		t.Fatal(err)
	}
	if ids := beadIDs(got); !slices.Equal(ids, []string{"bd-dependent"}) {
		t.Fatalf("Ready() = %v, want [bd-dependent]", ids)
	}
	for leg, commands := range bd.legs() {
		if len(commands) != 1 {
			t.Errorf("%s ran %d times, want once", leg, len(commands))
		}
		for _, ids := range commands {
			if !slices.Equal(ids, []string{"bd-1"}) {
				t.Errorf("%s names %v, want only bd-1: without it bd reads every closed bead", leg, ids)
			}
		}
	}
	bd.checkIDSyntax()
}

func TestBdStoreReadyVetoesBlockedIssueFoundByID(t *testing.T) {
	bd := &idLookupBD{t: t, ready: readyBlockedBy(t, "bd-1"), rows: []idLookupRow{blockedRow("bd-1")}}
	got, err := beads.NewBdStore("/city", bd.run).Ready()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("Ready() = %v, want none: bd-1 closed as blocked", beadIDs(got))
	}
}

// TestBdStoreReadyVetoesBlockedWispFoundOnlyByQuery proves that the query leg
// alone can hold back a dependent.
func TestBdStoreReadyVetoesBlockedWispFoundOnlyByQuery(t *testing.T) {
	wisp := blockedRow("bd-wisp-1")
	wisp.Ephemeral = true
	bd := &idLookupBD{t: t, ready: readyBlockedBy(t, "bd-wisp-1"), rows: []idLookupRow{wisp}, wispsOnlyInQuery: true}
	got, err := beads.NewBdStore("/city", bd.run).Ready()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("Ready() = %v, want none: bd-wisp-1 closed as blocked", beadIDs(got))
	}
}

func TestBdStoreReadyKeepsDependentWithoutBlockedOutcome(t *testing.T) {
	stillOpen := blockedRow("bd-1")
	stillOpen.Status = "open"
	for name, rows := range map[string][]idLookupRow{
		"closed without outcome": {closedRow("bd-1")},
		"still open":             {stillOpen},
		"unknown":                nil,
	} {
		t.Run(name, func(t *testing.T) {
			bd := &idLookupBD{t: t, ready: readyBlockedBy(t, "bd-1"), rows: rows}
			got, err := beads.NewBdStore("/city", bd.run).Ready()
			if err != nil {
				t.Fatal(err)
			}
			if ids := beadIDs(got); !slices.Equal(ids, []string{"bd-dependent"}) {
				t.Fatalf("Ready() = %v, want [bd-dependent]: bd's own answer stands", ids)
			}
		})
	}
}

func TestBdStoreReadyWithoutBlockersLooksNothingUp(t *testing.T) {
	bd := &idLookupBD{t: t, ready: `[
		{"id":"bd-child","title":"child","status":"open","issue_type":"task","created_at":"2025-01-15T10:30:00Z","dependency_count":1,
		 "dependencies":[{"issue_id":"bd-child","depends_on_id":"bd-1","type":"blocks"}]},
		{"id":"bd-free","title":"free","status":"open","issue_type":"task","created_at":"2025-01-15T10:30:00Z","dependency_count":0}
	]`}
	s := beads.NewBdStore("/city", bd.run)
	// The first read has a blocker, so gc trusts the inline edges from here on.
	if _, err := s.Ready(); err != nil {
		t.Fatal(err)
	}
	if len(bd.lists) != 1 {
		t.Fatalf("setup: the first Ready ran %d lookups, want 1", len(bd.lists))
	}
	bd.lists, bd.queries = nil, nil
	bd.ready = `[{"id":"bd-free","title":"free","status":"open","issue_type":"task","created_at":"2025-01-15T10:30:00Z","dependency_count":0}]`
	got, err := s.Ready()
	if err != nil {
		t.Fatal(err)
	}
	if ids := beadIDs(got); !slices.Equal(ids, []string{"bd-free"}) {
		t.Fatalf("Ready() = %v, want [bd-free]", ids)
	}
	if len(bd.lists)+len(bd.queries) != 0 {
		t.Fatalf("Ready() looked something up: %v %v", bd.lists, bd.queries)
	}
}

func TestBdStoreListWithoutIDsSendsNoIDs(t *testing.T) {
	bd := &idLookupBD{t: t}
	if _, err := beads.NewBdStore("/city", bd.run).List(beads.ListQuery{Status: "closed", TierMode: beads.TierBoth}); err != nil {
		t.Fatal(err)
	}
	wantList := "list --json --status=closed --all --include-infra --include-gates --include-templates --limit 0"
	if len(bd.lists) != 1 || strings.Join(bd.lists[0], " ") != wantList {
		t.Errorf("bd list commands = %q, want %q", bd.lists, wantList)
	}
	wantQuery := "query --json ephemeral=true AND status=closed --all --limit 0"
	if len(bd.queries) != 1 || strings.Join(bd.queries[0], " ") != wantQuery {
		t.Errorf("bd query commands = %q, want %q", bd.queries, wantQuery)
	}
}

func TestBdStoreListByIDsSendsBothLegs(t *testing.T) {
	bd := &idLookupBD{t: t}
	query := beads.ListQuery{IDs: []string{"bd-1", "bd-2"}, Status: "closed", TierMode: beads.TierBoth}
	if _, err := beads.NewBdStore("/city", bd.run).List(query); err != nil {
		t.Fatal(err)
	}
	wantList := "list --json --status=closed --all --include-infra --include-gates --include-templates --id=bd-1,bd-2 --limit 0"
	if len(bd.lists) != 1 || strings.Join(bd.lists[0], " ") != wantList {
		t.Errorf("bd list commands = %q, want %q", bd.lists, wantList)
	}
	wantQuery := `query --json ephemeral=true AND status=closed AND id="bd-1" AND id="bd-2" --all --limit 0`
	if len(bd.queries) != 1 || strings.Join(bd.queries[0], " ") != wantQuery {
		t.Errorf("bd query commands = %q, want %q", bd.queries, wantQuery)
	}
}

func TestBdStoreListByIDsSplitsLongLists(t *testing.T) {
	ids := numberedIDs(101)
	bd := &idLookupBD{t: t}
	for _, id := range ids {
		bd.rows = append(bd.rows, closedRow(id))
	}
	// bd-000 comes back 101 places later, so its repeat would open a new chunk.
	asked := append(slices.Clone(ids), "bd-000")
	got, err := beads.NewBdStore("/city", bd.run).List(beads.ListQuery{IDs: asked, Status: "closed", TierMode: beads.TierBoth})
	if err != nil {
		t.Fatal(err)
	}
	found := beadIDs(got)
	slices.Sort(found)
	if !slices.Equal(found, ids) {
		t.Errorf("List returned %d beads, want each of the 101 once: %v", len(found), found)
	}
	for leg, commands := range bd.legs() {
		if len(commands) != 2 {
			t.Errorf("%s ran %d times for 101 ids, want 2", leg, len(commands))
		}
		var named []string
		for _, chunk := range commands {
			if len(chunk) > 100 {
				t.Errorf("%s names %d ids in one command, want at most 100", leg, len(chunk))
			}
			named = append(named, chunk...)
		}
		slices.Sort(named)
		if !slices.Equal(named, ids) {
			t.Errorf("%s names %d ids, want every id exactly once", leg, len(named))
		}
	}
	bd.checkIDSyntax()
}

// TestBdStoreReadyFailsWhenOneLookupChunkFails pins that the other chunks'
// beads never pass for a complete answer, whichever leg the failure is in.
func TestBdStoreReadyFailsWhenOneLookupChunkFails(t *testing.T) {
	ids := numberedIDs(201)
	for leg, bd := range map[string]*idLookupBD{
		"bd list":  {failList: 2},
		"bd query": {failQuery: 2},
	} {
		t.Run(leg, func(t *testing.T) {
			bd.t = t
			bd.ready = readyBlockedBy(t, ids...)
			for _, id := range ids {
				bd.rows = append(bd.rows, closedRow(id))
			}
			got, err := beads.NewBdStore("/city", bd.run).Ready()
			if !errors.Is(err, errIDLookupChunk) {
				t.Errorf("Ready() error = %v, want the failed chunk's error", err)
			}
			if len(got) != 0 {
				t.Errorf("Ready() = %v, want no beads", beadIDs(got))
			}
			if commands := bd.legs()[leg]; len(commands) != 2 {
				t.Errorf("%s ran %d times, want it to stop at the failed second chunk", leg, len(commands))
			}
		})
	}
}

func TestBdStoreListByIDsKeepsPartialChunkPartial(t *testing.T) {
	ids := numberedIDs(101)
	for _, wisps := range []bool{false, true} {
		t.Run(fmt.Sprintf("wisps=%v", wisps), func(t *testing.T) {
			bd := &idLookupBD{t: t, wispsOnlyInQuery: true, ready: readyBlockedBy(t, ids...)}
			for i, id := range ids {
				r := closedRow(id)
				r.Ephemeral = wisps
				r.unreadable = i == 5
				bd.rows = append(bd.rows, r)
			}
			s := beads.NewBdStore("/city", bd.run)
			got, err := s.List(beads.ListQuery{IDs: ids, Status: "closed", TierMode: beads.TierBoth})
			if !beads.IsPartialResult(err) {
				t.Fatalf("List error = %v, want a PartialResultError", err)
			}
			if !strings.Contains(err.Error(), "bd-005") {
				t.Errorf("List error = %v, want it to name bd-005", err)
			}
			if len(got) != 100 {
				t.Errorf("List returned %d beads, want the 100 readable ones", len(got))
			}
			if ready, err := s.Ready(); err == nil || len(ready) != 0 {
				t.Errorf("Ready() = %v, %v; want an error and no beads", beadIDs(ready), err)
			}
		})
	}
}

func TestBdStoreListByIDsNamesLeadingDash(t *testing.T) {
	bd := &idLookupBD{t: t, rows: []idLookupRow{closedRow("bd-1"), closedRow("bd-2")}}
	ids := []string{"-bd-x", "bd-1"}
	got, err := beads.NewBdStore("/city", bd.run).List(beads.ListQuery{IDs: ids, Status: "closed", TierMode: beads.TierBoth})
	if err != nil {
		t.Fatal(err)
	}
	if found := beadIDs(got); !slices.Equal(found, []string{"bd-1"}) {
		t.Errorf("List = %v, want [bd-1]", found)
	}
	for leg, commands := range bd.legs() {
		if len(commands) != 1 || !slices.Equal(commands[0], ids) {
			t.Errorf("%s names %v, want one command with %v", leg, commands, ids)
		}
	}
	bd.checkIDSyntax()
}

// TestBdStoreReadyWithCommaBlocker pins that an id bd can't be asked for by
// name neither turns into a question about its parts nor hides the others.
func TestBdStoreReadyWithCommaBlocker(t *testing.T) {
	const comma = "external:p:a,b"
	for name, tc := range map[string]struct {
		rows []idLookupRow
		want []string
	}{
		"the ordinary blocker vetoes": {[]idLookupRow{blockedRow("bd-1")}, nil},
		"the comma id vetoes":         {[]idLookupRow{closedRow("bd-1"), blockedRow(comma)}, nil},
		"a part of it does not":       {[]idLookupRow{closedRow("bd-1"), blockedRow("b")}, []string{"bd-dependent"}},
	} {
		t.Run(name, func(t *testing.T) {
			bd := &idLookupBD{t: t, ready: readyBlockedBy(t, comma, "bd-1"), rows: tc.rows}
			got, err := beads.NewBdStore("/city", bd.run).Ready()
			if err != nil {
				t.Fatal(err)
			}
			if ids := beadIDs(got); !slices.Equal(ids, tc.want) {
				t.Errorf("Ready() = %v, want %v", ids, tc.want)
			}
			for leg, commands := range bd.legs() {
				var named []string
				for _, ids := range commands {
					named = append(named, ids...)
				}
				if !slices.Equal(named, []string{"bd-1"}) {
					t.Errorf("%s names %v, want only bd-1", leg, named)
				}
			}
			bd.checkIDSyntax()
		})
	}
}

func TestBdStoreListByEmptyIDReadsNothing(t *testing.T) {
	bd := &idLookupBD{t: t, rows: []idLookupRow{closedRow("bd-1")}}
	got, err := beads.NewBdStore("/city", bd.run).List(beads.ListQuery{IDs: []string{""}, Status: "closed", TierMode: beads.TierBoth})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Errorf("List = %v, want none", beadIDs(got))
	}
	if len(bd.lists)+len(bd.queries) != 0 {
		t.Errorf("an empty id reached bd: %v %v", bd.lists, bd.queries)
	}
}

// TestBdStoreListByIDsLimitsAcrossChunks pins the order and the limit over two
// chunks, once per leg. The winners are spread so that neither chunk has them all.
func TestBdStoreListByIDsLimitsAcrossChunks(t *testing.T) {
	ids := numberedIDs(150)
	urgent := 0
	base := time.Date(2025, 1, 15, 10, 0, 0, 0, time.UTC)
	for _, tier := range []struct {
		name string
		mode beads.TierMode
	}{{"issues", beads.TierIssues}, {"wisps", beads.TierWisps}} {
		for _, tc := range []struct {
			name string
			sort beads.SortOrder
			want []string
		}{
			// bd-120 and bd-010 are urgent and created together; bd-149 is the newest of the rest.
			{"bd order", beads.SortDefault, []string{"bd-010", "bd-120", "bd-149"}},
			{"created asc", beads.SortCreatedAsc, []string{"bd-110", "bd-000", "bd-001"}},
			{"created desc", beads.SortCreatedDesc, []string{"bd-149", "bd-020", "bd-148"}},
		} {
			t.Run(tier.name+"/"+tc.name, func(t *testing.T) {
				bd := &idLookupBD{t: t, wispsOnlyInQuery: true}
				for i, id := range ids {
					r := closedRow(id)
					r.Ephemeral = tier.mode == beads.TierWisps
					r.CreatedAt = base.Add(time.Duration(i) * time.Minute)
					switch id {
					case "bd-110":
						r.CreatedAt = base.Add(-time.Minute)
					case "bd-020":
						low := 3
						r.CreatedAt, r.Priority = base.Add(149*time.Minute), &low
					case "bd-010", "bd-120":
						r.CreatedAt, r.Priority = base.Add(30*time.Minute), &urgent
					}
					bd.rows = append(bd.rows, r)
				}
				got, err := beads.NewBdStore("/city", bd.run).List(beads.ListQuery{
					IDs: ids, Status: "closed", TierMode: tier.mode, Sort: tc.sort, Limit: 3,
				})
				if err != nil {
					t.Fatal(err)
				}
				if found := beadIDs(got); !slices.Equal(found, tc.want) {
					t.Errorf("List = %v, want %v", found, tc.want)
				}
			})
		}
	}
}
