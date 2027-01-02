package beads

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// The tests in this file apply events about rows that another process wrote
// (ApplyOutsideEvent) and count what the next re-scans announce. The fixture
// has eight rows, all with a ready verdict, one of them blocked by another.
// An event that costs rows their verdicts makes the next re-scan restore and
// announce them (ga-yoix1), so a burst shows up as extra events.

type outsideEventFixture struct {
	backing Store
	cache   *CachingStore
	events  []string // "type id", as the cache announced them

	plain, blocked, blocker string
}

// outsideEventBackings are a store whose rows carry their edges and one that
// doesn't declare it.
var outsideEventBackings = []struct {
	name string
	open func(t *testing.T) Store
}{
	{"SQLite", func(t *testing.T) Store { return newSQLiteGraphApplyStore(t, t.TempDir()) }},
	{"Mem", func(*testing.T) Store { return NewMemStore() }},
}

func newOutsideEventFixture(t *testing.T, open func(*testing.T) Store) *outsideEventFixture {
	t.Helper()
	f := &outsideEventFixture{backing: open(t)}
	var ids []string
	for i := range 8 {
		ids = append(ids, f.create(t, fmt.Sprintf("row %d", i)))
	}
	f.plain, f.blocked, f.blocker = ids[0], ids[1], ids[2]
	if err := f.backing.DepAdd(f.blocked, f.blocker, "blocks"); err != nil {
		t.Fatalf("DepAdd: %v", err)
	}
	f.cache = NewCachingStoreForTest(f.backing, func(eventType, id string, _ json.RawMessage) {
		f.events = append(f.events, eventType+" "+id)
	})
	if err := f.cache.Prime(context.Background()); err != nil {
		t.Fatalf("Prime: %v", err)
	}
	if got := f.rescan(); len(got) != 0 {
		t.Fatalf("a re-scan before any event announced %v", got)
	}
	f.cache.mu.RLock()
	defer f.cache.mu.RUnlock()
	for _, id := range ids {
		if verdict := f.cache.beads[id].IsBlocked; verdict == nil || *verdict != (id == f.blocked) {
			t.Fatalf("row %s has the verdict %v before any event; a lost one would not show", id, verdict)
		}
	}
	return f
}

func (f *outsideEventFixture) create(t *testing.T, title string) string {
	t.Helper()
	b, err := f.backing.Create(Bead{Title: title, Type: "task"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return b.ID
}

func (f *outsideEventFixture) update(t *testing.T, id string, opts UpdateOpts) {
	t.Helper()
	if err := f.backing.Update(id, opts); err != nil {
		t.Fatalf("Update: %v", err)
	}
}

// taken returns the events announced since the last call.
func (f *outsideEventFixture) taken() []string {
	got := f.events
	f.events = nil
	return got
}

func (f *outsideEventFixture) rescan() []string {
	f.cache.ReconcileNowForTest()
	return f.taken()
}

// payload is the event payload for the backing's current row. confirmed is the
// shape of gc's one-shot commands, which read the edges and say
// "dependencies":[] for a row without any. Otherwise the row is encoded as Get
// returns it, and a row without edges has no such key.
func (f *outsideEventFixture) payload(t *testing.T, id string, confirmed bool) json.RawMessage {
	t.Helper()
	row, err := f.backing.Get(id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !confirmed {
		return eventPayload(t, row)
	}
	deps, err := f.backing.DepList(id, "down")
	if err != nil {
		t.Fatalf("DepList: %v", err)
	}
	row.Dependencies, row.Needs = deps, nil
	payload := eventPayload(t, row)
	if len(deps) > 0 {
		return payload
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	fields["dependencies"] = json.RawMessage("[]")
	explicit, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return explicit
}

// cachedOpen returns the cache's own rows that aren't closed, by id.
func (f *outsideEventFixture) cachedOpen(t *testing.T) map[string]Bead {
	t.Helper()
	rows := map[string]Bead{}
	for _, status := range []string{"open", "in_progress"} {
		got, ok := f.cache.CachedList(ListQuery{Status: status})
		if !ok {
			t.Fatalf("the cache declined a cached list of %s rows", status)
		}
		for _, row := range got {
			rows[row.ID] = row
		}
	}
	return rows
}

func (f *outsideEventFixture) offers(id string) (offered, answered bool) {
	rows, ok := f.cache.CachedReady()
	return slices.ContainsFunc(rows, func(b Bead) bool { return b.ID == id }), ok
}

// Kills: an outside event costing other rows, or its own row, the ready
// verdict, so that the next re-scan announces rows nobody changed; a close
// that arrives by bead.updated never announced, or announced twice; and an
// event that doesn't reach the cached row. Each case runs for both payload
// shapes and both kinds of backing.
func TestOutsideEventMakesNoBurst(t *testing.T) {
	t.Parallel()
	title, started, closed, seat := "changed elsewhere", "in_progress", "closed", "worker-1"
	plain := func(f *outsideEventFixture) string { return f.plain }
	blocked := func(f *outsideEventFixture) string { return f.blocked }
	blocker := func(f *outsideEventFixture) string { return f.blocker }
	retitle := func(t *testing.T, f *outsideEventFixture, id string) { f.update(t, id, UpdateOpts{Title: &title}) }
	claim := func(t *testing.T, f *outsideEventFixture, id string) {
		f.update(t, id, UpdateOpts{Status: &started, Assignee: &seat})
	}
	finish := func(t *testing.T, f *outsideEventFixture, id string) { f.update(t, id, UpdateOpts{Status: &closed}) }
	none := func(*testing.T, *outsideEventFixture, string) {}

	for _, tc := range []struct {
		name      string
		row       func(f *outsideEventFixture) string
		newRow    bool // the row is created after the cache was primed
		change    func(t *testing.T, f *outsideEventFixture, id string)
		eventType string
		// onApply and firstScan are the expected events; "self" stands for the
		// row's id and "freed" for the row it blocks.
		onApply, firstScan []string
	}{
		{name: "title, no edges", row: plain, change: retitle, eventType: "bead.updated"},
		{name: "title, blocked row", row: blocked, change: retitle, eventType: "bead.updated"},
		{name: "title, blocking row", row: blocker, change: retitle, eventType: "bead.updated"},
		{name: "no change, no edges", row: plain, change: none, eventType: "bead.updated"},
		{name: "no change, blocked row", row: blocked, change: none, eventType: "bead.updated"},
		{name: "claim, no edges", row: plain, change: claim, eventType: "bead.updated"},
		{name: "claim, blocked row", row: blocked, change: claim, eventType: "bead.updated"},
		{name: "claim, blocking row", row: blocker, change: claim, eventType: "bead.updated"},
		{name: "claim, row not held yet", newRow: true, change: claim, eventType: "bead.updated", firstScan: []string{"bead.updated self"}},
		{name: "created", newRow: true, change: none, eventType: "bead.created", firstScan: []string{"bead.updated self"}},
		{name: "closed by bead.updated, no edges", row: plain, change: finish, eventType: "bead.updated", onApply: []string{"bead.closed self"}},
		{name: "closed by bead.updated, blocking row", row: blocker, change: finish, eventType: "bead.updated", onApply: []string{"bead.closed self"}, firstScan: []string{"bead.updated freed"}},
		{name: "closed by bead.closed, no edges", row: plain, change: finish, eventType: "bead.closed"},
		{name: "closed by bead.closed, blocking row", row: blocker, change: finish, eventType: "bead.closed", firstScan: []string{"bead.updated freed"}},
	} {
		for _, backing := range outsideEventBackings {
			for _, confirmed := range []bool{false, true} {
				shape := "no dependencies key"
				if confirmed {
					shape = "edges confirmed"
				}
				t.Run(strings.Join([]string{tc.name, backing.name, shape}, "/"), func(t *testing.T) {
					t.Parallel()
					f := newOutsideEventFixture(t, backing.open)
					var id string
					if tc.newRow {
						id = f.create(t, "new row")
					} else {
						id = tc.row(f)
					}
					tc.change(t, f, id)
					want, err := f.backing.Get(id)
					if err != nil {
						t.Fatal(err)
					}
					expect := func(events []string) []string {
						var out []string
						for _, e := range events {
							out = append(out, strings.NewReplacer("self", id, "freed", f.blocked).Replace(e))
						}
						return out
					}

					f.cache.ApplyOutsideEvent(tc.eventType, f.payload(t, id, confirmed))
					if got := f.taken(); !slices.Equal(got, expect(tc.onApply)) {
						t.Errorf("applying the event announced %v, want %v", got, expect(tc.onApply))
					}
					row, held := f.cachedOpen(t)[id]
					if held != (want.Status != "closed") {
						t.Errorf("cached as not closed = %t, but the backing's row is %s", held, want.Status)
					}
					if held && (row.Title != want.Title || row.Status != want.Status || row.Assignee != want.Assignee) {
						t.Errorf("cached row = %q %s %q, want the backing's %q %s %q", row.Title, row.Status, row.Assignee, want.Title, want.Status, want.Assignee)
					}
					if got := f.rescan(); !slices.Equal(got, expect(tc.firstScan)) {
						t.Errorf("the first re-scan announced %v, want %v", got, expect(tc.firstScan))
					}
					if got := f.rescan(); len(got) != 0 {
						t.Errorf("the second re-scan announced %v, want nothing", got)
					}
					wantOffered := want.ID != f.blocked && f.blocker != id && want.Status == "open"
					if offered, answered := f.offers(id); answered && id != f.blocker && offered != wantOffered {
						t.Errorf("offered as ready = %t, want %t", offered, wantOffered)
					}
					freed := id == f.blocker && want.Status == "closed"
					if offered, answered := f.offers(f.blocked); answered && offered != freed {
						t.Errorf("the blocked row is offered = %t, want %t", offered, freed)
					}
				})
			}
		}
	}
}

// Kills: an event that loses the blocker of its row, before any re-scan could
// repair it.
func TestOutsideEventKeepsTheBlockerOfItsRow(t *testing.T) {
	t.Parallel()
	title := "changed elsewhere"
	for _, backing := range outsideEventBackings {
		for _, confirmed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/confirmed=%t", backing.name, confirmed), func(t *testing.T) {
				t.Parallel()
				f := newOutsideEventFixture(t, backing.open)
				before, answeredBefore := f.offers(f.blocked)
				f.update(t, f.blocked, UpdateOpts{Title: &title})
				f.cache.ApplyOutsideEvent("bead.updated", f.payload(t, f.blocked, confirmed))
				f.cache.mu.RLock()
				deps, complete := f.cache.deps[f.blocked], f.cache.depsComplete
				f.cache.mu.RUnlock()
				if len(deps) != 1 || deps[0].DependsOnID != f.blocker {
					t.Errorf("cached edges = %+v, want the one to %s", deps, f.blocker)
				}
				if !complete {
					t.Error("the event marked the whole cache's edge set incomplete")
				}
				after, answered := f.offers(f.blocked)
				if before || after || answered != answeredBefore {
					t.Errorf("offered as ready = %t (answered %t), before the event %t (answered %t); want the same answer and no offer", after, answered, before, answeredBefore)
				}
			})
		}
	}
}

// The limits of an outside event whose edges changed. A payload that carries
// the edges applies the change at once. One without a dependencies key can't
// say it, so the cached edges stand until the next re-scan, which announces
// the row once: a row that lost its last edge is offered late, and one that
// gained an edge that the store's Get leaves out can be offered early.
func TestOutsideEventEdgeChanges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		row     func(f *outsideEventFixture) string
		change  func(f *outsideEventFixture) error
		blocked bool // after the change
	}{
		{"last edge removed", func(f *outsideEventFixture) string { return f.blocked }, func(f *outsideEventFixture) error {
			return f.backing.DepRemove(f.blocked, f.blocker)
		}, false},
		{"edge added", func(f *outsideEventFixture) string { return f.plain }, func(f *outsideEventFixture) error {
			return f.backing.DepAdd(f.plain, f.blocker, "blocks")
		}, true},
	} {
		for _, backing := range outsideEventBackings {
			for _, confirmed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/confirmed=%t", tc.name, backing.name, confirmed), func(t *testing.T) {
					t.Parallel()
					f := newOutsideEventFixture(t, backing.open)
					id := tc.row(f)
					if err := tc.change(f); err != nil {
						t.Fatal(err)
					}
					payload := f.payload(t, id, confirmed)
					var fields map[string]json.RawMessage
					if err := json.Unmarshal(payload, &fields); err != nil {
						t.Fatal(err)
					}
					_, says := fields["dependencies"]

					f.cache.ApplyOutsideEvent("bead.updated", payload)
					if got := f.taken(); len(got) != 0 {
						t.Errorf("applying the event announced %v", got)
					}
					wantBlocker := tc.blocked
					if !says {
						wantBlocker = !tc.blocked // the cached edges stand
					}
					f.cache.mu.RLock()
					held := depsBlockOn(f.cache.deps[id], f.blocker)
					f.cache.mu.RUnlock()
					if held != wantBlocker {
						t.Errorf("the cache holds the edge = %t, want %t (the payload has a dependencies key: %t)", held, wantBlocker, says)
					}
					if offered, answered := f.offers(id); answered && offered == wantBlocker {
						t.Errorf("offered as ready = %t with the cached edge = %t", offered, wantBlocker)
					}

					if got := f.rescan(); !slices.Equal(got, []string{"bead.updated " + id}) {
						t.Errorf("the first re-scan announced %v, want %s once", got, id)
					}
					if got := f.rescan(); len(got) != 0 {
						t.Errorf("the second re-scan announced %v, want nothing", got)
					}
					if offered, answered := f.offers(id); !answered || offered == tc.blocked {
						t.Errorf("after the re-scan offered as ready = %t (answered %t), want %t", offered, answered, !tc.blocked)
					}
				})
			}
		}
	}
}
