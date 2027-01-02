package beads

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// The tests in this file apply events about a row that the cache doesn't hold
// and that the backing says is closed. Such an event installs no row: nothing
// keeps a closed row current, so an installed one would answer reads in place
// of every newer version in the backing until the next re-scan. The cache keeps
// a note in its place (unheldCloses). Most of these tests pin what an installed
// row did besides answering reads, which the event and its note do now.

// unheldCloseEventTypes are the events that used to install a closed row.
var unheldCloseEventTypes = []string{"bead.created", "bead.updated", "bead.closed"}

// eventEntryPoints are the ways an event reaches a cache.
var eventEntryPoints = []struct {
	name  string
	apply func(c *CachingStore, eventType string, payload json.RawMessage)
}{
	{"ApplyEvent", (*CachingStore).ApplyEvent},
	{"ApplyEventSnapshot", (*CachingStore).ApplyEventSnapshot},
	{"ApplyOutsideEvent", (*CachingStore).ApplyOutsideEvent},
	{"ApplyResidentEventSnapshot", (*CachingStore).ApplyResidentEventSnapshot},
}

func primedCache(t *testing.T, backing Store) *CachingStore {
	t.Helper()
	cache := NewCachingStoreForTest(backing, nil)
	if err := cache.Prime(context.Background()); err != nil {
		t.Fatalf("Prime: %v", err)
	}
	return cache
}

// backingPayload encodes the backing's current row as an event payload.
func backingPayload(t *testing.T, backing Store, id string) json.RawMessage {
	t.Helper()
	row, err := backing.Get(id)
	if err != nil {
		t.Fatalf("backing Get: %v", err)
	}
	return eventPayload(t, row)
}

func mustCreateIn(t *testing.T, store Store, b Bead) Bead {
	t.Helper()
	created, err := store.Create(b)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return created
}

func mustDo(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func hasUnheldCloseNote(cache *CachingStore, id string) bool {
	cache.mu.RLock()
	defer cache.mu.RUnlock()
	_, noted := cache.unheldCloses[id]
	return noted
}

// Kills: an applied event leaving a closed row in the cache that then hides
// what another cache over the same backing writes. The first cache creates and
// closes a record in one transaction and finishes it afterwards, as a store
// that was replaced in between does; the second one learns of the record only
// through its bead.closed.
func TestUnheldCloseEventDoesNotHideLaterWrites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		event bool
	}{
		{"close event applied", true},
		{"no event", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			backing := NewMemStore()
			var closed json.RawMessage
			replaced := NewCachingStoreForTest(backing, func(eventType, _ string, payload json.RawMessage) {
				if eventType == "bead.closed" {
					closed = payload
				}
			})
			if err := replaced.Prime(ctx); err != nil {
				t.Fatalf("Prime: %v", err)
			}
			var id string
			if err := replaced.Tx("record a request", func(tx Tx) error {
				b, err := tx.Create(Bead{Type: "task", Title: "record", Metadata: StringMap{"kind": "request", "state": "in_flight"}})
				if err != nil {
					return err
				}
				id = b.ID
				return tx.Close(id)
			}); err != nil {
				t.Fatalf("Tx: %v", err)
			}
			if closed == nil {
				t.Fatal("the transaction announced no bead.closed; the case needs its payload")
			}

			current := NewCachingStoreForTest(backing, nil)
			if err := current.Prime(ctx); err != nil {
				t.Fatalf("Prime: %v", err)
			}
			if tc.event {
				current.ApplyEventSnapshot("bead.closed", closed)
			}
			if err := replaced.SetMetadataBatch(id, map[string]string{"state": "succeeded"}); err != nil {
				t.Fatalf("SetMetadataBatch: %v", err)
			}

			rows, err := current.List(ListQuery{Metadata: map[string]string{"kind": "request"}, IncludeClosed: true})
			if err != nil || len(rows) != 1 {
				t.Errorf("List = %d rows, %v; want the record", len(rows), err)
			} else if got := rows[0].Metadata["state"]; got != "succeeded" {
				t.Errorf("List says state=%s, want the backing's succeeded", got)
			}
			row, err := current.Get(id)
			if err != nil {
				t.Errorf("Get: %v", err)
			} else if got := row.Metadata["state"]; got != "succeeded" {
				t.Errorf("Get says state=%s, want the backing's succeeded", got)
			}
		})
	}
}

// Kills: an event type or entry point that still installs the closed row, and a
// decision taken from the payload's status: whatever the payload says, a row
// the backing says is open is installed, and one it says is closed isn't.
func TestUnheldCloseEventInstallsNoRow(t *testing.T) {
	t.Parallel()
	for _, eventType := range unheldCloseEventTypes {
		for _, entry := range eventEntryPoints {
			for _, status := range []string{"closed", "open"} {
				t.Run(strings.Join([]string{eventType, entry.name, "backing " + status}, "/"), func(t *testing.T) {
					t.Parallel()
					backing := NewMemStore()
					cache := primedCache(t, backing)
					row := mustCreateIn(t, backing, Bead{Title: "elsewhere", Type: "task"})
					payloadStatus := "closed"
					if status == "closed" {
						mustDo(t, "Close", backing.Close(row.ID))
						payloadStatus = "open"
					}
					payloadRow := row
					payloadRow.Status = payloadStatus
					entry.apply(cache, eventType, eventPayload(t, payloadRow))

					got, held, dirty := cachedRowState(cache, row.ID)
					if held != (status == "open") || dirty {
						t.Errorf("held = %t, dirty = %t; want the row held only if the backing says it is open, and no mark", held, dirty)
					}
					if held && got.Status != "open" {
						t.Errorf("cached status = %s, want the backing's open", got.Status)
					}
					if read, err := cache.Get(row.ID); err != nil || read.Status != status {
						t.Errorf("Get = %s, %v; want %s", read.Status, err, status)
					}
				})
			}
		}
	}
}

// Kills: an event that no longer fences out reads that began before it. Each
// scan or read has the row open when the row closes and its event is applied;
// none of them may then leave it cached as open and clean.
func TestUnheldCloseEventFencesOlderReads(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		onGet bool // the event lands in the point read, not in the listing
		read  func(t *testing.T, cache *CachingStore, id string)
	}{
		{name: "prime", read: func(t *testing.T, cache *CachingStore, _ string) { runPrimeForTest(t, cache, "prime") }},
		{name: "prime_active", read: func(t *testing.T, cache *CachingStore, _ string) { runPrimeForTest(t, cache, "prime_active") }},
		{name: "reconcile", read: func(_ *testing.T, cache *CachingStore, _ string) { cache.ReconcileNowForTest() }},
		{name: "live_list", read: func(t *testing.T, cache *CachingStore, _ string) {
			_, err := cache.List(ListQuery{Live: true, Status: "open"})
			mustDo(t, "List", err)
		}},
		{name: "refresh_row", onGet: true, read: func(t *testing.T, cache *CachingStore, id string) {
			if _, err := cache.RefreshRow(id); !errors.Is(err, ErrRowRefreshFenced) {
				t.Errorf("RefreshRow err = %v, want ErrRowRefreshFenced", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			backing := &casBackingStore{Store: NewMemStore()}
			cache := primedCache(t, backing)
			row := mustCreateIn(t, backing, Bead{Title: "elsewhere", Type: "task"})
			ran := false
			closeElsewhere := func() {
				ran = true
				mustDo(t, "Close", backing.Close(row.ID))
				cache.ApplyOutsideEvent("bead.closed", backingPayload(t, backing.Store, row.ID))
			}
			if tc.onGet {
				backing.onGetOnce = closeElsewhere
			} else {
				backing.onListOnce = closeElsewhere
			}
			tc.read(t, cache, row.ID)
			if !ran {
				t.Fatal("the close hook did not run; the race is vacuous")
			}
			assertNotServedStale(t, cache, row.ID, "closed", "")
			if rows, _ := cache.CachedList(ListQuery{Status: "open"}); containsBead(rows, row.ID) {
				t.Error("the cached list offers the closed row as open")
			}
			rows, err := cache.Ready()
			if err != nil || containsBead(rows, row.ID) {
				t.Errorf("Ready = %v, %v; want no closed row", rows, err)
			}
		})
	}
}

// Kills: a dependent that stays blocked in the cache after its blocker, which
// the cache doesn't hold, closed.
func TestUnheldCloseEventFreesDependents(t *testing.T) {
	t.Parallel()
	for _, bk := range coverageBackings {
		for _, eventType := range unheldCloseEventTypes {
			t.Run(bk.name+"/"+eventType, func(t *testing.T) {
				t.Parallel()
				backing := bk.open(t)
				waiting := mustCreateIn(t, backing, Bead{Title: "waiting", Type: "task"})
				blocker := mustCreateIn(t, backing, Bead{Title: "blocker", Type: "task"})
				mustDo(t, "DepAdd", backing.DepAdd(waiting.ID, blocker.ID, "blocks"))
				cache := primedCache(t, backing)
				// The waiting row keeps its verdict while the blocker's row goes.
				cache.mu.Lock()
				cache.evictLocked(blocker.ID)
				verdict := cache.beads[waiting.ID].IsBlocked
				cache.mu.Unlock()
				if verdict == nil || !*verdict {
					t.Fatalf("the waiting row's verdict is %v before the event, want blocked", verdict)
				}

				mustDo(t, "Close", backing.Close(blocker.ID))
				cache.ApplyOutsideEvent(eventType, backingPayload(t, backing, blocker.ID))

				if row, _, _ := cachedRowState(cache, waiting.ID); row.IsBlocked != nil && *row.IsBlocked {
					t.Error("the waiting row keeps its old blocked verdict")
				}
				if rows, err := cache.Ready(); err != nil || !containsBead(rows, waiting.ID) {
					t.Errorf("Ready = %v, %v; want the freed row", rows, err)
				}
				if rows, ok := cache.CachedReady(); ok && !containsBead(rows, waiting.ID) {
					t.Error("CachedReady answers without the freed row")
				}
			})
		}
	}
}

// Kills: a close announced again, or not at all, because the cache holds no row
// for it. For every action that may announce the close of a row an event showed
// closed, the number of bead.closed is the one from when the event installed the
// row. The expected numbers were recorded with that code.
func TestUnheldCloseEventAnnouncesAsAHeldCloseDid(t *testing.T) {
	t.Parallel()
	closed := "closed"
	refresh := func(opts RowRefreshOptions) func(*CachingStore, string, int64) error {
		return func(c *CachingStore, id string, _ int64) error {
			_, err := c.RefreshRowReport(id, opts)
			return err
		}
	}
	feed := refresh(feedRefreshOpts)
	// counts are one digit per entry point (ApplyEvent, ApplyEventSnapshot,
	// ApplyOutsideEvent) for bead.created, bead.updated and bead.closed.
	const eventAnnounces = "111 101 000"
	for _, tc := range []struct {
		name string
		act  func(c *CachingStore, id string, revision int64) error
		// same applies when the row is as the event showed it, edited when
		// another process wrote it in between.
		same, edited string
	}{
		{"refresh", feed, eventAnnounces, eventAnnounces},
		{"refresh, seen open", refresh(RowRefreshOptions{SeenOpen: true, YieldToLocalWrites: true}), eventAnnounces, "111 111 111"},
		{"Close", func(c *CachingStore, id string, _ int64) error { return c.Close(id) }, eventAnnounces, eventAnnounces},
		{"CloseAll", func(c *CachingStore, id string, _ int64) error {
			_, err := c.CloseAll([]string{id}, nil)
			return err
		}, "000 000 000", "000 000 000"},
		{"closing Update", func(c *CachingStore, id string, _ int64) error {
			return c.Update(id, UpdateOpts{Status: &closed})
		}, eventAnnounces, eventAnnounces},
		{"CloseIfMatch", func(c *CachingStore, id string, revision int64) error {
			return c.CloseIfMatch(id, revision)
		}, eventAnnounces, eventAnnounces},
		{"closing UpdateIfMatch", func(c *CachingStore, id string, revision int64) error {
			return c.UpdateIfMatch(id, revision, UpdateOpts{Status: &closed})
		}, eventAnnounces, eventAnnounces},
		{"SetMetadata, refresh", func(c *CachingStore, id string, revision int64) error {
			return errors.Join(c.SetMetadata(id, "a", "b"), feed(c, id, revision))
		}, eventAnnounces, eventAnnounces},
		{"UpdateIfMatch, refresh", func(c *CachingStore, id string, revision int64) error {
			return errors.Join(c.UpdateIfMatch(id, revision, UpdateOpts{Metadata: map[string]string{"a": "b"}}), feed(c, id, revision))
		}, eventAnnounces, eventAnnounces},
	} {
		for _, edited := range []bool{false, true} {
			want, state := tc.same, "same row"
			if edited {
				want, state = tc.edited, "edited row"
			}
			t.Run(tc.name+"/"+state, func(t *testing.T) {
				t.Parallel()
				got := announcedPerEvent(func(eventType string, apply func(*CachingStore, string, json.RawMessage)) int {
					backing := &casBackingStore{Store: NewMemStore()}
					cache, rec := newReportCacheForTest(t, backing)
					id := outOfBandClosedRow(t, backing, "").ID
					apply(cache, eventType, backingPayload(t, backing, id))
					if edited {
						mustSetBacking(t, backing, id)
					}
					row, err := backing.Get(id)
					mustDo(t, "backing Get", err)
					mustDo(t, tc.name, tc.act(cache, id, row.Revision))
					return closedCount(rec.take(), id)
				})
				if got != want {
					t.Errorf("bead.closed counts = %s, want %s", got, want)
				}
			})
		}
	}
}

// announcedPerEvent runs count for each event type and for the three entry
// points that treat a close differently, and writes one digit for each.
func announcedPerEvent(count func(eventType string, apply func(*CachingStore, string, json.RawMessage)) int) string {
	groups := make([]string, 0, len(unheldCloseEventTypes))
	for _, eventType := range unheldCloseEventTypes {
		var group strings.Builder
		for _, entry := range eventEntryPoints[:3] {
			group.WriteByte(byte('0' + count(eventType, entry.apply)))
		}
		groups = append(groups, group.String())
	}
	return strings.Join(groups, " ")
}

// lostAnswerCloseStore runs afterClose once a Close has committed, and then
// reports an error for it if loseAnswer is set.
type lostAnswerCloseStore struct {
	*casBackingStore
	afterClose func()
	loseAnswer bool
}

func (s *lostAnswerCloseStore) Close(id string) error {
	err := s.casBackingStore.Close(id)
	if hook := s.afterClose; hook != nil {
		s.afterClose = nil
		hook()
	}
	if err == nil && s.loseAnswer {
		return errors.New("connection lost after the close")
	}
	return err
}

// Kills: a close announced twice, or never, when the event of a row the cache
// doesn't hold arrives while a closing write of its own is in flight. The write
// announces nothing when its answer is lost or its refresh fails, so a close
// that the event didn't announce has to go out with the event. The expected
// numbers were recorded when the event installed the row.
func TestUnheldCloseEventDuringOwnClose(t *testing.T) {
	t.Parallel()
	closed := "closed"
	const eventAnnounces = "111 101 000"
	for _, tc := range []struct {
		name string
		want string
		act  func(cache *CachingStore, backing *lostAnswerCloseStore, id string, event func()) error
	}{
		{"Close", eventAnnounces, func(cache *CachingStore, backing *lostAnswerCloseStore, id string, event func()) error {
			backing.onGetOnce = event
			return cache.Close(id)
		}},
		// The re-scan drops the note before the write claims its close.
		{"Close, re-scanned", "111 111 000", func(cache *CachingStore, backing *lostAnswerCloseStore, id string, event func()) error {
			backing.onGetOnce = func() {
				event()
				cache.ReconcileNowForTest()
			}
			return cache.Close(id)
		}},
		{"closing Update", eventAnnounces, func(cache *CachingStore, backing *lostAnswerCloseStore, id string, event func()) error {
			backing.onGetOnce = event
			return cache.Update(id, UpdateOpts{Status: &closed})
		}},
		{"Close, refresh fails", eventAnnounces, func(cache *CachingStore, backing *lostAnswerCloseStore, id string, event func()) error {
			backing.afterClose = func() {
				event()
				backing.failNextGet = true
			}
			return cache.Close(id)
		}},
		{"Close, answer lost", eventAnnounces, func(cache *CachingStore, backing *lostAnswerCloseStore, id string, event func()) error {
			backing.afterClose, backing.loseAnswer = event, true
			if err := cache.Close(id); err == nil {
				return errors.New("the close reported success")
			}
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := announcedPerEvent(func(eventType string, apply func(*CachingStore, string, json.RawMessage)) int {
				backing := &lostAnswerCloseStore{casBackingStore: &casBackingStore{Store: NewMemStore()}}
				cache, rec := newReportCacheForTest(t, backing)
				id := mustCreateIn(t, backing, Bead{Title: "elsewhere"}).ID
				ran := false
				mustDo(t, tc.name, tc.act(cache, backing, id, func() {
					ran = true
					apply(cache, eventType, backingPayload(t, backing.Store, id))
				}))
				if !ran {
					t.Fatal("the event was not applied; the race is vacuous")
				}
				n := closedCount(rec.take(), id)
				_, err := cache.RefreshRowReport(id, feedRefreshOpts)
				mustDo(t, "RefreshRowReport", err)
				if late := closedCount(rec.take(), id); late != 0 {
					t.Errorf("%s: a later refresh announced the close %d more times, want none", eventType, late)
				}
				return n
			})
			if got != tc.want {
				t.Errorf("bead.closed counts = %s, want %s", got, tc.want)
			}
		})
	}
}

// Kills: the note of an announced close swallowing the next one. Once this
// cache reopened the row, its close is a new one and is announced, also when
// the reopen installed no row.
func TestUnheldCloseEventThenOwnReopenAndClose(t *testing.T) {
	t.Parallel()
	open := "open"
	for _, tc := range []struct {
		name   string
		reopen func(cache *CachingStore, backing *casBackingStore, id string, revision int64) error
	}{
		{"Reopen", func(cache *CachingStore, _ *casBackingStore, id string, _ int64) error {
			return cache.Reopen(id)
		}},
		{"UpdateIfMatch whose refetch fails", func(cache *CachingStore, backing *casBackingStore, id string, revision int64) error {
			backing.failNextGet = true
			return cache.UpdateIfMatch(id, revision, UpdateOpts{Status: &open})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := announcedPerEvent(func(eventType string, apply func(*CachingStore, string, json.RawMessage)) int {
				backing := &casBackingStore{Store: NewMemStore()}
				cache, rec := newReportCacheForTest(t, backing)
				id := outOfBandClosedRow(t, backing, "").ID
				apply(cache, eventType, backingPayload(t, backing, id))
				row, err := backing.Get(id)
				mustDo(t, "backing Get", err)
				mustDo(t, tc.name, tc.reopen(cache, backing, id, row.Revision))
				rec.take()
				mustDo(t, "Close", cache.Close(id))
				return closedCount(rec.take(), id)
			})
			if want := "111 111 111"; got != want {
				t.Errorf("bead.closed counts = %s, want %s", got, want)
			}
		})
	}
}

// Kills: a dirty mark that an applied close leaves behind, which makes strict
// cache reads decline for the whole store; and one that it clears although a
// read it can't be ordered against set it.
func TestUnheldCloseEventSettlesOnlyAnOlderMark(t *testing.T) {
	t.Parallel()
	for _, eventType := range unheldCloseEventTypes {
		t.Run(eventType, func(t *testing.T) {
			t.Parallel()
			backing := NewMemStore()
			cache := primedCache(t, backing)
			open := mustCreateIn(t, backing, Bead{Title: "elsewhere", Type: "task"})
			mark := func() {
				cache.mu.Lock()
				defer cache.mu.Unlock()
				cache.settleUnorderedReadLocked(open.ID, open, true)
			}
			mark()
			if _, _, dirty := cachedRowState(cache, open.ID); !dirty {
				t.Fatal("the unordered read left no mark; the case needs one")
			}
			mustDo(t, "Close", backing.Close(open.ID))
			payload := backingPayload(t, backing, open.ID)

			cache.ApplyOutsideEvent(eventType, payload)
			if _, held, dirty := cachedRowState(cache, open.ID); held || dirty {
				t.Errorf("after the event held = %t, dirty = %t; want neither", held, dirty)
			}
			if _, ok := cache.CachedList(ListQuery{Status: "open"}); !ok {
				t.Error("the cached list declines after the event")
			}

			cache.applyEventBeforeCommitForTest = mark
			cache.ApplyOutsideEvent(eventType, payload)
			if _, _, dirty := cachedRowState(cache, open.ID); !dirty {
				t.Error("the event cleared the mark of a read that landed after its own")
			}
			if got, err := cache.Get(open.ID); err != nil || got.Status != "closed" {
				t.Errorf("Get = %s, %v; want closed", got.Status, err)
			}
		})
	}
}

// Kills: a close event bringing back a row this cache deleted, and a deletion
// fence hiding a row that the backing does have.
func TestUnheldCloseEventAndDeletedRows(t *testing.T) {
	t.Parallel()
	for _, eventType := range unheldCloseEventTypes {
		for _, during := range []bool{false, true} {
			name := "deleted before the event"
			if during {
				name = "deleted while the event reads"
			}
			t.Run(eventType+"/"+name, func(t *testing.T) {
				t.Parallel()
				backing := NewMemStore()
				cache := primedCache(t, backing)
				id := outOfBandClosedRow(t, backing, "").ID
				payload := backingPayload(t, backing, id)
				remove := func() { mustDo(t, "Delete", cache.Delete(id)) }
				if during {
					cache.applyEventBeforeCommitForTest = remove
				} else {
					remove()
				}
				cache.ApplyOutsideEvent(eventType, payload)
				if _, err := cache.Get(id); !errors.Is(err, ErrNotFound) {
					t.Errorf("Get err = %v, want ErrNotFound", err)
				}
				if hasUnheldCloseNote(cache, id) {
					t.Error("the event left a note for a deleted row")
				}
			})
		}
		t.Run(eventType+"/the backing still has the row", func(t *testing.T) {
			t.Parallel()
			backing := NewMemStore()
			cache := primedCache(t, backing)
			id := outOfBandClosedRow(t, backing, "").ID
			payload := backingPayload(t, backing, id)
			cache.ApplyOutsideEvent("bead.deleted", payload)
			if _, err := cache.Get(id); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Get after bead.deleted = %v, want ErrNotFound", err)
			}
			cache.ApplyOutsideEvent(eventType, payload)
			if got, err := cache.Get(id); err != nil || got.Status != "closed" {
				t.Errorf("Get = %s, %v; want the backing's closed row", got.Status, err)
			}
		})
	}
}

// Kills: a close of an unheld row that costs the cache its dependency coverage,
// and a reopen of that row then offered as ready behind its open blocker. The
// second part needs the coverage given up when a backing's rows leave out
// their edges, because the reopened row comes back without them.
func TestUnheldCloseEventKeepsDependencyCoverage(t *testing.T) {
	t.Parallel()
	for _, bk := range coverageBackings {
		for _, eventType := range unheldCloseEventTypes {
			for _, entry := range eventEntryPoints[:3] {
				for _, reopen := range []string{"event", "Update"} {
					t.Run(strings.Join([]string{bk.name, eventType, entry.name, "reopened by " + reopen}, "/"), func(t *testing.T) {
						t.Parallel()
						backing := bk.open(t)
						row := mustCreateIn(t, backing, Bead{Title: "blocked", Type: "task"})
						blocker := mustCreateIn(t, backing, Bead{Title: "blocker", Type: "task"})
						mustDo(t, "DepAdd", backing.DepAdd(row.ID, blocker.ID, "blocks"))
						mustDo(t, "Close", backing.Close(row.ID))
						cache := primedCache(t, backing)
						var problems []string
						cache.problemf = func(msg string) { problems = append(problems, msg) }

						entry.apply(cache, eventType, backingPayload(t, backing, row.ID))
						cache.mu.RLock()
						complete, deps := cache.depsComplete, cache.deps[row.ID]
						cache.mu.RUnlock()
						if !complete || len(problems) != 0 {
							t.Errorf("coverage complete = %t, logged %q; want it kept and nothing logged", complete, problems)
						}
						if len(deps) != 0 {
							t.Errorf("the cache keeps the edges %v of a row it doesn't hold", deps)
						}

						open := "open"
						if reopen == "event" {
							mustDo(t, "Reopen", backing.Reopen(row.ID))
							entry.apply(cache, "bead.updated", backingPayload(t, backing, row.ID))
						} else {
							mustDo(t, "Update", cache.Update(row.ID, UpdateOpts{Status: &open}))
						}
						if got, held, _ := cachedRowState(cache, row.ID); !held || got.Status != "open" {
							t.Fatalf("held = %t, status %q after the reopen; the case needs the open row cached", held, got.Status)
						}
						if rows, err := cache.Ready(); err != nil || containsBead(rows, row.ID) {
							t.Errorf("Ready = %v, %v; want the blocked row withheld", rows, err)
						}
						if rows, _ := cache.CachedReady(); containsBead(rows, row.ID) {
							t.Error("CachedReady offers the blocked row")
						}
					})
				}
			}
		}
	}
}

// Kills: a live list that overlaps the event losing the closed row, since the
// cache holds no row to answer with. What the list read answers, uninstalled.
func TestUnheldCloseEventDuringALiveList(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		query  func(parentID string) ListQuery
		listed string // the row's status when the list reads it
		want   bool
	}{
		{"closed rows included", func(string) ListQuery {
			return ListQuery{Live: true, AllowScan: true, IncludeClosed: true}
		}, "closed", true},
		{"children", func(parentID string) ListQuery {
			return ListQuery{ParentID: parentID, IncludeClosed: true}
		}, "closed", true},
		{"listed before the close", func(string) ListQuery {
			return ListQuery{Live: true, AllowScan: true, IncludeClosed: true}
		}, "open", true},
		{"open rows only", func(string) ListQuery {
			return ListQuery{Live: true, Status: "open"}
		}, "open", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			backing := &casBackingStore{Store: NewMemStore()}
			cache := primedCache(t, backing)
			parent := mustCreateCached(t, cache)
			row := mustCreateIn(t, backing, Bead{Title: "elsewhere", ParentID: parent.ID})
			if tc.listed == "closed" {
				mustDo(t, "Close", backing.Close(row.ID))
			}
			ran := false
			backing.onListOnce = func() {
				ran = true
				if tc.listed == "open" {
					mustDo(t, "Close", backing.Close(row.ID))
				}
				cache.ApplyOutsideEvent("bead.closed", backingPayload(t, backing.Store, row.ID))
			}
			rows, err := cache.List(tc.query(parent.ID))
			mustDo(t, "List", err)
			if !ran {
				t.Fatal("the event was not applied; the race is vacuous")
			}
			if got := containsBead(rows, row.ID); got != tc.want {
				t.Errorf("the list has the row = %t, want %t", got, tc.want)
			}
			if _, held, _ := cachedRowState(cache, row.ID); held {
				t.Error("the list installed the row it read before the event")
			}
		})
	}
}

// Kills: notes that pile up, or that outlive what a held closed row would have.
func TestUnheldCloseNoteIsDropped(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		drop func(t *testing.T, cache *CachingStore, backing Store, id string)
	}{
		{"re-scan", func(_ *testing.T, cache *CachingStore, _ Store, _ string) { cache.ReconcileNowForTest() }},
		{"full prime", func(t *testing.T, cache *CachingStore, _ Store, _ string) { runPrimeForTest(t, cache, "prime") }},
		{"own delete", func(t *testing.T, cache *CachingStore, _ Store, id string) { mustDo(t, "Delete", cache.Delete(id)) }},
		{"bead.deleted", func(t *testing.T, cache *CachingStore, backing Store, id string) {
			payload := backingPayload(t, backing, id)
			mustDo(t, "Delete", backing.Delete(id))
			cache.ApplyOutsideEvent("bead.deleted", payload)
		}},
		{"install", func(t *testing.T, cache *CachingStore, _ Store, id string) {
			_, err := cache.RefreshRow(id)
			mustDo(t, "RefreshRow", err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			backing := NewMemStore()
			cache := primedCache(t, backing)
			id := outOfBandClosedRow(t, backing, "").ID
			cache.ApplyOutsideEvent("bead.closed", backingPayload(t, backing, id))
			if !hasUnheldCloseNote(cache, id) {
				t.Fatal("the event left no note; the case needs one")
			}
			tc.drop(t, cache, backing, id)
			if hasUnheldCloseNote(cache, id) {
				t.Error("the note is still there")
			}
		})
	}
}

// Kills: an event that read the row open, and is overtaken by the row's close
// and the close's event, installing the row as open and clean. The same read
// may not hide a row that really reopened after that.
func TestUnheldCloseEventOvertakesAnOlderOpenRead(t *testing.T) {
	t.Parallel()
	for _, first := range []string{"bead.created", "bead.updated"} {
		for _, want := range []string{"closed", "open"} {
			t.Run(first+"/backing "+want, func(t *testing.T) {
				t.Parallel()
				backing := NewMemStore()
				cache := primedCache(t, backing)
				row := mustCreateIn(t, backing, Bead{Title: "elsewhere", Type: "task"})
				openPayload := backingPayload(t, backing, row.ID)
				cache.applyEventBeforeCommitForTest = func() {
					cache.applyEventBeforeCommitForTest = nil
					mustDo(t, "Close", backing.Close(row.ID))
					cache.ApplyOutsideEvent("bead.closed", backingPayload(t, backing, row.ID))
					if want == "open" {
						mustDo(t, "Reopen", backing.Reopen(row.ID))
					}
				}
				cache.ApplyOutsideEvent(first, openPayload)

				if rows, ok := cache.CachedList(ListQuery{Status: "open"}); ok && containsBead(rows, row.ID) != (want == "open") {
					t.Errorf("the cached list answers with the row = %t, but the backing's row is %s", want != "open", want)
				}
				rows, err := cache.Ready()
				if err != nil || containsBead(rows, row.ID) != (want == "open") {
					t.Errorf("Ready = %v, %v, but the backing's row is %s", rows, err, want)
				}
				if got, err := cache.Get(row.ID); err != nil || got.Status != want {
					t.Errorf("Get = %s, %v; want %s", got.Status, err, want)
				}
				rows, err = cache.List(ListQuery{Status: "open"})
				if err != nil || containsBead(rows, row.ID) != (want == "open") {
					t.Errorf("List of open rows = %v, %v, but the backing's row is %s", rows, err, want)
				}
			})
		}
	}
}
