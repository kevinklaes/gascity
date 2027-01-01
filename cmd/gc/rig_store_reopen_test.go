package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	beadslib "github.com/steveyegge/beads"
	beadsbackend "github.com/steveyegge/beads/backend"
	bdhttp "github.com/steveyegge/beads/backend/http"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/splittest"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/storeref"
)

var (
	errRigRefused = errors.New("connection refused")
	errRigBusy    = errors.New("answered 503")
)

// rigHandle is one opened store of a rigServer.
type rigHandle struct {
	*faultStore
	server *rigServer
	closed int // guarded by server.mu
}

func (h *rigHandle) CloseStore() error {
	h.server.mu.Lock()
	defer h.server.mu.Unlock()
	h.closed++
	return nil
}

// rigServer is the server of one rig's store: what an open of it does.
type rigServer struct {
	data *beads.MemStore // what every handle reads and writes

	mu       sync.Mutex
	down     error         // what an open answers, nil when it works
	hangOpen chan struct{} // what the next open waits for
	hangRead chan struct{} // what the reads of the next opened store wait for
	opens    []time.Time   // when each open began
	handles  []*rigHandle
}

func (s *rigServer) open() (beads.Store, error) {
	s.mu.Lock()
	s.opens = append(s.opens, time.Now())
	hang := s.hangOpen
	s.hangOpen = nil
	s.mu.Unlock()
	if hang != nil {
		<-hang
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down != nil {
		return nil, s.down
	}
	handle := &rigHandle{faultStore: &faultStore{MemStore: s.data}, server: s}
	if hang := s.hangRead; hang != nil {
		s.hangRead = nil
		handle.fail(func() error { <-hang; return nil })
	}
	s.handles = append(s.handles, handle)
	return handle, nil
}

func (s *rigServer) set(down error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = down
}

// hang makes the next open, or the reads of the next opened store, wait until
// release is called. Call it in the bubble.
func (s *rigServer) hang(firstRead bool) (release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wait := make(chan struct{})
	if firstRead {
		s.hangRead = wait
	} else {
		s.hangOpen = wait
	}
	return func() { close(wait) }
}

func (s *rigServer) openCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.opens)
}

// reopenCity is a city whose rigs' stores are opened from rigServers.
type reopenCity struct {
	*faultCity
	ctx     context.Context
	stop    context.CancelFunc
	events  *events.Fake
	servers map[string]*rigServer
}

// newReopenCity lays the city out. Call it outside the bubble, and start in it.
func newReopenCity(t *testing.T, rigs ...string) *reopenCity {
	t.Helper()
	oldDelay := controllerStateStoreCloseDelay
	controllerStateStoreCloseDelay = 250 * time.Millisecond
	t.Cleanup(func() { controllerStateStoreCloseDelay = oldDelay })
	c := &reopenCity{faultCity: newFaultCity(t, time.Now, rigs...), servers: make(map[string]*rigServer)}
	for _, rig := range rigs {
		c.servers[rig] = &rigServer{data: beads.NewMemStoreFrom(0, []beads.Bead{{ID: rig[:2] + "-old", Title: "from before", Status: "open", Type: "task"}}, nil)}
	}
	controllerStateOpenRigStoreAtForCity = func(_ context.Context, opts beads.StoreOpenOptions) (beads.StoreOpenResult, error) {
		store, err := c.servers[filepath.Base(opts.ScopeRoot)].open()
		return beads.StoreOpenResult{Store: store}, err
	}
	return c
}

// start builds the controller state, as the start of a city does.
func (c *reopenCity) start() {
	c.ctx, c.stop = context.WithCancel(context.Background())
	c.events = events.NewFake()
	c.controllerState = newControllerState(c.ctx, c.cfg, c.sp, c.events, c.cityName, c.cityPath)
}

// run is a test of a started city in a bubble, which fails if a goroutine of
// the city is still there after its stop.
func (c *reopenCity) run(test func(t *testing.T)) {
	c.t.Helper()
	synctest.Test(c.t, func(t *testing.T) {
		c.start()
		defer c.stop()
		test(t)
	})
}

// pass lets time pass, and then everything settle.
func pass(d time.Duration) {
	<-time.After(d)
	synctest.Wait()
}

func (c *reopenCity) isFailed(rig string) bool {
	failed, _ := failedRigStore(c.currentRigStore(rig))
	return failed != nil
}

func (c *reopenCity) wantFailed(t *testing.T, rigs ...string) {
	t.Helper()
	for _, rig := range rigs {
		if !c.isFailed(rig) {
			t.Fatalf("the store of %s is open", rig)
		}
		if _, err := c.BeadStore(rig).Get(rig[:2] + "-old"); err == nil {
			t.Fatalf("a read of %s worked without its store", rig)
		}
	}
}

// handleInUse is the opened store under the cache in use for a rig, nil if that
// is an error or there is none.
func (c *reopenCity) handleInUse(rig string) *rigHandle {
	cache, ok := underlyingPolicyStoreForTest(c.currentRigStore(rig)).(*beads.CachingStore)
	if !ok {
		return nil
	}
	handle, _ := cache.Backing().(*rigHandle)
	return handle
}

// wantOneOpenHandle checks that every store that was opened is closed again,
// but for the one in use. Without one in use, all are.
func (c *reopenCity) wantOneOpenHandle(t *testing.T, rig string) {
	t.Helper()
	inUse := c.handleInUse(rig)
	server := c.servers[rig]
	server.mu.Lock()
	defer server.mu.Unlock()
	for i, handle := range server.handles {
		want := 1
		if handle == inUse {
			want = 0
		}
		if handle.closed != want {
			t.Errorf("store %d of %s was closed %d times, want %d", i+1, rig, handle.closed, want)
		}
	}
}

// wantWhole checks that a rig's store does all that one that opened at the
// start does.
func (c *reopenCity) wantWhole(t *testing.T, rig string) {
	t.Helper()
	old, data := rig[:2]+"-old", c.servers[rig].data
	store := c.BeadStore(rig)
	if got, err := store.Get(old); err != nil || got.Title != "from before" {
		t.Fatalf("read of %s = %+v, %v", rig, got, err)
	}
	before, err := c.events.LatestSeq()
	if err != nil {
		t.Fatal(err)
	}
	created, err := store.Create(beads.Bead{Title: "written"})
	if err != nil {
		t.Fatalf("write to %s: %v", rig, err)
	}
	if got, err := data.Get(created.ID); err != nil || got.Title != "written" {
		t.Fatalf("the server of %s has %+v, %v after a write", rig, got, err)
	}
	if list, err := c.events.List(events.Filter{Type: events.BeadCreated, Subject: created.ID, AfterSeq: before}); err != nil || len(list) != 1 {
		t.Fatalf("events of the write to %s = %+v, %v, want one", rig, list, err)
	}

	c.mu.RLock()
	receivers := c.beadEventStoresLocked(old)
	c.mu.RUnlock()
	if len(receivers) != 1 || !beads.SameStore(receivers[0], c.currentRigStore(rig)) {
		t.Fatalf("an event of %s goes to %d stores, want the one in use", rig, len(receivers))
	}

	cached := func() string {
		t.Helper()
		got, err := beads.HandlesFor(store).Cached.Get(old)
		if err != nil {
			t.Fatalf("cached read of %s: %v", rig, err)
		}
		return got.Title
	}
	handle := c.handleInUse(rig)
	reads := handle.readCount()
	if got := cached(); got != "from before" || handle.readCount() != reads {
		t.Fatalf("cached read of %s = %q with %d reads of the store", rig, got, handle.readCount()-reads)
	}
	// The periodic re-scan finds what another process changed.
	title := "from a scan"
	if err := data.Update(old, beads.UpdateOpts{Title: &title}); err != nil {
		t.Fatal(err)
	}
	pass(5 * time.Minute)
	if got := cached(); got != title {
		t.Fatalf("cached read of %s after a re-scan = %q", rig, got)
	}

	legs := c.Stores().Rigs()
	i := slices.IndexFunc(legs, func(leg storeref.RigWork) bool { return leg.Name == rig })
	if i < 0 || !beads.SameStore(legs[i].Work.Store, c.currentRigStore(rig)) {
		t.Fatalf("Stores() doesn't hand out the store in use for %s", rig)
	}
	c.wantOneOpenHandle(t, rig)
}

// TestRigStoreOpensAgainAfterTheStart: AC-1. No reload happens here.
func TestRigStoreOpensAgainAfterTheStart(t *testing.T) {
	c := newReopenCity(t, "orchard", "meadow")
	c.servers["orchard"].down, c.servers["meadow"].down = errRigRefused, errRigBusy
	c.run(func(t *testing.T) {
		c.wantFailed(t, "orchard", "meadow")
		pass(2 * time.Minute)
		c.wantFailed(t, "orchard", "meadow")
		c.servers["orchard"].set(nil)
		pass(rigReopenMaxPause)
		c.wantFailed(t, "meadow")
		c.wantWhole(t, "orchard")
		c.servers["meadow"].set(nil)
		pass(rigReopenMaxPause)
		c.wantWhole(t, "meadow")
	})
}

// TestRigStoreOpensAgainAfterAReload: AC-2. A reload rebuilds the stores while
// the server of a rig that worked is away.
func TestRigStoreOpensAgainAfterAReload(t *testing.T) {
	c := newReopenCity(t, "orchard")
	c.run(func(t *testing.T) {
		if c.isFailed("orchard") {
			t.Fatal("the store didn't open")
		}
		c.servers["orchard"].set(errRigBusy)
		c.reload()
		c.wantFailed(t, "orchard")
		pass(time.Minute)
		c.wantFailed(t, "orchard")
		c.servers["orchard"].set(nil)
		pass(rigReopenMaxPause)
		c.wantWhole(t, "orchard")
	})
}

// rigTransport is the network of the library test: what each request gets.
type rigTransport struct {
	mu     sync.Mutex
	answer func(*http.Request) (*http.Response, error)
}

func (r *rigTransport) set(answer func(*http.Request) (*http.Response, error)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.answer = answer
}

func (r *rigTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	answer := r.answer
	r.mu.Unlock()
	return answer(req)
}

// TestRigStoreOpensAgainThroughTheLibrary is AC-1 with the open that a city
// uses: the linked beads library and its http backend.
func TestRigStoreOpensAgainThroughTheLibrary(t *testing.T) {
	clearInheritedBeadsEnv(t)
	c := newReopenCity(t, "orchard")
	t.Setenv("GC_BEADS", "bd")
	t.Setenv(bdhttp.TokenEnv, "127.0.0.1=test-token")
	t.Setenv(bdhttp.TokenCommandEnv, "")
	for name, content := range map[string]string{
		"metadata.json":    `{"database":"dolt","backend":"http","dolt_database":"orchard","project_id":"proj-1"}`,
		"http_target.json": `{"url":"http://127.0.0.1:1","expect_project_id":"proj-1","api":"v0"}`,
	} {
		if err := os.WriteFile(filepath.Join(c.cityPath, "orchard", ".beads", name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	network := &rigTransport{}
	wasRegistered := beadsbackend.Deregister("http")
	bdhttp.Register(bdhttp.Options{HTTPClient: &http.Client{Transport: network}})
	t.Cleanup(func() {
		beadsbackend.Deregister("http")
		if wasRegistered {
			registerHTTPBackend()
		}
	})
	controllerStateOpenRigStoreAtForCity = beads.OpenStoreAtForCity

	answer := func(status int, contentType, body string) *http.Response {
		return &http.Response{
			StatusCode: status, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
			Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body)),
		}
	}
	cell := splittest.NewServedCell()
	cell.Add("or-old", "from before", beadslib.StatusOpen, "")
	network.set(func(*http.Request) (*http.Response, error) { return nil, errRigRefused })
	c.run(func(t *testing.T) {
		wantError := func(want string) {
			t.Helper()
			if _, err := c.BeadStore("orchard").Get("or-old"); err == nil || !c.isFailed("orchard") || !strings.Contains(err.Error(), want) {
				t.Fatalf("read without the store: %v, want %q", err, want)
			}
		}
		wantError(errRigRefused.Error())
		network.set(func(*http.Request) (*http.Response, error) {
			return answer(http.StatusServiceUnavailable, "application/problem+json", `{"status":503,"title":"Service Unavailable","code":"unavailable"}`), nil
		})
		pass(5 * time.Minute)
		wantError("") // The error of the start stays until the store opens.
		network.set(func(req *http.Request) (*http.Response, error) {
			// The cell has no settings. The open reads the prefix of the ids.
			key, isSetting := strings.CutPrefix(req.URL.Path, "/v0/beads/config/")
			if !isSetting {
				resp, err := cell.RoundTrip(req)
				if err != nil || req.URL.Path != "/v0/beads/context" {
					return resp, err
				}
				body, err := io.ReadAll(resp.Body)
				if err != nil {
					return nil, err
				}
				return answer(resp.StatusCode, resp.Header.Get("Content-Type"),
					strings.Replace(string(body), `"capabilities":[`, `"capabilities":["config.get",`, 1)), nil
			}
			return answer(http.StatusOK, "application/json", `{"key":"`+key+`","redacted":false,"value":"or"}`), nil
		})
		pass(rigReopenMaxPause)
		if c.isFailed("orchard") {
			t.Fatal("the store didn't open again")
		}
		store := c.BeadStore("orchard")
		if got, err := store.Get("or-old"); err != nil || got.Title != "from before" {
			t.Fatalf("read = %+v, %v", got, err)
		}
		cell.Add("or-next", "from another process", beadslib.StatusOpen, "")
		pass(5 * time.Minute)
		rows, err := beads.HandlesFor(store).Cached.List(beads.ListQuery{Status: "open"})
		if err != nil || len(rows) != 2 {
			t.Fatalf("cached list after a re-scan = %+v, %v, want two", rows, err)
		}
		if silence, silent := beads.SilenceOf(store); silent {
			t.Fatalf("the store is silent: %+v", silence)
		}
	})
}

func TestRigReopenPause(t *testing.T) {
	for try, want := range map[int]time.Duration{
		1: 5 * time.Second, 2: 10 * time.Second, 3: 20 * time.Second, 4: 40 * time.Second,
		5: 80 * time.Second, 6: 2 * time.Minute, 7: 2 * time.Minute, 1 << 30: 2 * time.Minute,
	} {
		for range 100 {
			if got := rigReopenPause(try); got > want || got < want-want/5 {
				t.Fatalf("pause before try %d = %v, want at most a fifth less than %v", try, got, want)
			}
		}
	}
}

// TestRigStoreReopenPauses: AC-3. The pauses are those of one retry, also over
// ordinary reloads, which keep the stores.
func TestRigStoreReopenPauses(t *testing.T) {
	c := newReopenCity(t, "orchard")
	server := c.servers["orchard"]
	server.down = errRigBusy
	c.run(func(t *testing.T) {
		for range 30 {
			failed := c.currentRigStore("orchard")
			pass(2 * time.Minute)
			if !c.updateFromRuntime(c.Config(), c.SessionProvider(), "") {
				t.Fatal("the reload was refused")
			}
			if !beads.SameStore(failed, c.currentRigStore("orchard")) {
				t.Fatal("an ordinary reload replaced the store")
			}
		}
		server.mu.Lock()
		defer server.mu.Unlock()
		if len(server.opens) < 30 {
			t.Fatalf("%d opens in an hour", len(server.opens))
		}
		for i := 1; i < len(server.opens); i++ {
			want := min(rigReopenFirstPause<<min(i-1, 10), rigReopenMaxPause)
			if got := server.opens[i].Sub(server.opens[i-1]); got > want || got < want-want/5 {
				t.Errorf("pause before try %d = %v, want about %v", i, got, want)
			}
		}
	})
}

// TestRigStoreReopenOneTryAtATime: AC-3. A rebuild during a try that hangs
// starts a new retry, which waits for that try.
func TestRigStoreReopenOneTryAtATime(t *testing.T) {
	c := newReopenCity(t, "orchard")
	server := c.servers["orchard"]
	server.down = errRigBusy
	c.run(func(t *testing.T) {
		release := server.hang(false)
		pass(rigReopenFirstPause)
		c.reload()
		opens := server.openCount()
		if opens != 3 {
			t.Fatalf("%d opens, want the start's, the try and the reload's", opens)
		}
		pass(time.Hour)
		if got := server.openCount(); got != opens {
			t.Fatalf("%d opens beside a try that hangs", got-opens)
		}
		server.set(nil)
		release()
		pass(time.Second)
		if got := server.openCount(); got != opens+1 {
			t.Fatalf("%d opens after the try ended, want one", got-opens)
		}
		c.wantWhole(t, "orchard")
	})
}

// TestHangingRigStoreHoldsNothingUp: AC-4.
func TestHangingRigStoreHoldsNothingUp(t *testing.T) {
	for name, firstRead := range map[string]bool{"open": false, "first read": true} {
		t.Run(name, func(t *testing.T) {
			c := newReopenCity(t, "orchard", "meadow")
			orchard, meadow := c.servers["orchard"], c.servers["meadow"]
			orchard.down, meadow.down = errRigBusy, errRigBusy
			c.run(func(t *testing.T) {
				if firstRead {
					orchard.set(nil)
				}
				release := orchard.hang(firstRead)
				pass(rigReopenFirstPause)
				if got := orchard.openCount(); got != 2 {
					t.Fatalf("%d opens of the store that hangs, want 2", got)
				}
				c.wantFailed(t, "orchard")
				orchard.set(errRigBusy)

				if got := len(c.BeadStores()); got != 3 {
					t.Fatalf("BeadStores() has %d stores, want 3", got)
				}
				if !c.updateFromRuntime(c.Config(), c.SessionProvider(), "") {
					t.Fatal("the reload was refused")
				}
				meadow.set(nil)
				pass(rigReopenMaxPause)
				c.wantWhole(t, "meadow")
				c.reload()
				c.wantFailed(t, "orchard")
				if c.isFailed("meadow") {
					t.Fatal("the reload didn't open the healthy store")
				}

				orchard.set(nil)
				release()
				pass(rigReopenMaxPause)
				c.wantWhole(t, "orchard")
			})
		})
	}
}

// TestRigStoreReopenEndsAndPauses: AC-5.
func TestRigStoreReopenEndsAndPauses(t *testing.T) {
	withoutOrchard := func(c *reopenCity) {
		next := *c.Config()
		next.Rigs = slices.DeleteFunc(slices.Clone(next.Rigs), func(rig config.Rig) bool { return rig.Name == "orchard" })
		c.update(&next, c.SessionProvider())
	}
	for _, event := range []struct {
		name   string
		happen func(c *reopenCity)
		resume func(c *reopenCity) // nil when the retry ends
		opens  int                 // by the event itself
	}{
		{name: "the city stops", happen: func(c *reopenCity) { c.stop() }},
		{name: "the rig is removed", happen: withoutOrchard},
		{name: "a reload opens the store", opens: 1, happen: func(c *reopenCity) { c.reload() }},
		{
			name:   "the rig is suspended",
			happen: func(c *reopenCity) { c.setSuspendedRigs(map[string]bool{"orchard": true}) },
			resume: func(c *reopenCity) { c.setSuspendedRigs(nil) },
		},
		{
			name:   "the city is quiescent",
			happen: func(c *reopenCity) { c.setBeadsQuiescent(true) },
			resume: func(c *reopenCity) { c.setBeadsQuiescent(false) },
		},
	} {
		for _, during := range []string{"a pause", "an open", "a first read"} {
			t.Run(event.name+" during "+during, func(t *testing.T) {
				c := newReopenCity(t, "orchard")
				server := c.servers["orchard"]
				server.down = errRigBusy
				c.run(func(t *testing.T) {
					release := func() {}
					if during != "a pause" {
						server.set(nil)
						release = server.hang(during == "a first read")
						pass(rigReopenFirstPause)
						if !c.storeWorkInFlight() {
							t.Error("a try isn't counted as store work")
						}
					}
					server.set(nil)
					opens := server.openCount() + event.opens
					event.happen(c)
					release()
					pass(time.Hour)
					if got := server.openCount(); got != opens {
						t.Fatalf("%d opens, want %d", got, opens)
					}
					if c.storeWorkInFlight() {
						t.Error("store work is left")
					}
					c.wantOneOpenHandle(t, "orchard")
					switch {
					case event.resume != nil:
						c.wantFailed(t, "orchard")
						event.resume(c)
						pass(rigReopenFirstPause)
						c.wantWhole(t, "orchard")
					case event.opens > 0:
						c.wantWhole(t, "orchard")
					default:
						if store := c.currentRigStore("orchard"); store != nil && !c.isFailed("orchard") {
							t.Fatal("a store was published that nobody wants")
						}
					}
				})
			})
		}
	}
}

// TestRigStoreReopenAndTheAlert: AC-6, with the supervisor's alerter.
func TestRigStoreReopenAndTheAlert(t *testing.T) {
	for _, test := range []struct {
		name string
		away time.Duration
		told bool
	}{
		{name: "42 minutes", away: 42 * time.Minute, told: true},
		{name: "3 minutes", away: 3 * time.Minute},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newAlertFixture(t, "orchard")
			server := &rigServer{data: beads.NewMemStore(), down: errRigBusy}
			controllerStateOpenRigStoreAtForCity = func(context.Context, beads.StoreOpenOptions) (beads.StoreOpenResult, error) {
				store, err := server.open()
				return beads.StoreOpenResult{Store: store}, err
			}
			c := &reopenCity{faultCity: f.city}
			c.run(func(t *testing.T) {
				f.run()
				f.ctx = c.ctx
				f.now = func() time.Time { return time.Now().UTC() }
				start := time.Now()
				checkFor := func(d time.Duration) {
					for end := time.Now().Add(d); time.Now().Before(end); {
						pass(10 * time.Second)
						f.check(f.ctx)
					}
				}
				silent := func() bool {
					_, silent := beads.SilenceOf(c.BeadStore("orchard"))
					return silent
				}
				checkFor(test.away)
				if !silent() {
					t.Fatal("the store isn't reported as silent before it opens")
				}
				server.set(nil)
				checkFor(10 * time.Minute)
				if c.isFailed("orchard") || silent() {
					t.Fatal("the store is still reported as silent")
				}
				if !test.told {
					f.wantLines()
					return
				}
				cache, _ := beads.As[beads.CacheStatsReporter](c.BeadStore("orchard"))
				server.mu.Lock()
				back := server.opens[len(server.opens)-1]
				server.mu.Unlock()
				if scanned := cache.Stats().LastScanOKAt; scanned.Before(back) {
					t.Fatalf("last scan at %v, before the open at %v", scanned, back)
				}
				f.wantDelivered(
					"gc: no answer since "+start.UTC().Format("15:04")+" from stores of city alpha: orchard. Last error: open rig store "+filepath.Join(c.cityPath, "orchard")+": answered 503.",
					"gc: stores of city alpha answer again since "+back.UTC().Format("15:04")+": orchard ("+back.Sub(start).Round(time.Second).String()+").",
				)
				pass(time.Second)
				var got []string
				for _, event := range f.events() {
					got = append(got, event.Type)
				}
				if want := []string{events.StoreDegraded, events.StoreRecovered}; !slices.Equal(got, want) {
					t.Fatalf("events = %q, want %q", got, want)
				}
			})
		})
	}
}

// TestRigStoreIsOpenedOnce: AC-7.
func TestRigStoreIsOpenedOnce(t *testing.T) {
	for name, test := range map[string]struct {
		transport string
		down      error
	}{
		"a failed open with off": {"off", errRigBusy},
		"a store that opened":    {"auto", nil},
	} {
		t.Run(name, func(t *testing.T) {
			c := newReopenCity(t, "orchard")
			c.cfg.Beads.NativeTransport = test.transport
			c.servers["orchard"].down = test.down
			c.run(func(t *testing.T) {
				pass(6 * time.Hour)
				if got := c.servers["orchard"].openCount(); got != 1 {
					t.Fatalf("%d opens, want 1", got)
				}
				if c.isFailed("orchard") != (test.down != nil) {
					t.Fatal("the store isn't what its open left")
				}
			})
		})
	}
}

// TestRigStoreReopenLog: AC-8.
func TestRigStoreReopenLog(t *testing.T) {
	c := newReopenCity(t, "orchard")
	c.servers["orchard"].down = errRigBusy
	var out bytes.Buffer // The log package serializes the writes.
	oldOut, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(&out)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(oldOut); log.SetFlags(oldFlags) })
	c.run(func(t *testing.T) {
		pass(20 * time.Minute)
		if got := c.servers["orchard"].openCount(); got < 10 {
			t.Fatalf("%d opens, want several", got)
		}
		c.servers["orchard"].set(nil)
		pass(rigReopenMaxPause)
	})
	var got []string
	for _, line := range strings.Split(out.String(), "\n") {
		if strings.HasPrefix(line, "api: ") {
			got = append(got, line)
		}
	}
	want := []string{
		`api: rig store "orchard": open rig store ` + filepath.Join(c.cityPath, "orchard") + `: answered 503; trying again in the background`,
		`api: rig store "orchard": open again`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("log:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// TestConvergenceFollowsAReopenedRigStore: the scope of a rig whose store was
// opened again gets that store, and the others stay as they are.
func TestConvergenceFollowsAReopenedRigStore(t *testing.T) {
	c := newReopenCity(t, "orchard", "meadow")
	c.servers["orchard"].down = errRigBusy
	c.run(func(t *testing.T) {
		cr := &CityRuntime{
			cityPath: c.cityPath, cityName: c.cityName, cfg: c.cfg, cs: c.controllerState,
			rec: events.Discard, sp: runtime.NewFake(), stdout: io.Discard, stderr: io.Discard,
			convergenceReqCh: make(chan convergenceRequest, 1),
		}
		cr.initConvergenceHandler()
		cr.convergenceStartupReconcile(c.ctx)
		before := cr.convScopes
		if scope := before["orchard"]; scope == nil || !scope.needsStartupReconcile {
			t.Fatalf("scope of a rig without its store = %+v, want one that isn't reconciled", scope)
		}

		c.servers["orchard"].set(nil)
		pass(rigReopenMaxPause)
		cr.convergenceTick(c.ctx)
		after := cr.convScopes
		scope := after["orchard"]
		if !beads.SameStore(scope.store, c.currentRigStore("orchard")) || c.isFailed("orchard") {
			t.Fatal("the scope doesn't have the new store")
		}
		if scope.needsStartupReconcile || scope.adapter.activeIndex == nil {
			t.Error("the tick didn't reconcile the new scope")
		}
		for _, rig := range []string{"", "meadow"} {
			if after[rig] == nil || after[rig] != before[rig] {
				t.Errorf("the scope of %q was replaced", rig)
			}
		}
		cr.convergenceTick(c.ctx)
		if cr.convScopes["orchard"] != scope {
			t.Error("a later tick replaced the scope again")
		}
	})
}
