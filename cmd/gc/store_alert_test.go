//go:build !windows

package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/supervisor"
)

// alertFixture is an alerter for one city whose stores never answer or always
// do, as the test says. No process is started for it.
type alertFixture struct {
	*storeAlerter
	t      *testing.T
	ctx    context.Context
	city   string
	sp     *runtime.Fake
	log    *syncBuffer
	offset atomic.Int64
}

const alertSession = "lead"

func newAlertFixture(t *testing.T) *alertFixture {
	t.Helper()
	city, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(city, ".gc"), 0o755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	f := &alertFixture{t: t, ctx: ctx, city: city, sp: runtime.NewFake(), log: newSyncBuffer()}
	f.storeAlerter = newStoreAlerter(enableStoreWatch(t), f.log)
	f.now = func() time.Time { return time.Now().Add(time.Duration(f.offset.Load())) }
	f.retryInterval = 20 * time.Millisecond
	f.cities = func() []storeAlertCity { return []storeAlertCity{{name: "alpha", path: city}} }
	f.recipient = func(string) (runtime.Provider, string, error) { return f.sp, alertSession, nil }
	f.record = func(city storeAlertCity, eventType string, payload events.BeadsStoreSilencePayload) {
		recordStoreSilenceEvent(city, eventType, payload, f.log)
	}
	f.startSession()
	return f
}

func (f *alertFixture) startSession() {
	f.t.Helper()
	if err := f.sp.Start(f.ctx, alertSession, runtime.Config{}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *alertFixture) pass(d time.Duration) { f.offset.Add(int64(d)) }

// call reports one call to a store, through the part that doesn't start trials.
func (f *alertFixture) call(rig string, answered bool) {
	environ := []string{"GC_CITY_PATH=" + f.city, "GC_RIG=" + rig, "BEADS_DIR=" + filepath.Join(f.city, rig, ".beads")}
	ctx, cancel := context.WithTimeout(context.Background(), -time.Second)
	defer cancel()
	f.watch.ReportProviderScript(context.Background(), ctx, environ, time.Now(), "start", 2*time.Minute, answered)
}

func (f *alertFixture) nudges() []string {
	var out []string
	for _, call := range f.sp.SnapshotCalls() {
		if call.Method == "Nudge" {
			out = append(out, call.Message)
		}
	}
	return out
}

func (f *alertFixture) events() []string {
	f.t.Helper()
	list, err := events.ReadFiltered(filepath.Join(f.city, ".gc", "events.jsonl"), events.Filter{})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		f.t.Fatal(err)
	}
	var out []string
	for _, event := range list {
		out = append(out, event.Type)
	}
	return out
}

func TestStoreAlertOncePerOutage(t *testing.T) {
	f := newAlertFixture(t)
	for range 2 {
		f.call("", false)
		f.call("one", false)
	}
	f.check(f.ctx)
	if got := f.log.String(); got != "" {
		t.Fatalf("announced before five minutes: %s", got)
	}
	f.pass(5 * time.Minute)
	for range 3 {
		f.check(f.ctx)
	}
	waitFor(t, "the message", func() bool { return len(f.nudges()) == 1 })
	since := f.watch.Outages()[0].Since.Local().Format("15:04 MST")
	want := "gc: bd has not answered since " + since + " for alpha: city, one. Last error: store start timed out after 2m0s. Nothing was closed or released."
	if got := f.nudges()[0]; got != want {
		t.Fatalf("message = %q\nwant      %q", got, want)
	}

	f.call("", true)
	f.call("one", true)
	for range 3 {
		f.check(f.ctx)
	}
	waitFor(t, "the recovery message", func() bool { return len(f.nudges()) == 2 })
	if got := f.nudges()[1]; !strings.HasPrefix(got, "gc: bd answers again since ") || !strings.Contains(got, " for alpha: city, one. It was silent for ") {
		t.Fatalf("recovery message = %q", got)
	}

	f.call("one", false)
	f.call("one", false)
	f.pass(5 * time.Minute)
	f.check(f.ctx)
	waitFor(t, "the message of the second outage", func() bool { return len(f.nudges()) == 3 })
	time.Sleep(5 * f.retryInterval)
	if got := f.nudges(); len(got) != 3 || !strings.Contains(got[2], " for alpha: one. ") {
		t.Fatalf("messages = %q", got)
	}
	wantEvents := []string{events.BeadsStoreSilent, events.BeadsStoreRecovered, events.BeadsStoreSilent}
	if got := f.events(); strings.Join(got, " ") != strings.Join(wantEvents, " ") {
		t.Fatalf("events = %q, want %q", got, wantEvents)
	}
	// The message must reach the session without a store.
	entries, err := os.ReadDir(f.city)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("the alert wrote into the city: %v", entries)
	}
}

func TestStoreAlertNeedsTwoCallsAndAnswersAreSilent(t *testing.T) {
	f := newAlertFixture(t)
	f.call("", false)
	f.pass(time.Hour)
	f.check(f.ctx)
	f.call("", true)
	f.check(f.ctx)
	time.Sleep(5 * f.retryInterval)
	if got := f.nudges(); len(got) != 0 || f.log.String() != "" {
		t.Fatalf("one slow call was announced: %q %s", got, f.log.String())
	}
}

func TestStoreAlertForgetsDroppedCity(t *testing.T) {
	f := newAlertFixture(t)
	f.call("", false)
	f.call("", false)
	f.pass(5 * time.Minute)
	f.check(f.ctx)
	waitFor(t, "the message", func() bool { return len(f.nudges()) == 1 })
	f.watch.DropCity(f.city)
	f.check(f.ctx)
	time.Sleep(5 * f.retryInterval)
	if got := f.nudges(); len(got) != 1 {
		t.Fatalf("messages after the city was stopped = %q", got)
	}
}

func TestStoreAlertIsRetried(t *testing.T) {
	for name, breakIt := range map[string]func(*alertFixture) (repair func()){
		"missing session": func(f *alertFixture) func() {
			if err := f.sp.Stop(alertSession); err != nil {
				f.t.Fatal(err)
			}
			return f.startSession
		},
		"failing send": func(f *alertFixture) func() {
			var broken atomic.Bool
			broken.Store(true)
			f.recipient = func(string) (runtime.Provider, string, error) {
				if broken.Load() {
					return nil, "", errors.New("no provider")
				}
				return f.sp, alertSession, nil
			}
			return func() { broken.Store(false) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAlertFixture(t)
			repair := breakIt(f)
			f.call("", false)
			f.call("", false)
			f.pass(5 * time.Minute)
			f.check(f.ctx)
			waitFor(t, "the failure to be logged", func() bool { return strings.Contains(f.log.String(), "not delivered") })
			time.Sleep(10 * f.retryInterval)
			if got := strings.Count(f.log.String(), "not delivered"); got != 1 {
				t.Fatalf("failure logged %d times, want once:\n%s", got, f.log.String())
			}
			if got := f.nudges(); len(got) != 0 {
				t.Fatalf("messages = %q", got)
			}
			repair()
			waitFor(t, "the retry", func() bool { return len(f.nudges()) == 1 })
			time.Sleep(5 * f.retryInterval)
			if got := f.nudges(); len(got) != 1 {
				t.Fatalf("messages = %q, want one", got)
			}
		})
	}
}

func TestStoreAlertRecoveryReplacesUndeliveredOutage(t *testing.T) {
	f := newAlertFixture(t)
	if err := f.sp.Stop(alertSession); err != nil {
		t.Fatal(err)
	}
	f.call("", false)
	f.call("", false)
	f.pass(5 * time.Minute)
	f.check(f.ctx)
	f.call("", true)
	f.check(f.ctx)
	f.startSession()
	waitFor(t, "the recovery message", func() bool { return len(f.nudges()) == 1 })
	if got := f.nudges()[0]; !strings.Contains(got, "answers again") {
		t.Fatalf("message = %q, want only the recovery", got)
	}
}

// slowNudger delivers a message only when the test lets it.
type slowNudger struct {
	*runtime.Fake
	begun   chan struct{}
	release chan struct{}
}

func (p slowNudger) Nudge(name string, content []runtime.ContentBlock) error {
	p.begun <- struct{}{}
	<-p.release
	return p.Fake.Nudge(name, content)
}

func TestStoreAlertSlowSendIsNotRepeated(t *testing.T) {
	f := newAlertFixture(t)
	slow := slowNudger{Fake: f.sp, begun: make(chan struct{}, 10), release: make(chan struct{})}
	f.recipient = func(string) (runtime.Provider, string, error) { return slow, alertSession, nil }
	f.sendLimit = 10 * time.Millisecond
	f.call("", false)
	f.call("", false)
	f.pass(5 * time.Minute)
	f.check(f.ctx)
	<-slow.begun
	time.Sleep(10 * f.retryInterval)
	if got := len(slow.begun); got != 0 {
		t.Fatalf("%d more sends while the first is still running", got)
	}
	close(slow.release)
	waitFor(t, "the late delivery", func() bool { return len(f.nudges()) == 1 })
	time.Sleep(5 * f.retryInterval)
	if got := f.nudges(); len(got) != 1 {
		t.Fatalf("messages = %q, want one", got)
	}
}

func TestStoreAlertWithoutRecipient(t *testing.T) {
	f := newAlertFixture(t)
	f.recipient = func(string) (runtime.Provider, string, error) { return nil, "", errNoStoreAlertRecipient }
	f.call("", false)
	f.call("", false)
	f.pass(5 * time.Minute)
	f.check(f.ctx)
	waitFor(t, "the event", func() bool { return len(f.events()) == 1 })
	time.Sleep(5 * f.retryInterval)
	if got := f.log.String(); strings.Count(got, "\n") != 1 || !strings.Contains(got, "bd has not answered") {
		t.Fatalf("log = %q, want the one line about the store", got)
	}
}

func TestStoreAlertWhileTheTickHangs(t *testing.T) {
	watch := enableStoreWatch(t)
	c := newStubStoreCity(t, stubStoreBD(t), "alpha")
	c.addLead()
	c.start()
	c.hang("")
	ticking := make(chan struct{})
	go func() {
		defer close(ticking)
		c.tick()
	}()
	session := config.NamedSessionRuntimeName("alpha", c.cr.cfg.Workspace, "lead")
	if err := c.sp.Start(context.Background(), session, runtime.Config{}); err != nil {
		t.Fatal(err)
	}
	cities := newCityRegistry()
	cities.Add(c.path, &managedCity{cr: c.cr, name: "alpha", started: true, cancel: func() {}, done: make(chan struct{})})
	log := newSyncBuffer()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := newStoreAlerter(watch, log)
	a.after = 0
	a.cities = func() []storeAlertCity { return []storeAlertCity{{name: "alpha", path: c.path}} }
	a.recipient = func(path string) (runtime.Provider, string, error) {
		return storeAlertRecipient(supervisor.NewRegistry(filepath.Join(t.TempDir(), "cities.toml")), cities, path)
	}
	a.record = func(storeAlertCity, string, events.BeadsStoreSilencePayload) {}
	waitFor(t, "the message", func() bool {
		a.check(ctx)
		return c.sp.CountCalls("Nudge", session) == 1
	})
	select {
	case <-ticking:
	case <-time.After(60 * time.Second):
		t.Fatal("the tick never came back")
	}
	if got := c.sp.CountCalls("Nudge", session); got != 1 {
		t.Fatalf("%d messages, want one", got)
	}
}

func TestStoreAlertWhileTheCityStarts(t *testing.T) {
	t.Setenv("GC_HOME", t.TempDir())
	t.Setenv("GC_SESSION", "fake")
	watch := enableStoreWatch(t)
	calls := stubStoreBD(t)
	c := newStubStoreCity(t, calls, "alpha")
	c.addLead()
	script := filepath.Join(t.TempDir(), "script")
	if err := os.WriteFile(script, []byte("#!/bin/sh\n[ -e \"$BEADS_DIR/hang\" ] && exec sleep 120\nexit 0\n"), 0o755); err != nil { //nolint:gosec // the script must be executable
		t.Fatal(err)
	}
	environ := []string{"PATH=" + os.Getenv("PATH"), "GC_CITY_PATH=" + c.path, "BEADS_DIR=" + c.store("")}
	oldPrepare, oldProvider := supervisorPrepareCity, buildSessionProviderByName
	t.Cleanup(func() { supervisorPrepareCity, buildSessionProviderByName = oldPrepare, oldProvider })
	supervisorPrepareCity = func(_, _ string, _ *config.City, _ io.Writer, progress func(string)) error {
		progress("starting_bead_store")
		if err := runProviderOwnedOpStrict(context.Background(), 200*time.Millisecond, script, environ, "start"); err != nil {
			return err
		}
		return errors.New("the test ends the start here")
	}
	buildSessionProviderByName = func(*config.City, string, config.SessionConfig, string, string) (runtime.Provider, error) {
		return c.sp, nil
	}
	cfg, err := loadCityConfig(c.path, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	session := config.NamedSessionRuntimeName("alpha", cfg.Workspace, "lead")
	if err := c.sp.Start(context.Background(), session, runtime.Config{}); err != nil {
		t.Fatal(err)
	}
	reg := supervisor.NewRegistry(supervisor.RegistryPath())
	if err := reg.Register(c.path, "alpha"); err != nil {
		t.Fatal(err)
	}
	cities := newCityRegistry()
	start := func() {
		cities.BatchUpdate(func(_ map[string]*managedCity, _ map[string]cityInitProgress, failures map[string]*initFailRecord, _ map[string]*panicRecord) {
			for _, failure := range failures {
				failure.backoff = time.Time{}
			}
		})
		reconcileCities(context.Background(), reg, cities, supervisor.PublicationConfig{}, io.Discard, io.Discard)
	}
	var stop sync.Once
	ctx, cancel := context.WithCancel(context.Background())
	defer stop.Do(cancel)
	a := newStoreAlerter(watch, newSyncBuffer())
	a.after = 0
	a.cities = func() []storeAlertCity { return []storeAlertCity{{name: "alpha", path: c.path}} }
	a.recipient = func(path string) (runtime.Provider, string, error) { return storeAlertRecipient(reg, cities, path) }
	a.record = func(storeAlertCity, string, events.BeadsStoreSilencePayload) {}

	c.hang("")
	start()
	start()
	a.check(ctx)
	waitFor(t, "the message", func() bool { return c.sp.CountCalls("Nudge", session) == 1 })
	listed := cities.ListCities()
	if len(listed) != 1 || len(listed[0].StoreOutages) != 1 || listed[0].StoreOutages[0].Store != "city" {
		t.Fatalf("cities = %+v, want the outage of a city that can't start", listed)
	}
	if got := c.bdCalls(""); got != 0 {
		t.Fatalf("the alert made %d bd calls", got)
	}

	// The script's failures must not keep bd from being called by a later start.
	c.answer("")
	env := map[string]string{"BEADS_DIR": c.store(""), "GC_CITY_PATH": c.path}
	if _, err := beads.ExecCommandRunnerWithEnv(env)(c.path, "bd", "list"); err != nil {
		t.Fatalf("bd call of the next start: %v", err)
	}
	start()
	a.check(ctx)
	waitFor(t, "the recovery message", func() bool { return c.sp.CountCalls("Nudge", session) == 2 })
}

func TestStoreAlertUnknownRecipientIsAWarning(t *testing.T) {
	cfg := config.DefaultCity("alpha")
	cfg.Daemon.StoreAlertTo = "nobody"
	if got := strings.Join(config.ValidateSemantics(&cfg, "city.toml"), "\n"); !strings.Contains(got, `store_alert_to "nobody"`) {
		t.Fatalf("warnings = %q", got)
	}
	if err := storeAlertIdentityError("nobody", false); err == nil || errors.Is(err, errNoStoreAlertRecipient) {
		t.Fatalf("error = %v, want one that names the setting", err)
	}
	if err := storeAlertIdentityError("", false); !errors.Is(err, errNoStoreAlertRecipient) {
		t.Fatalf("error without the setting = %v", err)
	}
}
