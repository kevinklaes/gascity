package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gastownhall/gascity/internal/api"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/supervisor"
)

// storeAlertCheckInterval is how often the supervisor looks at the stores. A
// variable, so that a test can shorten it.
var storeAlertCheckInterval = 10 * time.Second

const (
	// storeAlertSendLimit is how long a message may take to reach the session
	// before the delay is logged.
	storeAlertSendLimit = 60 * time.Second
	// storeAlertRetryInterval is the pause after a failed delivery.
	storeAlertRetryInterval = 2 * time.Minute
	// storeAlertRecoveryTries ends the delivery of a recovery message.
	storeAlertRecoveryTries = 10
	// storeAlertEventWait bounds how long a message waits for its events, whose
	// log file may be on a drive that hangs.
	storeAlertEventWait = 5 * time.Second
	// storeAlertActor is the author of the events.
	storeAlertActor = "supervisor"
)

// errNoStoreAlertRecipient means that the city names no session for alerts.
var errNoStoreAlertRecipient = errors.New("store_alert_to is not set")

// storeAlerter says once that a bead store has been silent for
// beads.StoreSilentAfter, and once that it answers again. It learns that from
// the memory of the bead caches and of the city registry: it calls no store and
// takes no lock that a city's tick holds over a store call.
//
// Only the check changes records and outages. mu guards what the deliveries,
// which run beside it, read or write as well.
type storeAlerter struct {
	// cities observes the supervisor's cities, without the ones being torn down.
	cities func() []storeAlertCity
	// registered is the supervisor's registry: the cities' names by path. It
	// reads a file, so it is asked only when a name is needed or a city is gone.
	registered func() (map[string]string, error)
	// startSuspended reports whether a city that is starting is suspended. It
	// loads the city's configuration, so it is asked only when an alert is due.
	startSuspended func(cityPath string) bool
	// recipient finds the session for a city's alerts. It may be slow, so only
	// the delivery calls it.
	recipient func(cityPath string) (runtime.Provider, string, error)
	// record writes events into a city's own log. It may hang with the log's
	// drive, so it has a goroutine of its own.
	record func(city storeAlertCity, list []events.Event)
	stderr io.Writer

	now           func() time.Time
	sendLimit     time.Duration
	retryInterval time.Duration
	eventWait     time.Duration

	mu      sync.Mutex
	records map[storeAlertKey]*storeAlertRecord
	queues  map[string]*storeAlertQueue
}

// storeAlertPhase is what a look at a city says about its stores.
type storeAlertPhase int

const (
	// storeAlertUnknown is a city whose start hasn't come to its stores, or is
	// past them without having caches yet: it says nothing new.
	storeAlertUnknown storeAlertPhase = iota
	// storeAlertStartStuck is a city that waits for its stores to start, or
	// whose init failed.
	storeAlertStartStuck
	// storeAlertStartMoving is a city whose start got past its stores, or that
	// doesn't start for another reason.
	storeAlertStartMoving
	// storeAlertHasStores is a city whose bead caches can be asked.
	storeAlertHasStores
)

// storeAlertCity is one look at a city.
type storeAlertCity struct {
	name       string
	path       string
	phase      storeAlertPhase
	startError string            // of a stuck start, if it failed
	stores     []storeAlertStore // with storeAlertHasStores
}

// storeAlertStore is one look at a store's cache.
type storeAlertStore struct {
	key        string // storeAlertCityStore or storeAlertRigStore
	name       string // the rig's, or beads.CityStoreName
	scope      string // the folder the store belongs to
	silence    beads.StoreSilence
	silent     bool
	answeredAt time.Time // the cache's last full scan that worked
	held       bool      // paused or suspended, so it may be silent
}

// storeAlertKey is a city's path and a store's key in it. The key isn't the
// store's name, because a rig may be called what the city's own store is called.
type storeAlertKey struct{ city, store string }

// storeAlertCityStore is the key of a city's own store.
const storeAlertCityStore = "city"

// storeAlertRigStore is the key of a rig's store.
func storeAlertRigStore(rigName string) string { return "rig:" + rigName }

// storeAlertRecord outlives the caches: a reload replaces them, and a city that
// starts again has new ones.
type storeAlertRecord struct {
	outage     *storeOutage // nil while there is none
	heldAt     time.Time    // when the store was last seen held
	answeredAt time.Time    // its last answer seen
}

// storeOutage is one silence of one store.
type storeOutage struct {
	beads.StoreSilence
	key        string // the store's, as in storeAlertKey
	store      string // the store's name
	scope      string
	starting   bool // the city hasn't started
	announced  bool
	answeredAt time.Time // the answer that ended it
	// undelivered is set once a failed delivery was logged. Guarded by mu.
	undelivered bool
}

type storeAlertQueue struct {
	messages []storeAlertMessage
	// added wakes a delivery that waits for its next try.
	added chan struct{}
}

type storeAlertMessage struct {
	text     string
	outages  []*storeOutage
	recovery bool
	recorded <-chan struct{}
}

func newStoreAlerter(stderr io.Writer) *storeAlerter {
	return &storeAlerter{
		stderr:        stderr,
		now:           time.Now,
		sendLimit:     storeAlertSendLimit,
		retryInterval: storeAlertRetryInterval,
		eventWait:     storeAlertEventWait,
		records:       make(map[storeAlertKey]*storeAlertRecord),
		queues:        make(map[string]*storeAlertQueue),
	}
}

// newSupervisorStoreAlerter is the alerter over a supervisor's cities.
func newSupervisorStoreAlerter(reg *supervisor.Registry, cities *cityRegistry, stderr io.Writer) *storeAlerter {
	a := newStoreAlerter(stderr)
	a.cities = func() []storeAlertCity { return observeStoreAlertCities(cities.Snapshot()) }
	a.registered = func() (map[string]string, error) {
		entries, err := reg.List()
		if err != nil {
			return nil, err
		}
		names := make(map[string]string, len(entries))
		for _, entry := range entries {
			names[entry.Path] = entry.EffectiveName()
		}
		return names, nil
	}
	a.startSuspended = func(cityPath string) bool {
		cfg, _, err := loadSupervisorCityConfig(cityPath)
		return err == nil && effectiveCitySuspended(cfg, loadSuspensionStateBestEffort(cityPath))
	}
	a.recipient = func(cityPath string) (runtime.Provider, string, error) {
		return storeAlertRecipient(reg, cities, cityPath)
	}
	a.record = func(city storeAlertCity, list []events.Event) { recordStoreAlertEvents(city, list, stderr) }
	return a
}

// startStoreAlerts starts the alerts of a supervisor. It must run before the
// first city starts, because that start may be what hangs.
func startStoreAlerts(ctx context.Context, reg *supervisor.Registry, cities *cityRegistry, stderr io.Writer) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	a := newSupervisorStoreAlerter(reg, cities, stderr)
	ticker := time.NewTicker(storeAlertCheckInterval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				a.check(ctx)
			}
		}
	}()
	return cancel
}

// observeStoreAlertCities looks at the cities of a registry snapshot.
func observeStoreAlertCities(snap *citySnapshot) []storeAlertCity {
	out := make([]storeAlertCity, 0, len(snap.all))
	for _, view := range snap.all {
		if view.Tombstoned {
			continue
		}
		city := storeAlertCity{name: view.Name, path: view.Path}
		if view.cs != nil {
			city.phase = storeAlertHasStores
			city.stores = observeStoreAlertStores(view.cs)
		} else {
			city.phase, city.startError = storeAlertStartPhase(view)
		}
		out = append(out, city)
	}
	return out
}

// storeAlertStartPhase classifies a city without caches. While a start is
// running, its last failure isn't in the view.
func storeAlertStartPhase(view *cityView) (storeAlertPhase, string) {
	if failure := view.InitFailure; failure != nil {
		// Init is where the stores start. A missing folder leaves the error of an
		// earlier failure behind.
		if strings.HasPrefix(failure.lastError, "init: ") && failure.dirAbsent == 0 {
			return storeAlertStartStuck, failure.lastError
		}
		return storeAlertStartMoving, ""
	}
	switch view.Status {
	case "starting_bead_store", "opening_controller_state":
		// The second opens every store and waits for the first reads.
		return storeAlertStartStuck, ""
	case "creating_session_provider", "checking_agent_images", "building_city_runtime":
		return storeAlertStartMoving, ""
	default:
		return storeAlertUnknown, ""
	}
}

// observeStoreAlertStores looks at the caches of a city's own store and its
// rigs' stores.
func observeStoreAlertStores(state api.State) []storeAlertStore {
	cfg, cityPath, stores := state.Config(), state.CityPath(), state.Stores()
	scopes := make(map[string]string, len(cfg.Rigs))
	for _, rig := range cfg.Rigs {
		scopes[rig.Name] = resolveStoreScopeRoot(cityPath, rig.Path)
	}
	out := []storeAlertStore{observeStoreAlertStore(storeAlertCityStore, beads.CityStoreName, cityPath, stores.Work().Store)}
	if stores.Work().Store == nil {
		out[0].silent = true
		out[0].silence = beads.UnopenedStoreSilence(state.StartedAt())
	}
	for _, rig := range stores.Rigs() {
		out = append(out, observeStoreAlertStore(storeAlertRigStore(rig.Name), rig.Name, scopes[rig.Name], rig.Work.Store))
	}
	if !slices.ContainsFunc(out, func(s storeAlertStore) bool { return s.silent }) {
		return out
	}
	// A suspended city whose sessions still run has caches that aren't paused.
	suspension := loadSuspensionStateBestEffort(cityPath)
	citySuspended := effectiveCitySuspended(cfg, suspension)
	suspendedRigs := buildEffectiveSuspendedRigNames(cfg, suspension)
	for i := range out {
		if citySuspended || (i > 0 && suspendedRigs[out[i].name]) {
			out[i].held = true
		}
	}
	return out
}

func observeStoreAlertStore(key, name, scope string, store beads.Store) storeAlertStore {
	out := storeAlertStore{key: key, name: name, scope: scope}
	if reporter, ok := beads.As[beads.CacheStatsReporter](store); ok {
		stats := reporter.Stats()
		out.silence, out.silent = stats.Silence()
		out.answeredAt = stats.LastScanOKAt
		out.held = stats.ReconcilePaused
	}
	return out
}

// check announces the stores that have been silent for long enough, and the
// announced ones that answer again.
func (a *storeAlerter) check(ctx context.Context) {
	now := a.now()
	seen := make(map[string]bool)
	for _, city := range a.cities() {
		seen[city.path] = true
		due, back := a.update(city, now)
		if len(back) > 0 {
			a.announceRecovery(ctx, city, back, now)
		}
		if len(due) == 0 {
			continue
		}
		if city.phase == storeAlertStartStuck && a.startSuspended(city.path) {
			a.holdCityStore(city.path, now)
			continue
		}
		for _, outage := range due {
			outage.announced = true
		}
		a.announceSilence(ctx, city, due, now)
	}
	a.forgetGoneCities(seen)
}

// update takes a look at a city into the records. It returns the outages that
// are due to be announced and the announced ones that ended with an answer.
func (a *storeAlerter) update(city storeAlertCity, now time.Time) (due, back []*storeOutage) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch city.phase {
	case storeAlertStartStuck:
		outage := a.updateStuckStart(city, now)
		if !outage.announced && outage.Due(now) {
			due = append(due, outage)
		}
	case storeAlertStartMoving:
		record := a.records[storeAlertKey{city.path, storeAlertCityStore}]
		if record != nil && record.outage != nil && !record.outage.announced {
			record.outage = nil
		}
	case storeAlertHasStores:
		present := make(map[string]bool, len(city.stores))
		for _, store := range city.stores {
			present[store.key] = true
			ended, current := a.recordOf(city.path, store.key).update(store, now)
			if ended != nil && ended.announced {
				back = append(back, ended)
			}
			if current != nil {
				due = append(due, current)
			}
		}
		maps.DeleteFunc(a.records, func(key storeAlertKey, _ *storeAlertRecord) bool {
			return key.city == city.path && !present[key.store]
		})
	}
	return due, back
}

// updateStuckStart keeps one outage over the retries and phases of a start. It
// uses the record of the city's own store, whose first answer ends it.
func (a *storeAlerter) updateStuckStart(city storeAlertCity, now time.Time) *storeOutage {
	record := a.recordOf(city.path, storeAlertCityStore)
	if record.outage == nil {
		record.outage = &storeOutage{key: storeAlertCityStore, store: beads.CityStoreName, scope: city.path, StoreSilence: beads.StoreSilence{Since: now}}
	}
	outage := record.outage
	outage.starting = true
	if city.startError != "" {
		outage.LastError = city.startError
	}
	return outage
}

func (a *storeAlerter) recordOf(cityPath, storeKey string) *storeAlertRecord {
	key := storeAlertKey{cityPath, storeKey}
	record := a.records[key]
	if record == nil {
		record = &storeAlertRecord{}
		a.records[key] = record
	}
	return record
}

// update takes a look at a store into its record. It returns the outage that
// an answer ended, and the current one if it is due to be announced.
func (r *storeAlertRecord) update(store storeAlertStore, now time.Time) (ended, due *storeOutage) {
	if store.held {
		r.hold(now)
		return nil, nil
	}
	if r.outage != nil && store.answeredAt.After(r.outage.Since) {
		ended, r.outage = r.outage, nil
		ended.answeredAt = store.answeredAt
	}
	r.answeredAt = latestTime(r.answeredAt, store.answeredAt)
	if !store.silent {
		// Without a newer answer an outage goes on: a city that just started
		// again has caches that haven't scanned yet.
		return ended, nil
	}
	if r.outage == nil {
		// A new cache takes the silence over when it is built. Until its first
		// scan it still shows the old start, even if the cache it replaced got an
		// answer or was held since.
		r.outage = &storeOutage{key: store.key, store: store.name, scope: store.scope, StoreSilence: beads.StoreSilence{
			Since: latestTime(store.silence.Since, r.heldAt, r.answeredAt),
		}}
	}
	outage := r.outage
	outage.starting = false
	if store.silence.LastError != "" {
		outage.LastError = store.silence.LastError
	}
	if outage.announced || !outage.Due(now) {
		return ended, nil
	}
	if store.silence.LastError == "" && !store.silence.Due(now) {
		// The outage is from before a restart of the city, and the first scan
		// since then is still running. It may well be a healthy one.
		return ended, nil
	}
	return ended, outage
}

// hold forgets the outage of a store that may be silent, without a recovery.
func (r *storeAlertRecord) hold(now time.Time) {
	r.outage = nil
	r.heldAt = now
}

func (a *storeAlerter) holdCityStore(cityPath string, now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.recordOf(cityPath, storeAlertCityStore).hold(now)
}

// forgetGoneCities drops the records of the cities that are no longer
// registered. A city that is stopped for a restart, or whose start panicked, is
// missing from the look for a while and keeps its records.
func (a *storeAlerter) forgetGoneCities(seen map[string]bool) {
	a.mu.Lock()
	missing := false
	for key := range a.records {
		missing = missing || !seen[key.city]
	}
	a.mu.Unlock()
	if !missing {
		return
	}
	names, err := a.registered()
	if err != nil {
		return // Asked again at the next check.
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	maps.DeleteFunc(a.records, func(key storeAlertKey, _ *storeAlertRecord) bool {
		_, registered := names[key.city]
		return !seen[key.city] && !registered
	})
}

// nameOf is the city's registered name. The registry snapshot names a city whose
// start failed after its folder, and one outage must have one name.
func (a *storeAlerter) nameOf(city storeAlertCity) string {
	if names, err := a.registered(); err == nil && names[city.path] != "" {
		return names[city.path]
	}
	return city.name
}

func (a *storeAlerter) announceSilence(ctx context.Context, city storeAlertCity, outages []*storeOutage, now time.Time) {
	city.name = a.nameOf(city)
	list := make([]events.Event, len(outages))
	for i, outage := range outages {
		what := "no answer"
		if outage.starting {
			what = "the city has not started"
		}
		list[i] = storeAlertEvent(events.StoreDegraded, city.name, events.StoreDegradedPayload{
			Scope:  outage.scope,
			Class:  events.StoreDegradedClassBackend,
			Reason: fmt.Sprintf("%s since %s: %s", what, outage.Since.Format(time.RFC3339), outage.ErrorText()),
		})
	}
	a.announce(ctx, city, list, storeAlertMessage{text: storeSilenceText(city.name, outages, now), outages: outages})
}

func (a *storeAlerter) announceRecovery(ctx context.Context, city storeAlertCity, outages []*storeOutage, now time.Time) {
	city.name = a.nameOf(city)
	list := make([]events.Event, len(outages))
	for i, outage := range outages {
		list[i] = storeAlertEvent(events.StoreRecovered, city.name, events.StoreRecoveredPayload{
			Scope: outage.scope,
			Class: events.StoreDegradedClassBackend,
		})
		list[i].Message = fmt.Sprintf("answered again after %s", outage.duration())
	}
	a.announce(ctx, city, list, storeAlertMessage{text: storeRecoveryText(city.name, outages, now), outages: outages, recovery: true})
}

func (o *storeOutage) duration() time.Duration {
	return o.answeredAt.Sub(o.Since).Round(time.Second)
}

// storeSilenceText is the message about outages that became due together.
func storeSilenceText(cityName string, outages []*storeOutage, now time.Time) string {
	since := outages[0].Since
	names, errorTexts := make([]string, len(outages)), make([]string, len(outages))
	sameError, anyError := true, false
	for i, outage := range outages {
		if outage.Since.Before(since) {
			since = outage.Since
		}
		names[i] = outage.store
		text := strings.TrimSuffix(outage.ErrorText(), ".")
		errorTexts[i] = outage.store + ": " + text
		sameError = sameError && text == strings.TrimSuffix(outages[0].ErrorText(), ".")
		anyError = anyError || outage.LastError != ""
	}
	sinceText := beads.SilenceTimeText(since, now)
	text := fmt.Sprintf("gc: no answer since %s from stores of city %s: %s.", sinceText, cityName, strings.Join(names, ", "))
	if outages[0].starting {
		text = fmt.Sprintf("gc: city %s has not started since %s.", cityName, sinceText)
	}
	switch {
	case !anyError:
		return text + " There has been no answer yet."
	case sameError:
		return text + " Last error: " + strings.TrimSuffix(outages[0].ErrorText(), ".") + "."
	default:
		return text + " Last errors: " + strings.Join(errorTexts, "; ") + "."
	}
}

// storeRecoveryText is the message about outages that ended between two checks.
func storeRecoveryText(cityName string, outages []*storeOutage, now time.Time) string {
	var at time.Time
	names := make([]string, len(outages))
	for i, outage := range outages {
		at = latestTime(at, outage.answeredAt)
		names[i] = fmt.Sprintf("%s (%s)", outage.store, outage.duration())
	}
	return fmt.Sprintf("gc: stores of city %s answer again since %s: %s.", cityName, beads.SilenceTimeText(at, now), strings.Join(names, ", "))
}

func storeAlertEvent(eventType, cityName string, payload events.Payload) events.Event {
	event := events.Event{Type: eventType, Actor: storeAlertActor, Subject: cityName}
	if data, err := json.Marshal(payload); err == nil {
		event.Payload = data
	}
	return event
}

func latestTime(first time.Time, others ...time.Time) time.Time {
	for _, other := range others {
		if other.After(first) {
			first = other
		}
	}
	return first
}

// announce writes the log line and the events, and queues the message.
func (a *storeAlerter) announce(ctx context.Context, city storeAlertCity, list []events.Event, message storeAlertMessage) {
	fmt.Fprintf(a.stderr, "gc supervisor: city '%s': %s\n", city.name, message.text) //nolint:errcheck // best-effort stderr
	recorded := make(chan struct{})
	message.recorded = recorded
	go func() {
		defer close(recorded)
		a.record(city, list)
	}()

	a.mu.Lock()
	defer a.mu.Unlock()
	queue := a.queues[city.path]
	if queue == nil {
		queue = &storeAlertQueue{added: make(chan struct{}, 1)}
		a.queues[city.path] = queue
		go a.deliver(ctx, city, queue)
	}
	queue.messages = append(queue.messages, message)
	select {
	case queue.added <- struct{}{}:
	default:
	}
}

// deliver sends the messages of one city, one after another, for as long as
// the supervisor runs. A slow session of one city delays no other.
func (a *storeAlerter) deliver(ctx context.Context, city storeAlertCity, queue *storeAlertQueue) {
	for {
		a.mu.Lock()
		var next *storeAlertMessage
		if len(queue.messages) > 0 {
			next = &queue.messages[0]
			queue.messages = queue.messages[1:]
		}
		a.mu.Unlock()
		if next != nil {
			a.deliverMessage(ctx, city, *next, queue.added)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-queue.added:
		}
	}
}

func (a *storeAlerter) deliverMessage(ctx context.Context, city storeAlertCity, message storeAlertMessage, added <-chan struct{}) {
	wait := time.NewTimer(a.eventWait)
	defer wait.Stop()
	select {
	case <-message.recorded:
	case <-wait.C:
	case <-ctx.Done():
		return
	}
	logOnce := func(format string, args ...any) {
		if a.firstDeliveryProblem(message.outages) {
			fmt.Fprintf(a.stderr, "gc supervisor: city '%s': store alert: %s\n", city.name, fmt.Sprintf(format, args...)) //nolint:errcheck // best-effort stderr
		}
	}
	for try := 1; ; try++ {
		if !message.recovery && !a.stillSilent(city.path, message.outages) {
			return // A recovery message says it all, and a held store says nothing.
		}
		err := a.send(ctx, city.path, message.text, logOnce)
		if err == nil || ctx.Err() != nil || errors.Is(err, errNoStoreAlertRecipient) {
			return
		}
		logOnce("not delivered, trying again every %s: %v", a.retryInterval, err)
		if message.recovery && try >= storeAlertRecoveryTries {
			return
		}
		pause := time.NewTimer(a.retryInterval)
		select {
		case <-ctx.Done():
			pause.Stop()
			return
		case <-added:
			pause.Stop()
		case <-pause.C:
		}
	}
}

// firstDeliveryProblem reports whether a delivery problem is the first one of
// any of these outages, and notes it. So a recovery doesn't repeat what was
// logged for the silence.
func (a *storeAlerter) firstDeliveryProblem(outages []*storeOutage) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	first := false
	for _, outage := range outages {
		first = first || !outage.undelivered
		outage.undelivered = true
	}
	return first
}

// stillSilent reports whether any of these outages goes on.
func (a *storeAlerter) stillSilent(cityPath string, outages []*storeOutage) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.ContainsFunc(outages, func(outage *storeOutage) bool {
		record := a.records[storeAlertKey{cityPath, outage.key}]
		return record != nil && record.outage == outage
	})
}

// send puts text into the city's session. A send that takes too long may still
// arrive, so it is waited for: a second one would say the same thing twice.
func (a *storeAlerter) send(ctx context.Context, cityPath, text string, logOnce func(string, ...any)) error {
	done := make(chan error, 1)
	go func() {
		sp, session, err := a.recipient(cityPath)
		switch {
		case err != nil:
			done <- err
		case !sp.IsRunning(session):
			// Not every provider reports a message to a missing session as an error.
			done <- fmt.Errorf("session %q is not running", session)
		default:
			done <- sp.Nudge(session, runtime.TextContent(text))
		}
	}()
	limit := time.NewTimer(a.sendLimit)
	defer limit.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-limit.C:
			logOnce("not delivered after %s, still waiting", a.sendLimit)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// storeAlertRecipient finds the session named by the city's store_alert_to. It
// reads no store: a city with its state has a provider, and for a city that is
// still starting one is built from the configuration alone.
func storeAlertRecipient(reg *supervisor.Registry, cities *cityRegistry, cityPath string) (runtime.Provider, string, error) {
	if view := cities.Snapshot().byPath[cityPath]; view != nil && !view.Tombstoned && view.cs != nil {
		cfg := view.cs.Config()
		identity := cfg.Daemon.StoreAlertTo
		spec, ok := findNamedSessionSpec(cfg, view.cs.CityName(), identity)
		if err := storeAlertIdentityError(identity, ok); err != nil {
			return nil, "", err
		}
		return view.cs.SessionProvider(), spec.SessionName, nil
	}
	entries, err := reg.List()
	if err != nil {
		return nil, "", fmt.Errorf("reading the city registry: %w", err)
	}
	name := filepath.Base(cityPath)
	for _, entry := range entries {
		if entry.Path == cityPath {
			name = entry.EffectiveName()
		}
	}
	cfg, _, err := loadSupervisorCityConfig(cityPath)
	if err != nil {
		return nil, "", fmt.Errorf("loading the city's configuration: %w", err)
	}
	applyRuntimeCityIdentity(cfg, name)
	identity := cfg.Daemon.StoreAlertTo
	spec, ok := findNamedSessionSpec(cfg, name, identity)
	if err := storeAlertIdentityError(identity, ok); err != nil {
		return nil, "", err
	}
	sp, err := newSessionProviderFromContext(sessionProviderContextForCity(cfg, cityPath, effectiveProviderName(cfg.Session.Provider)), nil)
	if err != nil {
		return nil, "", fmt.Errorf("session provider: %w", err)
	}
	return sp, spec.SessionName, nil
}

func storeAlertIdentityError(identity string, known bool) error {
	switch {
	case strings.TrimSpace(identity) == "":
		return errNoStoreAlertRecipient
	case !known:
		return fmt.Errorf("store_alert_to %q is not a configured named session", identity)
	default:
		return nil
	}
}

// recordStoreAlertEvents writes events into the city's own log. A log that
// cannot be opened is a warning.
func recordStoreAlertEvents(city storeAlertCity, list []events.Event, stderr io.Writer) {
	rec, err := openCityEventsLog(city.path, io.Discard)
	if err != nil {
		fmt.Fprintf(stderr, "gc supervisor: city '%s': warning: store alert events not recorded: %v\n", city.name, err) //nolint:errcheck // best-effort stderr
		return
	}
	defer rec.Close() //nolint:errcheck // best-effort close
	for _, event := range list {
		rec.Record(event)
	}
}
