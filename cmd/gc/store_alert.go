package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/supervisor"
)

// Variables, so that tests can shorten them.
var (
	// storeAlertAfter is how long a store must have been silent before it is
	// announced. A second call without an answer is needed as well.
	storeAlertAfter = 5 * time.Minute
	// storeAlertCheckInterval is how often the supervisor looks at its record.
	storeAlertCheckInterval = 10 * time.Second
)

const (
	// storeAlertMinUnanswered is the number of calls in a row without an answer
	// that an announcement needs.
	storeAlertMinUnanswered = 2
	// storeAlertSendLimit is how long a message may take to reach the session
	// before the delay is logged.
	storeAlertSendLimit = 60 * time.Second
	// storeAlertRetryInterval is the pause after a failed delivery.
	storeAlertRetryInterval = 2 * time.Minute
	// storeAlertRecoveryTries ends the delivery of a recovery message.
	storeAlertRecoveryTries = 10
	// storeAlertEventWait bounds how long a message waits for its event, whose
	// log file may be on the drive that hangs.
	storeAlertEventWait = 5 * time.Second

	storeAlertTimeFormat = "15:04 MST"

	// cityStoreName names the city's own store next to the names of its rigs.
	cityStoreName = "city"
)

// errNoStoreAlertRecipient means that the city names no session for alerts.
var errNoStoreAlertRecipient = errors.New("store_alert_to is not set")

// storeAlerter says once that a store has stopped answering, and once that it
// is back. It works from the supervisor's memory: the check takes no lock of a
// city's tick and touches no store, and each city has its own delivery.
type storeAlerter struct {
	watch *beads.StoreWatch
	// cities lists the cities of the supervisor, whatever their state.
	cities func() []storeAlertCity
	// recipient finds the session for a city's alerts. It may be slow, so only
	// the delivery calls it.
	recipient func(cityPath string) (runtime.Provider, string, error)
	record    func(city storeAlertCity, eventType string, payload events.BeadsStoreSilencePayload)
	stderr    io.Writer

	now           func() time.Time
	after         time.Duration
	sendLimit     time.Duration
	retryInterval time.Duration

	// announced is used by the check only.
	announced map[uint64]beads.StoreOutage

	mu     sync.Mutex
	queues map[string]*storeAlertQueue
}

type storeAlertCity struct {
	name string
	path string
}

type storeAlertQueue struct {
	messages []storeAlertMessage
	// added wakes a delivery that waits for its next try.
	added chan struct{}
}

type storeAlertMessage struct {
	text     string
	outages  []beads.StoreOutage
	recovery bool
	recorded <-chan struct{}
}

func newStoreAlerter(watch *beads.StoreWatch, stderr io.Writer) *storeAlerter {
	return &storeAlerter{
		watch:         watch,
		stderr:        stderr,
		now:           time.Now,
		after:         storeAlertAfter,
		sendLimit:     storeAlertSendLimit,
		retryInterval: storeAlertRetryInterval,
		announced:     make(map[uint64]beads.StoreOutage),
		queues:        make(map[string]*storeAlertQueue),
	}
}

// startStoreAlerts switches the store watch on and starts the alerts of a
// supervisor. It must run before the first city starts.
func startStoreAlerts(ctx context.Context, reg *supervisor.Registry, cities *cityRegistry, stderr io.Writer) (stop func()) {
	watch := beads.DefaultStoreWatch()
	disable := watch.Enable()
	ctx, cancel := context.WithCancel(ctx)
	a := newStoreAlerter(watch, stderr)
	a.cities = func() []storeAlertCity {
		var out []storeAlertCity
		for _, city := range cities.ListCities() {
			out = append(out, storeAlertCity{name: city.Name, path: city.Path})
		}
		return out
	}
	a.recipient = func(cityPath string) (runtime.Provider, string, error) {
		return storeAlertRecipient(reg, cities, cityPath)
	}
	a.record = func(city storeAlertCity, eventType string, payload events.BeadsStoreSilencePayload) {
		recordStoreSilenceEvent(city, eventType, payload, stderr)
	}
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
	return func() {
		cancel()
		disable()
	}
}

// check announces the stores that have been silent for long enough and the
// announced ones that answer again.
func (a *storeAlerter) check(ctx context.Context) {
	now := a.now()
	silent := make(map[uint64]bool)
	fresh := make(map[string][]beads.StoreOutage)
	for _, outage := range a.watch.Outages() {
		silent[outage.ID] = true
		if outage.Announced || outage.Unanswered < storeAlertMinUnanswered || now.Sub(outage.Since) < a.after {
			continue
		}
		if a.watch.MarkAnnounced(outage) {
			fresh[outage.City] = append(fresh[outage.City], outage)
		}
	}
	back := make(map[string][]beads.StoreOutage)
	answered := make(map[string]time.Time)
	for id, outage := range a.announced {
		if silent[id] {
			continue
		}
		delete(a.announced, id)
		at, ok := a.watch.AnsweredAfter(outage)
		if !ok {
			continue // Dropped with its city.
		}
		back[outage.City] = append(back[outage.City], outage)
		if at.After(answered[outage.City]) {
			answered[outage.City] = at
		}
	}
	for folder, outages := range back {
		a.announceRecovery(ctx, a.cityOf(folder), outages, answered[folder])
	}
	for folder, outages := range fresh {
		for _, outage := range outages {
			a.announced[outage.ID] = outage
		}
		a.announceSilence(ctx, a.cityOf(folder), outages)
	}
}

func (a *storeAlerter) cityOf(folder string) storeAlertCity {
	for _, city := range a.cities() {
		if beads.ResolveStoreFolder(city.path) == folder {
			return city
		}
	}
	return storeAlertCity{name: filepath.Base(folder), path: folder}
}

func (a *storeAlerter) announceSilence(ctx context.Context, city storeAlertCity, outages []beads.StoreOutage) {
	names, since := describeStoreOutages(outages)
	text := fmt.Sprintf("gc: bd has not answered since %s for %s: %s. Last error: %s.",
		since.Local().Format(storeAlertTimeFormat), city.name, names, strings.TrimSuffix(outages[0].LastError, "."))
	if slices.ContainsFunc(outages, func(o beads.StoreOutage) bool { return o.Refused }) {
		text += " gc skips these stores until bd answers."
	}
	text += " Nothing was closed or released."
	a.announce(ctx, city, events.BeadsStoreSilent, storeSilencePayload(city, outages, 0), storeAlertMessage{text: text, outages: outages})
}

func (a *storeAlerter) announceRecovery(ctx context.Context, city storeAlertCity, outages []beads.StoreOutage, at time.Time) {
	names, since := describeStoreOutages(outages)
	duration := at.Sub(since).Round(time.Second)
	text := fmt.Sprintf("gc: bd answers again since %s for %s: %s. It was silent for %s.",
		at.Local().Format(storeAlertTimeFormat), city.name, names, duration)
	a.announce(ctx, city, events.BeadsStoreRecovered, storeSilencePayload(city, outages, duration), storeAlertMessage{text: text, outages: outages, recovery: true})
}

// describeStoreOutages names the stores, the city's own first, and the earliest
// start.
func describeStoreOutages(outages []beads.StoreOutage) (names string, since time.Time) {
	slices.SortFunc(outages, func(a, b beads.StoreOutage) int { return strings.Compare(a.Rig, b.Rig) })
	list := make([]string, len(outages))
	since = outages[0].Since
	for i, outage := range outages {
		list[i] = storeOutageName(outage)
		if outage.Since.Before(since) {
			since = outage.Since
		}
	}
	return strings.Join(list, ", "), since
}

// storeOutageName is the rig's name, or "city" for the city's own store.
func storeOutageName(outage beads.StoreOutage) string {
	if outage.Rig == "" {
		return cityStoreName
	}
	return outage.Rig
}

func storeSilencePayload(city storeAlertCity, outages []beads.StoreOutage, duration time.Duration) events.BeadsStoreSilencePayload {
	payload := events.BeadsStoreSilencePayload{City: city.name, DurationSeconds: int64(duration / time.Second)}
	for _, outage := range outages {
		payload.Stores = append(payload.Stores, events.SilentStore{
			Name: storeOutageName(outage), Path: outage.Store, Since: outage.Since, LastError: outage.LastError,
		})
	}
	return payload
}

// announce writes the log line and the event and queues the message.
func (a *storeAlerter) announce(ctx context.Context, city storeAlertCity, eventType string, payload events.BeadsStoreSilencePayload, message storeAlertMessage) {
	fmt.Fprintf(a.stderr, "gc supervisor: city '%s': %s\n", city.name, message.text) //nolint:errcheck // best-effort stderr
	recorded := make(chan struct{})
	message.recorded = recorded
	go func() {
		defer close(recorded)
		a.record(city, eventType, payload)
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
// the supervisor runs.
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
	select {
	case <-message.recorded:
	case <-time.After(storeAlertEventWait):
	case <-ctx.Done():
		return
	}
	logged := false
	logOnce := func(format string, args ...any) {
		if !logged {
			logged = true
			fmt.Fprintf(a.stderr, "gc supervisor: city '%s': store alert: %s\n", city.name, fmt.Sprintf(format, args...)) //nolint:errcheck // best-effort stderr
		}
	}
	for try := 1; ; try++ {
		if !message.recovery && !a.stillSilent(message.outages) {
			return // The recovery message says it all.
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

func (a *storeAlerter) stillSilent(outages []beads.StoreOutage) bool {
	for _, current := range a.watch.Outages() {
		if slices.ContainsFunc(outages, func(o beads.StoreOutage) bool { return o.ID == current.ID }) {
			return true
		}
	}
	return false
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
// reads no store: a running city has its provider, and for a city that is
// starting one is built from the configuration alone.
func storeAlertRecipient(reg *supervisor.Registry, cities *cityRegistry, cityPath string) (runtime.Provider, string, error) {
	name := filepath.Base(cityPath)
	for _, city := range cities.ListCities() {
		if city.Path != cityPath || !city.Running {
			continue
		}
		if state := cities.CityState(city.Name); state != nil {
			identity := state.Config().Daemon.StoreAlertTo
			spec, ok := findNamedSessionSpec(state.Config(), state.CityName(), identity)
			if err := storeAlertIdentityError(identity, ok); err != nil {
				return nil, "", err
			}
			return state.SessionProvider(), spec.SessionName, nil
		}
	}
	entries, err := reg.List()
	if err != nil {
		return nil, "", fmt.Errorf("reading the city registry: %w", err)
	}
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

// recordStoreSilenceEvent writes one event into the city's own log. A log that
// cannot be opened is a warning.
func recordStoreSilenceEvent(city storeAlertCity, eventType string, payload events.BeadsStoreSilencePayload, stderr io.Writer) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	rec, err := openCityEventsLog(city.path, io.Discard)
	if err != nil {
		fmt.Fprintf(stderr, "gc supervisor: city '%s': warning: %s event not recorded: %v\n", city.name, eventType, err) //nolint:errcheck // best-effort stderr
		return
	}
	defer rec.Close() //nolint:errcheck // best-effort close
	rec.Record(events.Event{Type: eventType, Actor: "supervisor", Subject: city.name, Payload: data})
}
