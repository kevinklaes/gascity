package beads

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// storeSilentAfter is the number of calls in a row without an answer after
	// which a store is not called any more, except for the trial calls.
	storeSilentAfter = 2
	// storeTrialDelay is the pause between the end of one trial call and the
	// start of the next.
	storeTrialDelay = 30 * time.Second
	// storeTrialWait is how long after the start of the first trial call other
	// calls wait for its result.
	storeTrialWait = 45 * time.Second
)

// storeCallOutcome is what a finished call says about its store.
type storeCallOutcome int

const (
	// storeCallNoSignal says nothing: the caller canceled the call or gave it a
	// shorter limit, or bd was never started.
	storeCallNoSignal storeCallOutcome = iota
	// storeCallAnswered means bd ended by itself, with whatever status.
	storeCallAnswered
	// storeCallUnanswered means bd was still running at gc's own time limit.
	storeCallUnanswered
)

// StoreSilentError reports a bd call that was not made because its store does
// not answer. The text says "timed out after", like the error of a call that
// ran into its limit, so that callers treat what they don't know the same way.
// It leaves out what bd printed: words like "connection refused" would start a
// recovery of the server.
type StoreSilentError struct {
	// Store is the store's folder.
	Store string
	// Since is the start of the first call without an answer.
	Since time.Time
}

func (e *StoreSilentError) Error() string {
	return fmt.Sprintf("bd not called for %s: earlier calls timed out after their limit and the store has not answered since %s",
		e.Store, e.Since.Format(time.RFC3339))
}

// StoreOutage describes a store with calls that got no answer.
type StoreOutage struct {
	// ID tells one outage of a store from the next.
	ID uint64
	// Store is the store's folder, with links resolved.
	Store string
	// City is the root folder of the city, with links resolved.
	City string
	// Rig is the rig's name, empty for the city's own store.
	Rig string
	// Since is the start of the first call without an answer.
	Since time.Time
	// Unanswered counts the calls in a row without an answer.
	Unanswered int
	// LastError is one line about the last of them.
	LastError string
	// Refused is true while other calls to the store are not made.
	Refused bool
	// Announced is set by MarkAnnounced.
	Announced bool
}

// StoreWatch keeps track of stores whose bd calls get no answer. While it is
// disabled, which is the case in every process but the supervisor, it records
// nothing and stops nothing.
//
// It makes no calls of its own on a healthy store. The first call without an
// answer starts a loop of trial calls for that store, one at a time, until one
// call is answered. Only while that loop runs are other calls refused, so there
// is always something that finds out when the store is back.
type StoreWatch struct {
	now        func() time.Time
	trialDelay time.Duration
	trialWait  time.Duration

	mu      sync.Mutex
	enabled bool
	nextID  uint64
	// seen has an entry for every store that was called.
	seen map[string]*seenStore
	// outages has an entry for every store without an answer.
	outages map[string]*storeOutage
	// dropped is when a city was dropped. Calls from before that don't count.
	dropped map[string]time.Time
}

type seenStore struct {
	city string
	// rig is empty for the city's own store.
	rig        string
	lastAnswer time.Time
	// silent is closed when calls to the store start to be refused. It is nil
	// while nobody asked.
	silent chan struct{}
}

type storeOutage struct {
	StoreOutage
	// trial makes one trial call and reports it. It is nil while only provider
	// scripts got no answer: they never cause a refusal.
	trial func(context.Context)
	// firstTrial is closed when the first trial call has ended.
	firstTrial     chan struct{}
	trialsStarted  time.Time
	stopTrialCalls context.CancelFunc
}

func (o *storeOutage) refusing() bool {
	return o.trial != nil && o.Unanswered >= storeSilentAfter
}

func newStoreWatch() *StoreWatch {
	return &StoreWatch{
		now:        time.Now,
		trialDelay: storeTrialDelay,
		trialWait:  storeTrialWait,
		seen:       make(map[string]*seenStore),
		outages:    make(map[string]*storeOutage),
		dropped:    make(map[string]time.Time),
	}
}

var bdStoreWatch = newStoreWatch()

// DefaultStoreWatch returns the watch that all bd calls of this process use.
func DefaultStoreWatch() *StoreWatch { return bdStoreWatch }

// SetStoreTimesForTesting shortens the time limit of plain bd calls and the pause
// between trial calls, and starts with an empty watch. The returned function
// puts everything back.
func SetStoreTimesForTesting(limit, trialDelay time.Duration) (restore func()) {
	oldLimit, oldReadLimit, oldWatch := bdCommandTimeout, bdReadCommandTimeout, bdStoreWatch
	bdCommandTimeout, bdReadCommandTimeout, bdStoreWatch = limit, limit, newStoreWatch()
	bdStoreWatch.trialDelay = trialDelay
	return func() {
		bdCommandTimeout, bdReadCommandTimeout, bdStoreWatch = oldLimit, oldReadLimit, oldWatch
	}
}

// Enable starts the watch. Only the supervisor does this: other gc commands are
// too short-lived to learn anything about a store. The returned function stops
// the watch and forgets what it knows.
func (w *StoreWatch) Enable() (disable func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.enabled = true
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.enabled = false
		for store := range w.outages {
			w.endOutageLocked(store)
		}
		clear(w.seen)
		clear(w.dropped)
	}
}

// admit decides whether a bd call to store may start. After one call without an
// answer it waits for the first trial call. trial is remembered for later trial
// calls, because it carries the environment of the newest call.
func (w *StoreWatch) admit(ctx context.Context, store string, environ []string, trial func(context.Context)) error {
	w.mu.Lock()
	if !w.enabled || store == "" {
		w.mu.Unlock()
		return nil
	}
	w.noteLocked(store, environ)
	outage := w.outages[store]
	if outage == nil || outage.trial == nil {
		w.mu.Unlock()
		return nil
	}
	outage.trial = trial
	refusal := &StoreSilentError{Store: store, Since: outage.Since}
	if outage.refusing() {
		w.mu.Unlock()
		return refusal
	}
	wait := w.trialWait - w.now().Sub(outage.trialsStarted)
	firstTrial := outage.firstTrial
	w.mu.Unlock()

	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-firstTrial:
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.outages[store] == outage {
		return refusal
	}
	return nil
}

// report records the outcome of a bd call that began at start. A call without
// an answer starts the trial calls.
func (w *StoreWatch) report(store string, start time.Time, outcome storeCallOutcome, problem string, trial func(context.Context)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.countsLocked(store, start) {
		return
	}
	switch outcome {
	case storeCallAnswered:
		w.answeredLocked(store)
	case storeCallUnanswered:
		outage := w.unansweredLocked(store, start, problem)
		if outage == nil {
			return
		}
		if outage.trial == nil {
			outage.trial = trial
			ctx, cancel := context.WithCancel(context.Background())
			outage.firstTrial = make(chan struct{})
			outage.trialsStarted = w.now()
			outage.stopTrialCalls = cancel
			go w.runTrials(ctx, store, outage)
		}
		if seen := w.seen[store]; outage.refusing() && seen.silent != nil {
			close(seen.silent)
			seen.silent = nil
		}
	}
}

// ReportProviderScript records how a script that manages a store has ended.
// parent is the caller's context, ctx the one with gc's own limit. answered
// tells whether the script asked its store and ended by itself.
//
// Scripts are reported so that a store which hangs while its city starts is
// noticed. They never cause trial calls or refusals: a city that starts would
// lock itself out. An answer counts only while there are no trial calls,
// because many script operations succeed without asking bd.
func (w *StoreWatch) ReportProviderScript(parent, ctx context.Context, environ []string, start time.Time, op string, limit time.Duration, answered bool) {
	w.mu.Lock()
	enabled := w.enabled
	w.mu.Unlock()
	if !enabled {
		return
	}
	city, _ := effectiveEnvValue(environ, nil, "GC_CITY_PATH")
	store := storeFolderOf(city, environ)
	if store == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.noteLocked(store, environ)
	if !w.countsLocked(store, start) {
		return
	}
	switch {
	case answered:
		if outage := w.outages[store]; outage == nil || outage.trial == nil {
			w.answeredLocked(store)
		}
	case ownLimitReached(parent, ctx):
		w.unansweredLocked(store, start, fmt.Sprintf("store %s timed out after %s", op, limit))
	}
}

// UntilSilent returns a context for a command that uses the store of environ
// without going through the bd runner. It ends when calls to the store start to
// be refused. If they already are, the refusal is returned instead.
func (w *StoreWatch) UntilSilent(parent context.Context, dir string, environ []string) (context.Context, context.CancelFunc, error) {
	ctx, cancel := context.WithCancelCause(parent)
	stop := func() { cancel(nil) }
	w.mu.Lock()
	enabled := w.enabled
	w.mu.Unlock()
	if !enabled {
		return ctx, stop, nil
	}
	store := storeFolderOf(dir, environ)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.noteLocked(store, environ)
	seen := w.seen[store]
	if seen == nil {
		return ctx, stop, nil
	}
	if outage := w.outages[store]; outage != nil && outage.refusing() {
		stop()
		return nil, nil, &StoreSilentError{Store: store, Since: outage.Since}
	}
	if seen.silent == nil {
		seen.silent = make(chan struct{})
	}
	silent := seen.silent
	go func() {
		select {
		case <-silent:
			since := time.Time{}
			w.mu.Lock()
			if outage := w.outages[store]; outage != nil {
				since = outage.Since
			}
			w.mu.Unlock()
			cancel(&StoreSilentError{Store: store, Since: since})
		case <-ctx.Done():
		}
	}()
	return ctx, stop, nil
}

// Outages lists the stores with calls that got no answer, ordered by folder.
func (w *StoreWatch) Outages() []StoreOutage {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]StoreOutage, 0, len(w.outages))
	for _, outage := range w.outages {
		current := outage.StoreOutage
		current.Refused = outage.refusing()
		out = append(out, current)
	}
	slices.SortFunc(out, func(a, b StoreOutage) int { return strings.Compare(a.Store, b.Store) })
	return out
}

// MarkAnnounced notes that the outage was made known. It reports false when the
// outage is already over.
func (w *StoreWatch) MarkAnnounced(outage StoreOutage) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	current := w.outages[outage.Store]
	if current == nil || current.ID != outage.ID {
		return false
	}
	current.Announced = true
	return true
}

// AnsweredAfter returns the last time that the store answered, if that was after
// the outage began. An outage that is gone without an answer was dropped with
// its city.
func (w *StoreWatch) AnsweredAfter(outage StoreOutage) (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	seen := w.seen[outage.Store]
	if seen == nil || !seen.lastAnswer.After(outage.Since) {
		return time.Time{}, false
	}
	return seen.lastAnswer, true
}

// DropCity forgets the stores of a city that was stopped or unregistered. A
// failed start is no reason to call it: the city tries again, and its outage
// goes on.
func (w *StoreWatch) DropCity(cityPath string) {
	city := resolvedStoreFolders.resolve(cityPath)
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.enabled {
		return
	}
	w.dropped[city] = w.now()
	for store, seen := range w.seen {
		if seen.city == city {
			w.endOutageLocked(store)
			delete(w.seen, store)
		}
	}
}

// noteLocked remembers whose store this is. A call without a city isn't
// remembered, but it does count for a store that is already known.
func (w *StoreWatch) noteLocked(store string, environ []string) {
	if store == "" {
		return
	}
	rig, _ := effectiveEnvValue(environ, nil, "GC_RIG")
	seen := w.seen[store]
	if seen == nil {
		city, _ := effectiveEnvValue(environ, nil, "GC_CITY_PATH")
		if strings.TrimSpace(city) == "" {
			return
		}
		// The lookup is bounded and its answer is kept, so holding the lock here
		// costs a moment once per city at worst.
		seen = &seenStore{city: resolvedStoreFolders.resolve(city)}
		w.seen[store] = seen
	}
	switch {
	case store == filepath.Join(seen.city, ".beads"):
		// GC_RIG may name a rig here, but this is the city's own store.
	case rig != "":
		seen.rig = rig
	case seen.rig == "":
		// The city's own runner works in a rig's folder and names no rig.
		seen.rig = filepath.Base(filepath.Dir(store))
	}
}

// countsLocked reports whether a call that began at start may change anything.
func (w *StoreWatch) countsLocked(store string, start time.Time) bool {
	if !w.enabled {
		return false
	}
	seen := w.seen[store]
	return seen != nil && !start.Before(w.dropped[seen.city])
}

func (w *StoreWatch) answeredLocked(store string) {
	w.seen[store].lastAnswer = w.now()
	w.endOutageLocked(store)
}

func (w *StoreWatch) endOutageLocked(store string) {
	outage := w.outages[store]
	if outage == nil {
		return
	}
	delete(w.outages, store)
	if outage.stopTrialCalls != nil {
		outage.stopTrialCalls()
	}
}

// unansweredLocked counts a call. It returns nil if the store answered another
// call since this one began: then this call was slow and the store is not silent.
func (w *StoreWatch) unansweredLocked(store string, start time.Time, problem string) *storeOutage {
	seen := w.seen[store]
	if start.Before(seen.lastAnswer) {
		return nil
	}
	outage := w.outages[store]
	if outage == nil {
		w.nextID++
		outage = &storeOutage{StoreOutage: StoreOutage{ID: w.nextID, Store: store, City: seen.city, Since: start}}
		w.outages[store] = outage
	}
	if start.Before(outage.Since) {
		outage.Since = start
	}
	outage.Rig = seen.rig
	outage.Unanswered++
	outage.LastError = problem
	return outage
}

// runTrials calls the store, one call at a time, until the outage is over.
func (w *StoreWatch) runTrials(ctx context.Context, store string, outage *storeOutage) {
	for first := true; ; first = false {
		w.mu.Lock()
		over := w.outages[store] != outage
		trial := outage.trial
		w.mu.Unlock()
		if !over {
			trial(ctx)
		}
		if first {
			close(outage.firstTrial)
		}
		pause := time.NewTimer(w.trialDelay)
		select {
		case <-ctx.Done():
			pause.Stop()
			return
		case <-pause.C:
		}
	}
}

// admitBDCall decides whether a bd call to store may start.
func admitBDCall(parent context.Context, store, execName, dir string, environ []string) error {
	watch := bdStoreWatch
	if err := watch.admit(parent, store, environ, storeTrial(watch, store, execName, dir, environ)); err != nil {
		return err
	}
	return bdBoundedExec.admit(store)
}

// reportBDCall tells the watch how a call that bdBoundedExec ran has ended.
func reportBDCall(parent, ctx context.Context, store, execName, dir string, environ, args []string, start time.Time, limit time.Duration, res boundedExecResult) {
	watch := bdStoreWatch
	watch.report(store, start, storeCallOutcomeOf(parent, ctx, res), storeProblem(args, limit, res.stderr),
		storeTrial(watch, store, execName, dir, environ))
}

// storeTrial returns a function that asks a store for one bead, with the
// executable, folder and environment of the call it stands in for.
func storeTrial(watch *StoreWatch, store, execName, dir string, environ []string) func(context.Context) {
	limit := bdReadCommandTimeout
	return func(parent context.Context) {
		if bdBoundedExec.admit(store) != nil {
			return
		}
		args := []string{"list", "--json", "--limit", "1"}
		start := time.Now()
		ctx, cancel := context.WithTimeout(parent, limit)
		defer cancel()
		cmd := exec.CommandContext(ctx, execName, args...)
		cmd.Dir = dir
		cmd.Env = environ
		res := bdBoundedExec.run(ctx, store, cmd)
		recordBDExecTelemetry("bd", dir, args, start, res.stdout, res.stderr, res.err)
		watch.report(store, start, storeCallOutcomeOf(parent, ctx, res), storeProblem(args, limit, res.stderr), nil)
	}
}

// storeCallOutcomeOf tells what a call says about its store. parent is the
// caller's context, ctx the one with gc's own limit.
func storeCallOutcomeOf(parent, ctx context.Context, res boundedExecResult) storeCallOutcome {
	switch {
	case res.exited && (res.err == nil || ctx.Err() == nil):
		return storeCallAnswered
	case (res.started || errors.Is(res.err, errChildNotReaped)) && ownLimitReached(parent, ctx):
		return storeCallUnanswered
	default:
		return storeCallNoSignal
	}
}

// ownLimitReached reports whether ctx ended at the limit that was put on top of
// parent, and not at the caller's own limit or cancellation.
func ownLimitReached(parent, ctx context.Context) bool {
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) || parent.Err() != nil {
		return false
	}
	limit, _ := ctx.Deadline()
	callers, ok := parent.Deadline()
	return !ok || limit.Before(callers)
}

// storeProblem describes a call without an answer in one line: the command, the
// limit and bd's own error line, if it got as far as printing one. The rest of
// stderr is left out, because it can start with unrelated notices.
func storeProblem(args []string, limit time.Duration, stderr string) string {
	if len(args) > 2 && args[0] == "--dolt-auto-commit" {
		args = args[2:]
	}
	command := "bd"
	if len(args) > 0 {
		command += " " + args[0]
	}
	problem := fmt.Sprintf("%s timed out after %s", command, limit)
	for _, line := range strings.Split(stderr, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "Error:") || strings.HasPrefix(line, "Fatal:") {
			return problem + ": " + line
		}
	}
	return problem
}
