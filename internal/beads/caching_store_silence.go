package beads

import (
	"strings"
	"time"
)

// StoreSilentAfter is how long a store has gone without one full scan that
// worked when it counts as silent. The supervisor's alert and gc status use
// the same limit, so they never disagree.
const StoreSilentAfter = 5 * time.Minute

// CityStoreName names a city's own store next to the names of its rigs.
const CityStoreName = "city"

// storeErrorTextLimit is how many characters of an error ErrorText shows.
const storeErrorTextLimit = 300

// StoreSilence says since when a store hasn't answered a full scan.
type StoreSilence struct {
	// Since is the start of the first full scan that failed, or that is still
	// running, since the last one that worked.
	Since time.Time
	// LastError is the error of the last scan that failed, empty while none has.
	LastError string
}

// Due reports whether the silence has lasted long enough to be told.
func (s StoreSilence) Due(now time.Time) bool {
	return now.Sub(s.Since) >= StoreSilentAfter
}

// ErrorText is the last error as one line of limited length. A scan that never
// returned has no error, so the text then says that nothing was answered.
func (s StoreSilence) ErrorText() string {
	text := strings.Join(strings.Fields(s.LastError), " ")
	if text == "" {
		return "no answer yet"
	}
	if runes := []rune(text); len(runes) > storeErrorTextLimit {
		return string(runes[:storeErrorTextLimit-1]) + "…"
	}
	return text
}

// UnopenedStoreSilence is the silence of a city's own store that couldn't be
// opened when its controller started at startedAt. Nothing holds a cache for it.
func UnopenedStoreSilence(startedAt time.Time) StoreSilence {
	return StoreSilence{Since: startedAt, LastError: "the store could not be opened"}
}

// SilenceTimeText formats a moment of a silence in now's time zone: the time of
// day, with the date in front if it isn't today.
func SilenceTimeText(at, now time.Time) string {
	at = at.In(now.Location())
	if at.Format(time.DateOnly) == now.Format(time.DateOnly) {
		return at.Format("15:04")
	}
	return at.Format("2006-01-02 15:04")
}

// Silence reports since when the store under the cache hasn't answered a full
// scan, and false when it has nothing to report. A scan that is running counts
// from its start, because a store that never answers never returns an error;
// StoreSilence.Due tells it from a healthy scan. A paused cache reads nothing,
// so it is never silent.
func (s CacheStats) Silence() (StoreSilence, bool) {
	switch {
	case s.ReconcilePaused:
		return StoreSilence{}, false
	case !s.FailingSince.IsZero():
		return StoreSilence{Since: s.FailingSince, LastError: s.LastScanError}, true
	case !s.ScanStartedAt.IsZero():
		return StoreSilence{Since: s.ScanStartedAt}, true
	default:
		return StoreSilence{}, false
	}
}

// SilenceOf is CacheStats.Silence for the cache under any store handle. A store
// without a cache has no silence. It reads only memory.
func SilenceOf(store Store) (StoreSilence, bool) {
	reporter, ok := As[CacheStatsReporter](store)
	if !ok {
		return StoreSilence{}, false
	}
	return reporter.Stats().Silence()
}

// WithSilence starts the cache with the silence of the cache it replaces, so
// that a rebuilt cache doesn't forget since when its store has been silent. The
// first full scan that works ends it.
func WithSilence(silence StoreSilence) CachingStoreOption {
	return func(c *CachingStore) {
		c.stats.FailingSince = silence.Since
		c.stats.LastScanError = silence.LastError
	}
}

// beginFullScan records that a full scan of the backing starts now.
func (c *CachingStore) beginFullScan() {
	now := c.clockNow()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stats.ScanStartedAt = now
}

// endFullScan records how the full scan begun last ended. A partial result is
// an answer. A failure while the reconcile gate is closed says nothing: the
// scope was just suspended, so its store may have been stopped on purpose.
func (c *CachingStore) endFullScan(err error) {
	failed := err != nil && !IsPartialResult(err)
	paused := failed && c.reconcilePaused()
	now := c.clockNow()
	c.mu.Lock()
	defer c.mu.Unlock()
	started := c.stats.ScanStartedAt
	c.stats.ScanStartedAt = time.Time{}
	switch {
	case !failed:
		c.stats.LastScanOKAt = now
		c.forgetFailedScansLocked()
	case !paused:
		if c.stats.FailingSince.IsZero() {
			c.stats.FailingSince = started
		}
		c.stats.LastScanError = err.Error()
	}
}

// forgetFailedScans drops the failures from before a pause: after it, the store
// is silent only from the first scan that fails then.
func (c *CachingStore) forgetFailedScans() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetFailedScansLocked()
}

func (c *CachingStore) forgetFailedScansLocked() {
	c.stats.FailingSince = time.Time{}
	c.stats.LastScanError = ""
}

// reconcilePaused reports whether the reconcile gate (WithReconcileGate) is
// closed. The gate is asked outside c.mu, so that it can never deadlock against
// the cache.
func (c *CachingStore) reconcilePaused() bool {
	return c.reconcileGate != nil && !c.reconcileGate()
}
