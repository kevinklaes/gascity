package main

// The retry of a rig store that didn't open.
//
// A rig store whose open fails is published as a cache over an
// unavailableStore, which answers every call with the open's error. An ordinary
// reload keeps it, so without a retry a server that is away for a moment while
// the city starts, or while a reload rebuilds the stores, would cost the rig
// until the next rebuild. One goroutine per failed store therefore tries the
// open again until it works, and puts the opened store in the error's place.
//
// The error's cache is the whole state of a retry. As long as it is the
// published store, the rig is still configured with the scope and prefix it was
// opened with, because a change of either rebuilds the stores
// (sameStoreTopology). When a rebuild retires it, its Stopped channel ends the
// goroutine.
//
// With native_transport "off" an open makes no request that a server could
// refuse, and nothing is retried.

import (
	"log"
	"maps"
	"math/rand/v2"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
)

const (
	rigReopenFirstPause = 5 * time.Second
	rigReopenMaxPause   = 2 * time.Minute
)

// rigReopenPause is the pause before a try, counted from 1. It doubles up to
// rigReopenMaxPause. Up to a fifth is taken off at random, so that the rigs of
// one server don't all come back to it at once.
func rigReopenPause(try int) time.Duration {
	pause := rigReopenFirstPause
	for ; try > 1 && pause < rigReopenMaxPause; try-- {
		pause *= 2
	}
	pause = min(pause, rigReopenMaxPause)
	return pause - rand.N(pause/5) // #nosec G404 -- spreads the tries, not a secret
}

// failedRigStore returns the cache and the error of a published rig store that
// stands for a failed open, and nil for any other store.
func failedRigStore(store beads.Store) (*beads.CachingStore, error) {
	cache, ok := store.(*beads.CachingStore)
	if !ok {
		return nil, nil
	}
	failed, ok := cache.Backing().(unavailableStore)
	if !ok {
		return nil, nil
	}
	return cache, failed.err
}

// rigReopen is the retry of one rig store.
type rigReopen struct {
	rig       config.Rig
	scopeRoot string
	failed    *beads.CachingStore // the error's cache
}

// rigReopenState is what a check or a try says about the retry.
type rigReopenState int

const (
	rigReopenWanted rigReopenState = iota // the store is missing and may be opened
	rigReopenFailed                       // the try didn't open it
	rigReopenPaused                       // the rig is suspended or the city quiescent
	rigReopenEnded                        // it is open, or no longer wanted
)

// startRigStoreReopens starts a retry for each published rig store that didn't
// open. Call it once per published set of stores: the constructor and update
// do. Without a context that can end there is no background work at all.
func (cs *controllerState) startRigStoreReopens() {
	if cs.nativeTransport == beads.NativeTransportOff || cs.cacheCtx == nil || cs.cacheCtx.Done() == nil {
		return
	}
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	for _, rig := range cs.cfg.Rigs {
		if failed, err := failedRigStore(cs.beadStores[rig.Name]); failed != nil {
			go cs.reopenRigStore(rigReopen{rig: rig, failed: failed}, err)
		}
	}
}

// reopenRigStore tries to open a rig store until it works or is no longer
// wanted. One scope has one try at a time, also when a rebuild started a new
// retry while a try of the old one hangs.
func (cs *controllerState) reopenRigStore(r rigReopen, openErr error) {
	log.Printf("api: rig store %q: %v; trying again in the background", r.rig.Name, openErr)
	r.scopeRoot = resolveStoreScopeRoot(cs.cityPath, r.rig.Path)
	slot, _ := cs.rigReopenSlots.LoadOrStore(r.scopeRoot, make(chan struct{}, 1))
	trying := slot.(chan struct{})
	for try := 1; ; try++ {
		pause := time.NewTimer(rigReopenPause(try))
		select {
		case <-pause.C:
		case <-r.failed.Stopped():
			pause.Stop()
			return
		case <-cs.cacheCtx.Done():
			pause.Stop()
			return
		}
		select {
		case trying <- struct{}{}:
		case <-r.failed.Stopped():
			return
		case <-cs.cacheCtx.Done():
			return
		}
		state := cs.tryReopenRigStore(r)
		<-trying
		switch state {
		case rigReopenEnded:
			return
		case rigReopenPaused:
			try = 0 // a resumed rig is tried soon
		}
	}
}

// tryReopenRigStore opens the store once, off every lock, and publishes it if
// it is still wanted.
func (cs *controllerState) tryReopenRigStore(r rigReopen) rigReopenState {
	// Counted before the gate is asked: a city that goes quiescent after the
	// answer then waits for the try before it stops its database.
	defer cs.beginStoreWork()()
	state, cfg := cs.rigReopenCheck(r)
	if state != rigReopenWanted {
		return state
	}
	name := r.rig.Name
	store := cs.openRigStore(rawBeadsProviderForScope(r.scopeRoot, cs.cityPath), name, r.scopeRoot, r.rig.EffectivePrefix(), cfg)
	if _, failed := store.(unavailableStore); failed {
		return rigReopenFailed
	}
	// The cache's first read may take long, so a store that nobody wants any
	// more gets none.
	if state, _ := cs.rigReopenCheck(r); state != rigReopenWanted {
		closeUnwantedRigStore(name, store)
		return state
	}
	store = cs.wrapRigStore(cfg, name, store, true)
	cs.warnUnfencedStore("rig/"+name, store)
	state = cs.publishReopenedRigStore(r, store)
	if state != rigReopenWanted {
		closeUnwantedRigStore(name, store)
		return state
	}
	return rigReopenEnded
}

func closeUnwantedRigStore(rigName string, store beads.Store) {
	if err := closeBeadStoreHandle(store); err != nil {
		log.Printf("api: close unwanted rig bead store %q: %v", rigName, err)
	}
}

// rigReopenCheck is rigReopenStateLocked with the configuration in use.
func (cs *controllerState) rigReopenCheck(r rigReopen) (rigReopenState, *config.City) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.rigReopenStateLocked(r), cs.cfg
}

// rigReopenStateLocked reports whether the store is still wanted. cs.mu must
// be held.
func (cs *controllerState) rigReopenStateLocked(r rigReopen) rigReopenState {
	switch {
	case cs.cacheCtx.Err() != nil || !beads.SameStore(cs.beadStores[r.rig.Name], r.failed):
		return rigReopenEnded
	case !cs.rigScopeGate(r.rig.Name)():
		return rigReopenPaused
	default:
		return rigReopenWanted
	}
}

// publishReopenedRigStore puts the opened store in the error's place and
// retires the error's cache, as update does with a replaced store. In any state
// but rigReopenWanted it published nothing, and the caller closes the store.
func (cs *controllerState) publishReopenedRigStore(r rigReopen, store beads.Store) rigReopenState {
	name := r.rig.Name
	cs.mu.Lock()
	if state := cs.rigReopenStateLocked(r); state != rigReopenWanted {
		cs.mu.Unlock()
		return state
	}
	// A published map is never changed in place (rigSet).
	stores := maps.Clone(cs.beadStores)
	stores[name] = store
	cs.beadStores = stores
	cs.rigStoresGen++
	cs.reopenedRigs = append(cs.reopenedRigs, name)
	key, _ := storePointerKey(r.failed)
	retired := newBeadStoreCloseRequest("rig bead store "+name, func() error { return closeBeadStoreHandle(r.failed) }, r.failed, key)
	retired.untrackRetiring = trackRetiringBeadStoreHandle(cs, retired.reconciler)
	cs.mu.Unlock()

	retired.schedule()
	log.Printf("api: rig store %q: open again", name)
	if cs.ledgerFeeds != nil {
		// The reconciler hasn't seen the rig's beads yet. cs.wake is set
		// without a lock after the constructor; the feeds' copy is atomic.
		wake := cs.ledgerFeeds.wake.Load()
		wake.OnEventGap()
	}
	return rigReopenWanted
}

// takeReopenedRigs returns the rigs whose store was opened again since the
// last call.
func (cs *controllerState) takeReopenedRigs() []string {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	rigs := cs.reopenedRigs
	cs.reopenedRigs = nil
	return rigs
}
