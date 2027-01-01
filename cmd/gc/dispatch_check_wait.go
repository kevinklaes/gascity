package main

import (
	"time"

	"github.com/gastownhall/gascity/internal/dispatch"
)

// checkNotYetInterval is the shortest time between two asks of a check that
// answered "not yet". City events and progress on other beads do not shorten
// it; the serve loop's own sleep and work in progress may lengthen it.
const checkNotYetInterval = 30 * time.Second

// checkWait is what the serve loop remembers about a check that answered "not
// yet" and has not given another answer since.
type checkWait struct {
	iteration int
	since     time.Time // first "not yet" answer for this iteration
	lastAsk   time.Time // latest "not yet" answer
	asks      int
}

// checkWaits holds the waiting checks of one serve loop by control bead ID. It
// lives in memory only: after a restart each waiting check is asked once more,
// which costs its run nothing.
type checkWaits map[string]checkWait

// due returns queue without the beads whose check answered "not yet" less than
// checkNotYetInterval ago. It leaves queue itself unchanged.
func (w checkWaits) due(queue []hookBead, now time.Time) []hookBead {
	if len(w) == 0 {
		return queue
	}
	ready := make([]hookBead, 0, len(queue))
	for _, candidate := range queue {
		if wait, waiting := w[candidate.ID]; waiting && now.Sub(wait.lastAsk) < checkNotYetInterval {
			continue
		}
		ready = append(ready, candidate)
	}
	return ready
}

// record notes a "not yet" answer received at now and returns the updated wait.
// An answer about another iteration starts a new wait.
func (w checkWaits) record(answer *dispatch.CheckNotYetError, now time.Time) checkWait {
	wait, waiting := w[answer.BeadID]
	if !waiting || wait.iteration != answer.Iteration {
		wait = checkWait{iteration: answer.Iteration, since: now}
	}
	wait.lastAsk = now
	wait.asks++
	w[answer.BeadID] = wait
	return wait
}
