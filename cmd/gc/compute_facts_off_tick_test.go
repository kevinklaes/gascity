package main

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/usage"
)

// blockingSink stands for a file on a drive that hangs.
type blockingSink struct {
	begun   chan struct{}
	release chan struct{}
}

func (s blockingSink) Record(context.Context, usage.Fact) error {
	s.begun <- struct{}{}
	<-s.release
	return nil
}

func TestComputeFactsOffTick(t *testing.T) {
	h := newLiveSweepHarness(t, t.TempDir(), map[string]string{
		"state": "asleep", "session_name": "worker", "awake_started_at": liveSweepStart().Format(time.RFC3339),
	})
	sink := blockingSink{begun: make(chan struct{}, 100), release: make(chan struct{})}
	h.cr.cs.usageSink = sink
	h.cr.rec, h.cr.stdout, h.cr.logPrefix = events.Discard, io.Discard, "gc test"
	h.cr.sessionDrains = newDrainTracker()
	asleep, err := h.store.Get(h.beadID)
	if err != nil {
		t.Fatal(err)
	}
	reconcile := func() {
		h.cr.beadReconcileTick(context.Background(), DesiredStateResult{}, newSessionBeadSnapshot([]beads.Bead{asleep}), nil, false)
	}
	ticks := make(chan struct{})
	go func() {
		defer close(ticks)
		for range 3 {
			reconcile()
		}
	}()
	select {
	case <-ticks:
	case <-time.After(20 * time.Second):
		close(sink.release)
		t.Fatal("the tick waits for the count")
	}
	select {
	case <-sink.begun:
	case <-time.After(10 * time.Second):
		t.Fatal("nothing was counted")
	}
	if got := len(sink.begun); got != 0 {
		t.Fatalf("%d more counts were started while the first still runs", got)
	}
	close(sink.release)
	waitFor(t, "the count to end", func() bool { return !h.cr.computeFactsRunning.Load() })
	h.cr.startDueComputeFacts(context.Background(), nil, false)
	waitFor(t, "a later count to run", func() bool { return !h.cr.computeFactsRunning.Load() })
}

func TestComputeFactsOffTickSurvivesPanic(t *testing.T) {
	h := newLiveSweepHarness(t, t.TempDir(), map[string]string{
		"state": "asleep", "session_name": "worker", "awake_started_at": liveSweepStart().Format(time.RFC3339),
	})
	log := newSyncBuffer()
	h.cr.stderr = log
	h.cr.cs.usageSink = panickingSink{}
	h.cr.startDueComputeFacts(context.Background(), []session.Info{h.info}, false)
	waitFor(t, "the panic to be logged", func() bool { return strings.Contains(log.String(), "counting panicked") })
	waitFor(t, "the pass to end", func() bool { return !h.cr.computeFactsRunning.Load() })
}

type panickingSink struct{}

func (panickingSink) Record(context.Context, usage.Fact) error { panic("broken transcript") }
