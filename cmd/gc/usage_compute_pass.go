package main

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/storeref"
	"github.com/gastownhall/gascity/internal/usage"
	"github.com/gastownhall/gascity/internal/worker"
)

// computeFactsPass is what one usage pass works with, taken on the tick that
// starts it. The pass runs beside later ticks, and a reload replaces the
// runtime's config, provider and stores meanwhile, so a pass never reads the
// runtime: it ends on the values it started with.
type computeFactsPass struct {
	sink     usage.Sink
	sessions beads.SessionStore
	cfg      *config.City
	sp       runtime.Provider
	cityPath string
	cityName string
	stderr   io.Writer
	now      time.Time

	formulaMemo *worker.FormulaNameMemo
	// resolveFormulaBead is the formula-attribution lookup over the stores of
	// the starting tick.
	resolveFormulaBead func(id string) (beads.Bead, error)

	// The runtime's process-lifetime state of the usage lane, safe to share.
	liveSweepMemos        *sync.Map
	nextClosedUsageListAt *atomic.Int64
}

// newComputeFactsPass takes the values of one usage pass from the runtime. It
// returns nil when there is nothing to count into or from: no controller
// state, no usage sink or no sessions store. It runs on the controller
// goroutine, which owns the fields it reads.
func (cr *CityRuntime) newComputeFactsPass() *computeFactsPass {
	if cr.cs == nil {
		return nil
	}
	sink := cr.cs.UsageSink()
	if sink == nil || sink == usage.Discard {
		return nil
	}
	// Every bead this lane touches is a session bead (Get by session id,
	// SetMetadata of the usage markers), so it reads the sessions class, not the
	// work store. Identity to the work store on a city that relocates nothing.
	sessions := cr.sessionsBeadStore()
	if sessions.Store == nil {
		return nil
	}
	return &computeFactsPass{
		sink:                  sink,
		sessions:              sessions,
		cfg:                   cr.cfg,
		sp:                    cr.sp,
		cityPath:              cr.cityPath,
		cityName:              cr.cityName,
		stderr:                cr.stderr,
		now:                   cr.usageClock().UTC(),
		formulaMemo:           cr.formulaMemo(),
		resolveFormulaBead:    cr.formulaBeadResolver(cr.cfg, cr.capturedServingTopology()),
		liveSweepMemos:        &cr.liveSweepMemos,
		nextClosedUsageListAt: &cr.nextClosedUsageListAt,
	}
}

// capturedServingTopology returns a builder of the serving frame that
// formulaBeadResolver builds by default, over the config and stores the
// runtime holds now. The builder reads no runtime field, so it may run after a
// reload; the suspension file is read only when it runs.
func (cr *CityRuntime) capturedServingTopology() func() storeref.Topology {
	cfg, cityPath, routes, work := cr.cfg, cr.cityPath, cr.storageRoutes, cr.cityBeadStore()
	rigs := cr.rigBeadStores() // residency:allow — constructor input to assembleResidencyTopology, not a residency answer
	return func() storeref.Topology {
		bindings, refused := residencyBindingsFromRoutes(routes)
		serving := servingRigStores(cfg, rigs, buildSuspendedRigPathsForCity(cfg, cityPath))
		return assembleResidencyTopology(cfg, work, serving, bindings, refused)
	}
}

// startDueComputeFacts runs the usage pass of emitDueComputeFacts beside the
// tick. The pass opens transcripts, and an open on a drive that hangs can't be
// canceled: on the tick it would stop the whole city.
//
// One pass runs at a time. A tick that finds one running skips its own and
// loses nothing: markers on the session rows decide what is due, so a later
// pass counts it.
//
// The pass counts as store work (beginStoreWork) from this tick until it ends,
// so a suspended city keeps its stores while the pass uses them; a pass that
// hangs delays only their retirement. Nothing waits for the pass, a stop of
// the city included: a pass still running then ends at its next session on the
// canceled ctx, or logs the error of a closed store, and the rows stay due for
// the next start.
func (cr *CityRuntime) startDueComputeFacts(ctx context.Context, sessions []session.Info, bootReconcile bool) {
	pass := cr.newComputeFactsPass()
	if pass == nil || !cr.computeFactsRunning.CompareAndSwap(false, true) {
		return
	}
	sessions = slices.Clone(sessions)
	endStoreWork := cr.cs.beginStoreWork()
	go func() {
		defer cr.computeFactsRunning.Store(false)
		defer endStoreWork()
		defer func() {
			if r := recover(); r != nil && pass.stderr != nil {
				fmt.Fprintf(pass.stderr, "usage: counting panicked: %v\n", r) //nolint:errcheck // best-effort stderr
			}
		}()
		pass.run(ctx, sessions, bootReconcile)
	}()
}
