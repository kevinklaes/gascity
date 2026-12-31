package sling

import (
	"errors"
	"fmt"
	"strings"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
	"github.com/gastownhall/gascity/internal/storeref"
	"github.com/gastownhall/gascity/internal/suspensionstate"
)

const rigStoreRefPrefix = "rig:"

// SuspendedRigFilter decides which suspended rigs one launch leaves out of its
// source-workflow store list. Use one value per launch: it traces each rig once.
type SuspendedRigFilter struct {
	FS       fsys.FS
	CityPath string
	Cfg      *config.City
	// StoreRef is the launch's selected store. Its rig is never left out.
	StoreRef string
	// Target is the agent the work goes to. Its rig is never left out.
	Target config.Agent
	// BeadID names the launch in the trace.
	BeadID string
	Tracef func(format string, args ...any)

	traced map[string]bool
}

// LeftOut returns the names of the rigs this launch leaves alone: those that
// are suspended in effect, except the rigs the launch itself concerns. It reads
// the suspension state on every call, so a resume applies at once.
//
// Leaving a rig out weakens a safety check, so every doubt keeps all rigs in:
// a store ref that names no configured scope, or a state file that exists but
// cannot be read.
func (f *SuspendedRigFilter) LeftOut() map[string]bool {
	if f.Cfg == nil || !f.storeRefResolves() {
		return nil
	}
	state, err := suspensionstate.Load(f.FS, f.CityPath)
	if err != nil {
		f.traceOnce("", "source-workflow suspended-rig state unreadable, every rig is read launch=%s err=%v", f.BeadID, err)
		return nil
	}
	targetRig := rigNameForAgent(f.Cfg, f.Target)
	leftOut := make(map[string]bool)
	for i := range f.Cfg.Rigs {
		rig := &f.Cfg.Rigs[i]
		if !suspensionstate.EffectiveRigSuspended(state, rig.Name, rig.EffectiveSuspendedOnStart()) {
			continue
		}
		storeRef := rigStoreRefPrefix + rig.Name
		if storeRef == strings.TrimSpace(f.StoreRef) || rig.Name == targetRig {
			continue
		}
		leftOut[rig.Name] = true
		f.traceOnce(rig.Name, "source-workflow suspended-rig left-out store=%s launch=%s reason=suspended", storeRef, f.BeadID)
	}
	return leftOut
}

func (f *SuspendedRigFilter) storeRefResolves() bool {
	storeRef := strings.TrimSpace(f.StoreRef)
	if strings.HasPrefix(storeRef, "city:") {
		return true
	}
	rigName, ok := strings.CutPrefix(storeRef, rigStoreRefPrefix)
	if !ok {
		return false
	}
	for _, rig := range f.Cfg.Rigs {
		if rig.Name == rigName {
			return true
		}
	}
	return false
}

func (f *SuspendedRigFilter) traceOnce(key, format string, args ...any) {
	if f.Tracef == nil || f.traced[key] {
		return
	}
	if f.traced == nil {
		f.traced = make(map[string]bool)
	}
	f.traced[key] = true
	f.Tracef(format, args...)
}

func isLeftOutSuspendedStore(info SourceWorkflowStore) bool {
	return info.Store == nil && info.OpenSuspended != nil
}

// suspendedStoresForID opens the left-out stores that may hold id. The prefix of
// id decides: a left-out rig's own prefix selects that rig, the prefix of any
// other scope selects nothing because that scope was read already, and a prefix
// that belongs to no scope selects every left-out rig.
//
// A store that cannot be opened is reported like any other unavailable store:
// through SourceWorkflowStoreScanWarning, or as an error without that callback.
func suspendedStoresForID(deps SlingDeps, stores []SourceWorkflowStore, id string) ([]SourceWorkflowStore, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, nil
	}
	var opened []SourceWorkflowStore
	for _, info := range leftOutStoresForID(deps.Cfg, stores, id) {
		storeRef := strings.TrimSpace(info.StoreRef)
		depsTracef(deps, "source-workflow suspended-rig read store=%s id=%s", storeRef, id)
		store, err := info.OpenSuspended()
		if err != nil {
			if deps.SourceWorkflowStoreScanWarning == nil {
				return nil, fmt.Errorf("opening suspended store %s for %s: %w", storeRef, id, err)
			}
			deps.SourceWorkflowStoreScanWarning(storeRef, err)
			continue
		}
		opened = append(opened, SourceWorkflowStore{Store: store, StoreRef: info.StoreRef, Strict: info.Strict})
	}
	return opened, nil
}

func leftOutStoresForID(cfg *config.City, stores []SourceWorkflowStore, id string) []SourceWorkflowStore {
	var leftOut []SourceWorkflowStore
	hasGraphBinding := false
	for _, info := range stores {
		if isLeftOutSuspendedStore(info) {
			leftOut = append(leftOut, info)
		}
		hasGraphBinding = hasGraphBinding || isGraphBindingStoreRef(info.StoreRef)
	}
	if len(leftOut) == 0 {
		return nil
	}
	prefix := BeadPrefixForCity(cfg, id)
	if IsHQPrefix(cfg, prefix) {
		return nil
	}
	if rig, ok := FindRigByPrefix(cfg, prefix); ok {
		for _, info := range leftOut {
			if strings.TrimSpace(info.StoreRef) == rigStoreRefPrefix+rig.Name {
				return []SourceWorkflowStore{info}
			}
		}
		return nil
	}
	if hasGraphBinding && hasReservedClassPrefix(id) {
		return nil
	}
	return leftOut
}

func hasReservedClassPrefix(id string) bool {
	for _, prefix := range config.AllReservedClassPrefixes() { // residency:allow — asks whether the graph binding already answered for an id; it enumerates no store
		if storeref.IDInNamespace(id, prefix) { // residency:allow — the resolver's own predicate, so this cannot disagree with the class route
			return true
		}
	}
	return false
}

// suspendedStoresForSourceWorkflow opens the left-out stores that the source
// bead's workflow_id points at. The conflict check of a formula launch only
// lists roots and never looks one up by id, so the list has to follow the
// pointer itself.
func suspendedStoresForSourceWorkflow(deps SlingDeps, stores []SourceWorkflowStore, sourceBeadID string) ([]SourceWorkflowStore, error) {
	hasLeftOut := false
	for _, info := range stores {
		hasLeftOut = hasLeftOut || isLeftOutSuspendedStore(info)
	}
	if !hasLeftOut || deps.Store == (beads.WorkStore{}) {
		return nil, nil
	}
	source, err := deps.Store.Get(sourceBeadID)
	if errors.Is(err, beads.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading workflow_id of source bead %s: %w", sourceBeadID, err)
	}
	return suspendedStoresForID(deps, stores, source.Metadata["workflow_id"])
}
