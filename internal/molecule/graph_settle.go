package molecule

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/formula"
	"github.com/gastownhall/gascity/internal/sourceworkflow"
)

const (
	// graphSettleLargeItems is the item count above which bd serve runs a
	// graph create as a large request, under its own longer limit.
	graphSettleLargeItems = 100
	// graphSettleWait covers an ordinary request on bd serve: 30s to read it
	// and 60s to run it.
	graphSettleWait = 90 * time.Second
	// graphSettleLargeWait covers a large one: 30s to read it, 10s in the
	// queue for the single large-write slot and 5m to run it, rounded up to
	// the 6m that bd's own client waits. The server keeps writing after its
	// client is gone, so killing bd doesn't shorten this.
	graphSettleLargeWait = 6 * time.Minute

	graphSettleFirstPoll = time.Second
	graphSettleMaxPoll   = 10 * time.Second

	// duplicateCheckRetries is how often keepOneRoot repeats a lookup that
	// failed before it reports the root it has.
	duplicateCheckRetries = 3
)

// SettleOptions controls how Instantiate learns the outcome of a graph create
// that returned no usable answer. The zero value is right for production.
type SettleOptions struct {
	// Notify receives one line when a wait starts, and one when a launch
	// succeeded without a check for a duplicate. Nil means trace only.
	Notify func(message string)
	// Now and Sleep replace the clock in tests.
	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error
}

func (o SettleOptions) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

func (o SettleOptions) sleep(ctx context.Context, d time.Duration) error {
	if o.Sleep != nil {
		return o.Sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// UnsettledGraphError reports a graph create whose outcome could not be
// learned, or whose leftover could not be closed. A run with RootKey may be
// live or may still appear, so the caller must keep that run's input in place.
type UnsettledGraphError struct {
	// RootKey is the gc.graphv2_root_key to look for.
	RootKey string
	// RootIDs are the live roots that are known and could not be closed.
	RootIDs []string
	// KeptID is the complete root that RootIDs duplicate, if there is one. It
	// is live too.
	KeptID string
	// Err holds the store's answers.
	Err error
}

// Error says what may still happen and which root key to look for.
func (e *UnsettledGraphError) Error() string {
	if len(e.RootIDs) > 0 {
		kept := ""
		if e.KeptID != "" {
			kept = fmt.Sprintf(" next to the live root %s", e.KeptID)
		}
		return fmt.Sprintf("graph create for root key %s is not settled: could not close root %s, which may still run%s: %v",
			e.RootKey, strings.Join(e.RootIDs, ", "), kept, e.Err)
	}
	return fmt.Sprintf("graph create for root key %s has an unknown outcome: a run may still appear: %v", e.RootKey, e.Err)
}

// Unwrap returns the store's answers, so callers classify the original error.
func (e *UnsettledGraphError) Unwrap() error {
	return e.Err
}

// IsUnsettledGraphError reports whether err wraps an UnsettledGraphError.
func IsUnsettledGraphError(err error) bool {
	var unsettled *UnsettledGraphError
	return errors.As(err, &unsettled)
}

// Both patterns leave out the server's name, because the beads library calls a
// server that speaks its other protocol "BDP service" instead of "bd serve".
// They match lower-case text.
var (
	serverFaultPattern = regexp.MustCompile(`\bat \S+ answered 5\d\d\b`)
	// A plan that is too large also "exceeds" a limit, but one of items.
	answerTooLargePattern = regexp.MustCompile(`\bresponse from .* exceeds the \d+-byte limit\b`)
)

// unknownOutcomePhrases are the lower-case texts of a graph create that may
// have been written, as bd, the beads library and the stores word them.
var unknownOutcomePhrases = []string{
	// The connection or the process ended before the answer.
	"cannot reach bd serve",
	"cannot reach bdp service",
	"signal: killed",
	"signal: terminated",
	// The server reported success, but the answer can't be used.
	"parsing json",
	"missing ids for keys",
	"missing root id",
	"graph apply result is nil",
	"with an empty body",
	"with an empty value",
	"with no outcome",
	"which the v0 surface cannot express",
	"decoding the response from",
	"decoding the reply from",
	"bd serve returned",
	"bd serve bound",
	"bd serve answered a `revision`",
}

// graphCreateMayHaveLanded reports whether the store may have written the graph
// although the create returned err. Every 5xx answer counts: bd serve answers
// 500 when its own deadline cuts off a write that can still commit, and its 503
// doesn't say whether anything was written. A refusal as unsupported comes
// before the request is sent, so it is certain.
func graphCreateMayHaveLanded(err error) bool {
	if err == nil || beads.IsGraphApplyUnsupported(err) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || isTransientGraphApplyError(err) {
		return true
	}
	text := strings.ToLower(err.Error())
	return serverFaultPattern.MatchString(text) ||
		answerTooLargePattern.MatchString(text) ||
		slices.ContainsFunc(unknownOutcomePhrases, func(phrase string) bool { return strings.Contains(text, phrase) })
}

// graphRootKey returns the key that identifies a launch's root across creates,
// or "" for a recipe without one.
func graphRootKey(recipe *formula.Recipe) string {
	return strings.TrimSpace(recipe.Steps[0].Metadata[beadmeta.Graphv2RootKeyMetadataKey])
}

// graphSettleDeadline returns how long after its start a create of plan can
// still commit. Items are counted as bd counts them for its request.
func graphSettleDeadline(plan *beads.GraphApplyPlan) time.Duration {
	items := len(plan.Nodes) + len(plan.Edges)
	for _, node := range plan.Nodes {
		if node.ParentKey != "" || node.ParentID != "" {
			items++
		}
		if node.AssignAfterCreate && node.Assignee != "" {
			items++
		}
	}
	if items > graphSettleLargeItems {
		return graphSettleLargeWait
	}
	return graphSettleWait
}

// graphSettler finds, adopts and closes the roots that the creates of one
// launch left behind.
type graphSettler struct {
	store         beads.MoleculeTarget
	recipeName    string
	plan          *beads.GraphApplyPlan
	graphWorkflow bool
	rootNode      string
	rootKey       string
	opts          SettleOptions
}

// settledRoot is one live root with the launch's root key.
type settledRoot struct {
	id        string
	createdAt time.Time
	// idMapping maps the plan's node keys to bead IDs.
	idMapping map[string]string
	// complete means every step of the plan exists once and is fully wired.
	complete bool
	// started means a worker or the controller has already moved a step.
	started bool
}

// instantiateAfterUnknownCreate finishes a launch whose first graph create,
// begun at started, returned createErr without telling whether it wrote the
// graph. No create runs here before settle has ruled out the previous one.
func instantiateAfterUnknownCreate(ctx context.Context, store beads.MoleculeTarget, applier beads.GraphApplyStore, recipe *formula.Recipe, opts Options, rootKey string, started time.Time, createErr error) (*Result, error) {
	plan, graphWorkflow, rootNode, err := buildRecipeApplyPlan(recipe, opts)
	if err != nil {
		return nil, err
	}
	s := &graphSettler{
		store:         store,
		recipeName:    recipe.Name,
		plan:          plan,
		graphWorkflow: graphWorkflow,
		rootNode:      rootNode,
		rootKey:       rootKey,
		opts:          opts.Settle,
	}
	wait := graphSettleDeadline(plan)

	s.tracef("first create unknown err=%v", createErr)
	if result, err := s.settle(ctx, started.Add(wait), createErr); result != nil || err != nil {
		return result, err
	}

	started = s.opts.now()
	unknownErr := createErr
	result, createErr := instantiateViaGraphApply(ctx, applier, recipe, opts)
	unsupported := beads.IsGraphApplyUnsupported(createErr)
	switch {
	case createErr == nil:
		return s.keepOneRoot(ctx, result, unknownErr)
	case unsupported:
		// This create wrote nothing, and the first one is settled already.
		s.tracef("second create unsupported err=%v", createErr)
	case !graphCreateMayHaveLanded(createErr):
		return nil, s.createFailed(createErr)
	default:
		s.tracef("second create unknown err=%v", createErr)
		if result, err := s.settle(ctx, started.Add(wait), createErr); result != nil || err != nil {
			return result, err
		}
		unknownErr = createErr
	}

	s.tracef("creating the beads one by one")
	result, createErr = instantiateSequential(store, recipe, opts, unsupported)
	if createErr == nil {
		return s.keepOneRoot(ctx, result, unknownErr)
	}
	// The beads just written are in the store already, so there is nothing to
	// wait for: the zero deadline has passed.
	if result, err := s.settle(ctx, time.Time{}, createErr); result != nil || err != nil {
		return result, err
	}
	return nil, s.createFailed(createErr)
}

// settle learns what the create that returned createErr left behind. It
// returns the adopted root, or nil and no error once the deadline has passed
// with nothing of the launch left open, which allows another create. Any other
// outcome is an UnsettledGraphError.
func (s *graphSettler) settle(ctx context.Context, deadline time.Time, createErr error) (*Result, error) {
	notified := false
	for delay := graphSettleFirstPoll; ; delay = min(2*delay, graphSettleMaxPoll) {
		roots, lookupErr := s.liveRoots()
		if lookupErr != nil {
			s.tracef("lookup failed err=%v", lookupErr)
			lookupErr = fmt.Errorf("%w; then %w", createErr, lookupErr)
		} else if kept := rootToKeep(roots); kept != nil {
			return s.adopt(roots, kept, createErr)
		}

		remaining := deadline.Sub(s.opts.now())
		if remaining <= 0 {
			if lookupErr != nil {
				return nil, &UnsettledGraphError{RootKey: s.rootKey, Err: lookupErr}
			}
			s.tracef("no complete root at the deadline, incomplete=%d", len(roots))
			return nil, s.closeRootsExcept(roots, "", createErr)
		}
		if !notified {
			notified = true
			s.notify("the store did not confirm the graph create; waiting up to %s for root key %s", remaining.Round(time.Second), s.rootKey)
		}
		if err := s.opts.sleep(ctx, min(delay, remaining)); err != nil {
			if lookupErr == nil {
				lookupErr = createErr
			}
			return nil, &UnsettledGraphError{RootKey: s.rootKey, Err: fmt.Errorf("%w; then stopped waiting: %w", lookupErr, err)}
		}
	}
}

// keepOneRoot runs after a create succeeded that followed an unknown one, which
// returned createErr and may have landed late. It closes every other live root
// of the launch and returns the one it kept, which isn't always the one just
// created.
func (s *graphSettler) keepOneRoot(ctx context.Context, created *Result, createErr error) (*Result, error) {
	var roots []settledRoot
	delay := graphSettleFirstPoll
	for retries := 0; ; retries++ {
		var err error
		roots, err = s.liveRoots()
		if err == nil && !containsRoot(roots, created.RootID) {
			err = fmt.Errorf("the lookup did not return the new root %s", created.RootID)
		}
		if err == nil {
			break
		}
		if retries < duplicateCheckRetries && s.opts.sleep(ctx, delay) == nil {
			delay *= 2
			continue
		}
		s.notify("started root %s, but could not check for a second run with root key %s: %v", created.RootID, s.rootKey, err)
		return created, nil
	}
	kept := rootToKeep(roots)
	if kept != nil && kept.id != created.RootID {
		return s.adopt(roots, kept, createErr)
	}
	if err := s.closeRootsExcept(roots, created.RootID, createErr); err != nil {
		return nil, err
	}
	return created, nil
}

// adopt closes every other root and returns kept as the launch's result.
func (s *graphSettler) adopt(roots []settledRoot, kept *settledRoot, createErr error) (*Result, error) {
	if err := s.closeRootsExcept(roots, kept.id, createErr); err != nil {
		return nil, err
	}
	s.tracef("adopted root=%s", kept.id)
	return &Result{
		RootID:        kept.id,
		GraphWorkflow: s.graphWorkflow,
		IDMapping:     kept.idMapping,
		Created:       len(kept.idMapping),
	}, nil
}

// closeRootsExcept closes the subtree of every root but keepID. A root that
// can't be closed may still run, so it makes the launch unsettled. Closed roots
// are marked molecule_failed, because a drain looks up its item roots with the
// closed ones included and must not take one of these for the item's run.
func (s *graphSettler) closeRootsExcept(roots []settledRoot, keepID string, createErr error) error {
	var open []string
	var closeErr error
	for _, root := range roots {
		if root.id == keepID {
			continue
		}
		if _, err := sourceworkflow.CloseWorkflowSubtreeAs(s.store, root.id, beadmeta.OutcomeSkipped,
			sourceworkflow.WorkflowSubtreeClosedReason,
			map[string]string{beadmeta.MoleculeFailedMetadataKey: "true"}); err != nil {
			open = append(open, root.id)
			closeErr = errors.Join(closeErr, fmt.Errorf("closing root %s: %w", root.id, err))
			continue
		}
		s.tracef("closed root=%s complete=%t", root.id, root.complete)
	}
	if closeErr == nil {
		return nil
	}
	return &UnsettledGraphError{RootKey: s.rootKey, RootIDs: open, KeptID: keepID, Err: errors.Join(createErr, closeErr)}
}

// liveRoots reads every open workflow root with the launch's root key and its
// members. An error, partial results included, means that the answer is
// unknown, not that there is no root.
//
// The live handle reads the backing store, both tiers, and leaves a cache in
// front of it alone. A live List on the cache itself would take the rows in,
// and its next reconcile would then not announce them as created.
func (s *graphSettler) liveRoots() ([]settledRoot, error) {
	live := beads.HandlesFor(s.store).Live
	found, err := live.List(beads.ListQuery{
		Metadata: map[string]string{beadmeta.Graphv2RootKeyMetadataKey: s.rootKey},
	})
	if err != nil {
		return nil, fmt.Errorf("looking up root key %s: %w", s.rootKey, err)
	}
	roots := make([]settledRoot, 0, len(found))
	for _, bead := range found {
		if bead.Status == "closed" || !sourceworkflow.IsWorkflowRoot(bead) {
			continue
		}
		members, err := live.List(beads.ListQuery{
			Metadata:      map[string]string{beadmeta.RootBeadIDMetadataKey: bead.ID},
			IncludeClosed: true,
		})
		if err != nil {
			return nil, fmt.Errorf("listing the members of root %s: %w", bead.ID, err)
		}
		roots = append(roots, s.inspectRoot(bead, members))
	}
	return roots, nil
}

// inspectRoot compares a root with the plan. It ignores members whose step ref
// isn't in the plan: a run that has started adds attempts and fan-out members,
// and a failed one among them doesn't make the run incomplete.
func (s *graphSettler) inspectRoot(bead beads.Bead, members []beads.Bead) settledRoot {
	root := settledRoot{
		id:        bead.ID,
		createdAt: bead.CreatedAt,
		idMapping: map[string]string{s.rootNode: bead.ID},
		complete:  isWiredGraphBead(bead),
	}
	byStepRef := make(map[string][]beads.Bead, len(members))
	for _, member := range members {
		if member.ID == bead.ID {
			continue
		}
		if hasLeftOpen(member) {
			root.started = true
		}
		ref := member.Metadata[beadmeta.StepRefMetadataKey]
		byStepRef[ref] = append(byStepRef[ref], member)
	}
	for _, node := range s.plan.Nodes {
		if node.Key == s.rootNode {
			continue
		}
		matches := byStepRef[node.Metadata[beadmeta.StepRefMetadataKey]]
		if len(matches) != 1 || !isWiredGraphBead(matches[0]) {
			root.complete = false
			continue
		}
		root.idMapping[node.Key] = matches[0].ID
	}
	return root
}

// hasLeftOpen reports whether bead has moved from the status that a create
// gives it. Status alone doesn't say so: it reads bd's own statuses, such as
// blocked and deferred, as open.
func hasLeftOpen(bead beads.Bead) bool {
	return bead.Status != "open" || (bead.SourceStatus != "" && bead.SourceStatus != "open")
}

// isWiredGraphBead reports whether the create that wrote bead finished with it.
func isWiredGraphBead(bead beads.Bead) bool {
	return bead.Metadata[beadmeta.MoleculeFailedMetadataKey] != "true" &&
		bead.Metadata[beadmeta.InstantiatingMetadataKey] == ""
}

// rootToKeep chooses among the complete roots: one with a started step first,
// then the oldest. It returns nil when no root is complete.
func rootToKeep(roots []settledRoot) *settledRoot {
	var kept *settledRoot
	for i := range roots {
		root := &roots[i]
		if !root.complete {
			continue
		}
		if kept == nil || keepBefore(root, kept) {
			kept = root
		}
	}
	return kept
}

func keepBefore(a, b *settledRoot) bool {
	if a.started != b.started {
		return a.started
	}
	if !a.createdAt.Equal(b.createdAt) {
		return a.createdAt.Before(b.createdAt)
	}
	return a.id < b.id
}

func containsRoot(roots []settledRoot, id string) bool {
	for _, root := range roots {
		if root.id == id {
			return true
		}
	}
	return false
}

func (s *graphSettler) createFailed(err error) error {
	return fmt.Errorf("graph create for root key %s failed: %w", s.rootKey, err)
}

func (s *graphSettler) notify(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	s.tracef("%s", message)
	if s.opts.Notify != nil {
		s.opts.Notify(message)
	}
}

func (s *graphSettler) tracef(format string, args ...any) {
	graphApplyTracef("graph-settle recipe=%s key=%s %s", s.recipeName, s.rootKey, fmt.Sprintf(format, args...))
}
