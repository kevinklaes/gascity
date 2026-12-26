package beads

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gastownhall/gascity/internal/processgroup"
)

const (
	// boundedExecReapGrace is how long a killed child gets to be reaped before
	// its caller stops waiting for it. It covers the command's own WaitDelay.
	boundedExecReapGrace = 5 * time.Second
	// boundedExecUnreapedLimit caps the children of one store that were killed
	// but have not exited. A child the kernel cannot end (blocked on a hung
	// drive, for example) must not be joined by a new one on every retry.
	boundedExecUnreapedLimit = 4
	// boundedExecWaitDelay bounds the wait for output pipes that a descendant
	// still holds after the child itself was killed.
	boundedExecWaitDelay = 2 * time.Second
)

// errChildNotReaped reports a child that was still not reaped when the grace
// after its kill ran out.
var errChildNotReaped = errors.New("child did not exit after it was killed")

// CommandTimeoutError reports a command that hit a time limit set by gc.
// Decisions about a timeout use this type rather than the text, because a
// server's own "i/o timeout" reads alike and means something else.
type CommandTimeoutError struct {
	// Limit is the budget the command had.
	Limit time.Duration
	// CallerDeadline is true when the limit came from the caller's context and
	// not from the command's own timeout.
	CallerDeadline bool
}

func (e *CommandTimeoutError) Error() string {
	if e.CallerDeadline {
		return fmt.Sprintf("timed out after %s (caller deadline)", e.Limit)
	}
	return fmt.Sprintf("timed out after %s", e.Limit)
}

// UnreapedChildrenError reports a command that was not started because too many
// earlier children of the same store were killed and have still not exited.
type UnreapedChildrenError struct {
	// Store is the store's folder.
	Store string
	// Count is the number of children that have not exited.
	Count int
}

func (e *UnreapedChildrenError) Error() string {
	return fmt.Sprintf("bd not started for %s: %d earlier calls timed out after their limit and have not exited", e.Store, e.Count)
}

// isStoreNotAnswering reports whether a call failed because its store doesn't
// answer, as opposed to an answer that is an error.
func isStoreNotAnswering(err error) bool {
	var timeout *CommandTimeoutError
	var unreaped *UnreapedChildrenError
	var silent *StoreSilentError
	return errors.As(err, &timeout) || errors.As(err, &unreaped) || errors.As(err, &silent)
}

// boundedExec runs commands so that the caller always gets control back a few
// seconds after the context ends, whether or not the child can be reaped.
type boundedExec struct {
	grace time.Duration
	limit int
	// wait reaps a started command. Tests replace it with a wait that never ends.
	wait func(*exec.Cmd) error

	mu       sync.Mutex
	unreaped map[string]int
}

func newBoundedExec() *boundedExec {
	return &boundedExec{
		grace:    boundedExecReapGrace,
		limit:    boundedExecUnreapedLimit,
		wait:     (*exec.Cmd).Wait,
		unreaped: make(map[string]int),
	}
}

// bdBoundedExec is shared by every bd call of the process, so that the cap on
// unreaped children holds across store handles of the same folder.
var bdBoundedExec = newBoundedExec()

type boundedExecResult struct {
	stdout []byte
	stderr string
	err    error
	// started is true when there was a child, however it ended.
	started bool
	// exited is true when the child ended by itself, with whatever status.
	exited bool
}

// admit reports whether a new child may be started for store.
func (b *boundedExec) admit(store string) error {
	if store == "" {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if n := b.unreaped[store]; n >= b.limit {
		return &UnreapedChildrenError{Store: store, Count: n}
	}
	return nil
}

func (b *boundedExec) addUnreaped(store string, delta int) {
	if store == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.unreaped[store] += delta
	if b.unreaped[store] <= 0 {
		delete(b.unreaped, store)
	}
}

// run starts cmd and waits for it. cmd must come from exec.CommandContext with
// the same ctx. The start belongs to the bounded part, because entering a
// working folder on a hung drive blocks there. An empty store is not counted.
//
// The output buffers belong to the goroutine: an abandoned child may still
// write to them, so they reach the caller only through a finished result.
func (b *boundedExec) run(ctx context.Context, store string, cmd *exec.Cmd) boundedExecResult {
	cmd.WaitDelay = boundedExecWaitDelay
	prepareCommandForTimeout(cmd)
	cmd.Cancel = func() error { return killCommandTree(cmd) }

	done := make(chan boundedExecResult, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Start()
		if err == nil {
			remove := processgroup.Default.Add(func() { _ = killCommandTree(cmd) })
			err = b.wait(cmd)
			remove()
		}
		done <- boundedExecResult{
			stdout:  stdout.Bytes(),
			stderr:  stderr.String(),
			err:     err,
			started: cmd.ProcessState != nil,
			exited:  cmd.ProcessState != nil && cmd.ProcessState.Exited(),
		}
	}()

	select {
	case res := <-done:
		return res
	case <-ctx.Done():
	}
	grace := time.NewTimer(b.grace)
	defer grace.Stop()
	select {
	case res := <-done:
		return res
	case <-grace.C:
	}
	b.addUnreaped(store, 1)
	go func() {
		<-done
		b.addUnreaped(store, -1)
	}()
	return boundedExecResult{err: fmt.Errorf("%w: %w", ctx.Err(), errChildNotReaped)}
}

// storeFolderOf names the store a bd child works on: BEADS_DIR of its final
// environment, else .beads in its working folder. GC_RIG is no substitute,
// because a city's runner also runs in the folders of its rigs.
func storeFolderOf(dir string, environ []string) string {
	folder, _ := effectiveEnvValue(environ, nil, "BEADS_DIR")
	if folder = strings.TrimSpace(folder); folder == "" {
		if dir == "" {
			return ""
		}
		folder = filepath.Join(dir, ".beads")
	}
	if !filepath.IsAbs(folder) && dir != "" {
		folder = filepath.Join(dir, folder)
	}
	return resolvedStoreFolders.resolve(folder)
}

// storeFolderCache remembers which real folder a store path leads to. Resolving
// links reads the file system, which may be the very thing that hangs, so a
// lookup is bounded and a known answer is never looked up again.
type storeFolderCache struct {
	limit  time.Duration
	lookup func(string) (string, error)

	mu    sync.Mutex
	known map[string]string
}

var resolvedStoreFolders = &storeFolderCache{
	limit:  time.Second,
	lookup: filepath.EvalSymlinks,
	known:  make(map[string]string),
}

// ResolveStoreFolder returns the real folder behind a store's or a city's path,
// as StoreOutage names it. It never waits long: on a drive that hangs it returns
// the path itself.
func ResolveStoreFolder(folder string) string { return resolvedStoreFolders.resolve(folder) }

func (c *storeFolderCache) resolve(folder string) string {
	folder = filepath.Clean(folder)
	c.mu.Lock()
	real, ok := c.known[folder]
	c.mu.Unlock()
	if ok {
		return real
	}
	found := make(chan string, 1)
	go func() {
		// A store that does not exist yet has a parent that does. That answer
		// isn't kept: the folder may still be created as a link.
		if real, err := c.lookup(folder); err == nil {
			c.remember(folder, real)
			found <- real
			return
		}
		if parent, err := c.lookup(filepath.Dir(folder)); err == nil {
			found <- filepath.Join(parent, filepath.Base(folder))
			return
		}
		found <- folder
	}()
	timer := time.NewTimer(c.limit)
	defer timer.Stop()
	select {
	case real := <-found:
		return real
	case <-timer.C:
		// Kept, so that a hung drive costs one lookup and not one per call.
		return c.remember(folder, folder)
	}
}

// remember keeps the first answer for folder, so that one store never changes
// its name while calls to it are being counted.
func (c *storeFolderCache) remember(folder, real string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if known, ok := c.known[folder]; ok {
		return known
	}
	c.known[folder] = real
	return real
}
