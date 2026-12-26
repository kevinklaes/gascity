package processgroup

import (
	"os/exec"
	"sync"
)

// Children is a list of running child commands, each with the function that
// ends it. A process that is about to die uses it to take its children along:
// children in process groups of their own don't get a signal sent to the
// parent's group.
//
// Only commands that were added are ever ended. The process table isn't
// searched.
type Children struct {
	mu     sync.Mutex
	nextID int
	kills  map[int]func()
	closed bool
}

// Default is the list for the current process.
var Default Children

// Add lists a started child. kill must end it and may take a moment. The
// returned function takes the child off the list and is called once the child
// was waited for. On a closed list, kill runs at once.
func (c *Children) Add(kill func()) (remove func()) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		kill()
		return func() {}
	}
	defer c.mu.Unlock()
	if c.kills == nil {
		c.kills = make(map[int]func())
	}
	id := c.nextID
	c.nextID++
	c.kills[id] = kill
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.kills, id)
	}
}

// Run starts cmd, lists it while it runs and waits for it, like cmd.Run.
func (c *Children) Run(cmd *exec.Cmd, kill func()) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	defer c.Add(kill)()
	return cmd.Wait()
}

// KillAll ends every listed child and returns when all kill functions have.
// Children started later are listed as usual.
func (c *Children) KillAll() {
	c.killAll(false)
}

// Close is KillAll for a process that is about to die: a child added from now
// on is ended at once.
func (c *Children) Close() {
	c.killAll(true)
}

func (c *Children) killAll(closing bool) {
	c.mu.Lock()
	c.closed = c.closed || closing
	kills := make([]func(), 0, len(c.kills))
	for _, kill := range c.kills {
		kills = append(kills, kill)
	}
	c.mu.Unlock()

	var wg sync.WaitGroup
	for _, kill := range kills {
		wg.Go(kill)
	}
	wg.Wait()
}
