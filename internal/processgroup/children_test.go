package processgroup

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestChildrenKillAllEndsOnlyListedChildren(t *testing.T) {
	var c Children
	var gone, first, second atomic.Int32
	c.Add(func() { gone.Add(1) })()
	c.Add(func() { first.Add(1) })
	c.KillAll()
	removeSecond := c.Add(func() { second.Add(1) })
	if gone.Load() != 0 || first.Load() != 1 || second.Load() != 0 {
		t.Fatalf("kills = %d, %d, %d; want 0, 1, 0", gone.Load(), first.Load(), second.Load())
	}
	removeSecond()
	removeSecond()
}

func TestChildrenKillAllDoesNotWaitForOneChildToKillTheNext(t *testing.T) {
	var c Children
	var both sync.WaitGroup
	both.Add(2)
	// Each kill waits until the other one runs too, so this hangs if the
	// children are ended one after another.
	kill := func() { both.Done(); both.Wait() }
	c.Add(kill)
	c.Add(kill)
	c.KillAll()
}

func TestChildrenCloseEndsLateChildren(t *testing.T) {
	var c Children
	c.Close()
	killed := false
	c.Add(func() { killed = true })()
	if !killed {
		t.Fatal("a child added after Close was left running")
	}
}
