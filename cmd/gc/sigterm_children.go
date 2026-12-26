package main

import (
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gastownhall/gascity/internal/processgroup"
)

// sigtermAction is what gc does with its bd children when it gets SIGTERM.
type sigtermAction int

const (
	// sigtermDie ends the children, then gc dies from the signal. It applies to
	// every command that doesn't claim another action.
	sigtermDie sigtermAction = iota
	// sigtermEndChildren ends the children and leaves the rest to the command's
	// own handler.
	sigtermEndChildren
	// sigtermLeave leaves everything to the command's own handler.
	sigtermLeave
)

// sigtermChildGrace is how long a child's process group gets to exit on SIGTERM
// before it is killed. It stays below the grace that an order script gets, so
// that a gc inside one finishes this before it is killed itself.
const sigtermChildGrace = time.Second

// sigtermClaims counts the running commands that handle SIGTERM themselves.
var sigtermClaims struct {
	mu    sync.Mutex
	count [sigtermLeave + 1]int
}

// claimSigterm declares that the caller handles SIGTERM itself, until release
// is called. Every signal.Notify for SIGTERM in this package needs a claim;
// TestSigtermHandlersAreClaimed checks that.
func claimSigterm(action sigtermAction) (release func()) {
	sigtermClaims.mu.Lock()
	defer sigtermClaims.mu.Unlock()
	sigtermClaims.count[action]++
	return sync.OnceFunc(func() {
		sigtermClaims.mu.Lock()
		defer sigtermClaims.mu.Unlock()
		sigtermClaims.count[action]--
	})
}

func currentSigtermAction() sigtermAction {
	sigtermClaims.mu.Lock()
	defer sigtermClaims.mu.Unlock()
	for action := sigtermLeave; action > sigtermDie; action-- {
		if sigtermClaims.count[action] > 0 {
			return action
		}
	}
	return sigtermDie
}

// endChildrenOnSIGTERM keeps bd children from outliving a gc that is told to
// stop. They run in process groups of their own, so a signal to gc's group
// doesn't reach them, and only Linux can tie a child's life to its parent's.
func endChildrenOnSIGTERM() {
	if signal.Ignored(syscall.SIGTERM) {
		return
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	go func() {
		for range signals {
			switch currentSigtermAction() {
			case sigtermLeave:
			case sigtermEndChildren:
				processgroup.Default.KillAll()
			default:
				processgroup.Default.Close()
				dieFromSIGTERM()
			}
		}
	}()
}

// dieFromSIGTERM restores the default action and sends the signal again, so
// that the parent sees the same exit status as without a handler.
func dieFromSIGTERM() {
	signal.Reset(syscall.SIGTERM)
	_ = syscall.Kill(os.Getpid(), syscall.SIGTERM) // can't fail for the own process
}

// runChildProcess runs cmd, which shares gc's process group, and kills it when
// gc gets SIGTERM.
func runChildProcess(cmd *exec.Cmd) error {
	return processgroup.Default.Run(cmd, func() { _ = cmd.Process.Kill() })
}

// runChildGroup runs cmd, the leader of its own process group, and ends the
// group when gc gets SIGTERM. The group gets SIGTERM first, because a script in
// it may have started another gc that has children of its own.
func runChildGroup(cmd *exec.Cmd) error {
	return processgroup.Default.Run(cmd, func() {
		_ = processgroup.TerminateCommand(cmd, 0, sigtermChildGrace, processgroup.Options{})
	})
}
