package kmon

import (
	"context"
	"sync"
	"testing"
	"time"
)

// Use real context cancellation and AfterFunc stop semantics, but drive
// deadline expiry from the test instead of the wall clock.
type manualDeadline struct {
	context.Context
	deadline time.Time
	expire   context.CancelCauseFunc
	entered  chan struct{}
	stopped  chan struct{}
	done     chan struct{}
	gate     <-chan struct{}
}

func (d *manualDeadline) Deadline() (time.Time, bool) { return d.deadline, true }

func (d *manualDeadline) Err() error {
	err := d.Context.Err()
	if err != nil && context.Cause(d.Context) == context.DeadlineExceeded {
		return context.DeadlineExceeded
	}
	return err
}

type manualClock struct {
	mu     sync.Mutex
	now    time.Time
	active map[*manualDeadline]struct{}
}

func useManualClock(m *Monitor) *manualClock {
	c := &manualClock{
		now:    time.Unix(1_700_000_000, 0),
		active: make(map[*manualDeadline]struct{}),
	}
	m.clock.now = c.read
	m.clock.schedule = c.schedule
	return c
}

func (c *manualClock) Now() time.Time { return c.read() }

func (c *manualClock) read() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) registrations() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.active)
}

func (c *manualClock) schedule(parent context.Context, deadline time.Time, notify func()) (context.Context, context.CancelFunc, func() bool) {
	ctx, cancel := context.WithCancelCause(parent)
	d := &manualDeadline{
		Context: ctx, deadline: deadline, expire: cancel,
		entered: make(chan struct{}), stopped: make(chan struct{}), done: make(chan struct{}),
	}
	c.mu.Lock()
	c.active[d] = struct{}{}
	due := !c.now.Before(deadline)
	c.mu.Unlock()
	if due {
		cancel(context.DeadlineExceeded)
	}
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		gate := d.gate
		c.mu.Unlock()
		close(d.entered)
		if gate != nil {
			<-gate
		}
		notify()
		close(d.done)
	})
	cancelChild := func() {
		c.mu.Lock()
		delete(c.active, d)
		c.mu.Unlock()
		cancel(context.Canceled)
	}
	stopHook := func() bool {
		defer close(d.stopped)
		if !stop() {
			return false
		}
		close(d.done)
		return true
	}
	return d, cancelChild, stopHook
}

func (c *manualClock) advance(t *testing.T, by time.Duration) {
	t.Helper()
	c.advancePaused(t, by)()
}

// Cancel due children immediately, but let the test choose when their
// notifications can enter the monitor. Never wait while holding the clock.
func (c *manualClock) advancePaused(t *testing.T, by time.Duration) func() {
	t.Helper()
	gate := make(chan struct{})
	var due []*manualDeadline
	c.mu.Lock()
	c.now = c.now.Add(by)
	for d := range c.active {
		if d.gate == nil && !c.now.Before(d.deadline) {
			d.gate = gate
			due = append(due, d)
		}
	}
	c.mu.Unlock()
	for _, d := range due {
		d.expire(context.DeadlineExceeded)
	}
	return sync.OnceFunc(func() {
		close(gate)
		for _, d := range due {
			await(t, d.done)
		}
	})
}
