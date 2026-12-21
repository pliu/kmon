package kmon

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type bufferCounts struct {
	accepted, outstanding, peak int
	callbacks, acknowledged     int
}

func (b *bufferCounts) accept() {
	b.accepted++
	b.outstanding++
	b.peak = max(b.peak, b.outstanding)
}

type bufferSnapshot struct {
	total     bufferCounts
	partition [3]bufferCounts
	waits     int
}

// outageClient adds one shared buffer to probeClient's record capture,
// serialized callbacks and polling barrier. Its state uses probeClient.mu.
type outageClient struct {
	*probeClient
	capacity int
	buffer   bufferSnapshot
	space    chan struct{}
}

func newOutageClient(capacity int) *outageClient {
	return &outageClient{probeClient: newProbeClient(), capacity: capacity}
}

func (c *outageClient) snapshot() bufferSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buffer
}

func (c *outageClient) acquire(ctx context.Context, p int32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.buffer.total.outstanding == c.capacity {
		c.buffer.waits++
	}
	for c.buffer.total.outstanding == c.capacity {
		if c.space == nil {
			c.space = make(chan struct{})
		}
		space := c.space
		c.mu.Unlock()
		select {
		case <-space:
		case <-ctx.Done():
		}
		c.mu.Lock()
		if ctx.Err() != nil {
			return false
		}
	}
	c.buffer.total.accept()
	c.buffer.partition[p].accept()
	return true
}

func (c *outageClient) Produce(ctx context.Context, r *kgo.Record, callback func(*kgo.Record, error)) {
	p := r.Partition
	if !c.acquire(ctx, p) {
		c.callbackMu.Lock()
		defer c.callbackMu.Unlock()
		callback(r, ctx.Err())
		return
	}

	// probeClient holds callbackMu around this entire function, even on
	// replay. Like franz-go, keep the slot occupied until the callback exits.
	released := false
	c.probeClient.Produce(ctx, r, func(record *kgo.Record, err error) {
		timely := ctx.Err() == nil && err == nil
		callback(record, err)

		c.mu.Lock()
		defer c.mu.Unlock()
		for _, counts := range []*bufferCounts{&c.buffer.total, &c.buffer.partition[p]} {
			counts.callbacks++
			if !released {
				counts.outstanding--
				if timely {
					counts.acknowledged++
				}
			}
		}
		if !released && c.space != nil {
			close(c.space)
			c.space = nil
		}
		released = true
	})
}
