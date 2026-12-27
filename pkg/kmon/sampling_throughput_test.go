//go:build throughput

package kmon_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/kmon"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Use only exported symbols, and look metrics up by name, so this file also
// builds against revisions that have no batch counters.

const (
	throughputTopic   = "throughput"
	throughputSettle  = time.Second
	throughputWindow  = 6 * time.Second
	throughputTimeout = 10 * time.Second
	throughputMargin  = 0.02
)

func TestSamplingThroughput(t *testing.T) {
	for _, tc := range []struct {
		partitions int
		period     time.Duration
	}{
		{3, time.Millisecond},
		{100, time.Millisecond},
		{300, time.Millisecond},
		{600, time.Millisecond},
		{300, 10 * time.Millisecond},
	} {
		name := fmt.Sprintf("%dx%s", tc.partitions, tc.period)
		t.Run(name, func(t *testing.T) {
			measureThroughput(t, name, tc.partitions, tc.period)
		})
	}
}

func measureThroughput(t *testing.T, name string, partitions int, period time.Duration) {
	client := &throughputClient{ready: make(chan struct{}, 1)}
	m := kmon.NewMonitorWithClients(client, throughputTopic, client, "throughput-"+name, partitions, period, time.Minute, false)
	initial := takeThroughputSnapshot(t, client)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Start(ctx)
	}()
	stop := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(throughputTimeout):
			require.FailNow(t, "monitor did not stop")
		}
	}
	t.Cleanup(stop)

	// The unscheduled initial batch accounts for the first call per partition.
	require.Eventually(t, func() bool {
		return client.produceCalls() >= 2*partitions
	}, throughputTimeout, 10*time.Millisecond, "no scheduled batch after warmup")
	time.Sleep(throughputSettle)
	before := takeThroughputSnapshot(t, client)
	time.Sleep(throughputWindow)
	after := takeThroughputSnapshot(t, client)
	stop()
	final := takeThroughputSnapshot(t, client)

	elapsed := after.at.Sub(before.at)
	requested := float64(elapsed) / float64(period)
	calls := float64(after.calls - before.calls)
	rejected := after.failures["local_rejection"] - before.failures["local_rejection"]
	delivered, hasDelivered := counterDelta(before.delivered, after.delivered)
	missed, hasMissed := counterDelta(before.missed, after.missed)

	accounting, deliveredText, missedText := "unavailable", "unavailable", "unavailable"
	if hasDelivered {
		deliveredText = fmt.Sprintf("%.0f", delivered)
	}
	if hasMissed {
		missedText = fmt.Sprintf("%.0f", missed)
	}
	if hasDelivered && hasMissed {
		accounting = "checked"
	} else if hasDelivered || hasMissed {
		accounting = "incomplete"
	}
	// Log before checking, so a failed case still leaves its result.
	t.Logf("throughput case=%s elapsed_seconds=%.3f requested_batches=%.0f delivered_batches=%s missed_batches=%s produce_calls=%.0f local_rejections=%.0f probes_per_second=%.0f accounting=%s",
		name, elapsed.Seconds(), requested, deliveredText, missedText, calls, rejected, calls/elapsed.Seconds(), accounting)

	require.Positive(t, calls, "no probes were produced")
	require.Greater(t, after.consumed, before.consumed, "no probes were consumed")
	// Cover the whole run, including warmup and shutdown.
	for _, cause := range []string{"expiration", "callback_error"} {
		require.Equal(t, initial.failures[cause], final.failures[cause], "%s failures", cause)
	}
	require.Equal(t, hasDelivered, hasMissed, "only one of the two batch counters exists")
	if accounting == "checked" {
		require.Positive(t, delivered, "no batches were delivered")
		require.InEpsilon(t, requested, delivered+missed, throughputMargin, "delivered plus missed batches")
		require.InEpsilon(t, delivered*float64(partitions), calls+rejected, throughputMargin, "probes in delivered batches")
	}
}

type throughputSnapshot struct {
	at        time.Time
	calls     int
	consumed  float64
	delivered *float64 // Nil when the metric does not exist.
	missed    *float64
	failures  map[string]float64 // By cause, across all partitions.
}

func takeThroughputSnapshot(t *testing.T, client *throughputClient) throughputSnapshot {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	// Gathering takes a moment. Read the clock and the calls together, since
	// the reported rate depends on both.
	s := throughputSnapshot{at: time.Now(), calls: client.produceCalls(), failures: make(map[string]float64)}
	for _, family := range families {
		var total float64
		for _, metric := range family.GetMetric() {
			total += metric.GetCounter().GetValue()
		}
		switch family.GetName() {
		case "kmon_sample_batches_total":
			s.delivered = &total
		case "kmon_missed_sample_batches_total":
			s.missed = &total
		case "kmon_consume_message_count":
			s.consumed = total
		case "kmon_produce_message_failures_by_cause_total":
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "cause" {
						s.failures[label.GetValue()] += metric.GetCounter().GetValue()
					}
				}
			}
		}
	}
	return s
}

func counterDelta(before, after *float64) (float64, bool) {
	if before == nil || after == nil {
		return 0, false
	}
	return *after - *before, true
}

// throughputClient acknowledges every probe inline and hands it back to the
// consumer. Any cost here hides changes in the monitor, so each call takes the
// lock once.
type throughputClient struct {
	// Holds one token whenever queued becomes nonempty. PollFetches takes the
	// token before emptying the queue, so sending one never blocks.
	ready chan struct{}

	mu     sync.Mutex
	calls  int
	queued []*kgo.Record
}

func (c *throughputClient) Produce(_ context.Context, record *kgo.Record, callback func(*kgo.Record, error)) {
	record.Timestamp = time.Now()
	c.mu.Lock()
	c.calls++
	c.queued = append(c.queued, record)
	first := len(c.queued) == 1
	c.mu.Unlock()
	if first {
		c.ready <- struct{}{}
	}
	callback(record, nil)
}

func (c *throughputClient) PollFetches(ctx context.Context) kgo.Fetches {
	select {
	case <-ctx.Done():
		return nil
	case <-c.ready:
	}
	c.mu.Lock()
	records := c.queued
	c.queued = make([]*kgo.Record, 0, len(records))
	c.mu.Unlock()
	// The monitor reads the partition from each record, so skip grouping them.
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{
		Topic:      throughputTopic,
		Partitions: []kgo.FetchPartition{{Records: records}},
	}}}}
}

func (c *throughputClient) Close() {}

func (c *throughputClient) produceCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}
