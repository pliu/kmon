package kmon

import (
	"bytes"
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/clients"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// MockKgoClient is a mock implementation of the KgoClient interface
type MockKgoClient struct {
	clients.KgoClient
}

func (m *MockKgoClient) Produce(context.Context, *kgo.Record, func(*kgo.Record, error)) {}

func (m *MockKgoClient) PollFetches(ctx context.Context) kgo.Fetches {
	return kgo.Fetches{}
}

func (m *MockKgoClient) Close() {}

type submissionMode int

const (
	inlineSuccess submissionMode = iota
	inlineError
	holdCallback
	blockSubmission
)

type capturedProbe struct {
	record   kgo.Record
	complete func(*kgo.Record, error)
	ctx      context.Context
	returned <-chan struct{}
}

type probeClient struct {
	mode             [3]submissionMode
	probes           chan capturedProbe
	polling          chan struct{}
	fetches          chan kgo.Fetches
	consumerDone     chan struct{}
	beforePollReturn func()
	callbackMu       sync.Mutex

	mu            sync.Mutex
	calls         [3]int
	polls         int
	active        int
	activeAtClose int
	closes        int
	onClose       func()
}

func newProbeClient() *probeClient {
	return &probeClient{
		probes:       make(chan capturedProbe, 16),
		polling:      make(chan struct{}, 1),
		fetches:      make(chan kgo.Fetches, 1),
		consumerDone: make(chan struct{}),
	}
}

func (c *probeClient) invokeCallback(callback func(*kgo.Record, error), r *kgo.Record, err error) {
	c.callbackMu.Lock()
	defer c.callbackMu.Unlock()
	callback(r, err)
}

func (c *probeClient) Produce(ctx context.Context, r *kgo.Record, callback func(*kgo.Record, error)) {
	c.mu.Lock()
	c.active++
	c.calls[r.Partition]++
	c.mu.Unlock()
	returned := make(chan struct{})
	defer close(returned)
	defer c.leaveCall()

	record := *r
	record.Key = bytes.Clone(r.Key)
	record.Value = bytes.Clone(r.Value)
	probe := capturedProbe{record: record, ctx: ctx, returned: returned, complete: func(returned *kgo.Record, err error) {
		c.invokeCallback(callback, returned, err)
	}}

	mode := c.mode[record.Partition]
	switch mode {
	case inlineSuccess:
		probe.complete(r, nil)
	case inlineError:
		probe.complete(&kgo.Record{Partition: 0}, kgo.ErrMaxBuffered)
	}
	// Receiving the event is a completion barrier for inline callbacks
	// (which cancel ctx) and an entry barrier for a blocked submission.
	select {
	case c.probes <- probe:
	default:
		select {
		case c.probes <- probe:
		case <-ctx.Done():
			return
		}
	}
	if mode == blockSubmission {
		<-ctx.Done()
		probe.complete(r, ctx.Err())
	}
}

func (c *probeClient) PollFetches(ctx context.Context) kgo.Fetches {
	c.mu.Lock()
	c.active++
	c.polls++
	c.mu.Unlock()
	defer c.leaveCall()
	select {
	case c.polling <- struct{}{}:
	case <-ctx.Done():
		return nil
	}
	select {
	case batch := <-c.fetches:
		if c.beforePollReturn != nil {
			c.beforePollReturn()
		}
		return batch
	case <-ctx.Done():
		return nil
	}
}

func (c *probeClient) leaveCall() {
	c.mu.Lock()
	c.active--
	c.mu.Unlock()
}

func (c *probeClient) Close() {
	c.mu.Lock()
	c.activeAtClose = c.active
	c.closes++
	onClose := c.onClose
	c.mu.Unlock()
	if onClose != nil {
		onClose()
	}
}

func (c *probeClient) requireClosed(t *testing.T, calls [3]int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.Equal(t, 1, c.closes)
	require.Zero(t, c.activeAtClose)
	require.Zero(t, c.active)
	require.Equal(t, calls, c.calls)
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for monitor work")
		var zero T
		return zero
	}
}

func (c *probeClient) takeProbes(t *testing.T, n int) map[int]capturedProbe {
	t.Helper()
	probes := make(map[int]capturedProbe)
	for range n {
		probe := await(t, c.probes)
		p := int(probe.record.Partition)
		require.NotContains(t, probes, p)
		probes[p] = probe
	}
	return probes
}

func runPromptly(t *testing.T, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	await(t, done)
}

func startTestPublisher(t *testing.T, m *Monitor) (context.Context, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var stop func()
	cleanup := sync.OnceFunc(func() {
		cancel()
		runPromptly(t, stop)
	})
	t.Cleanup(cleanup)
	stop = m.startPublishing(ctx)
	return ctx, cleanup
}

func (c *probeClient) holdCallbacks() {
	c.mode = [3]submissionMode{holdCallback, holdCallback, holdCallback}
}

// Skip Start's warmup and tickers. The publisher's cleanup cancels the
// shared context and joins both the workers and the consumer.
func (c *probeClient) startTestConsumer(t *testing.T, m *Monitor) context.Context {
	t.Helper()
	ctx, _ := startTestPublisher(t, m)
	c.startConsumerLoop(m, ctx)
	await(t, c.polling)
	return ctx
}

func (c *probeClient) startConsumerLoop(m *Monitor, ctx context.Context) {
	m.work.Add(1)
	go func() {
		defer m.work.Done()
		defer close(c.consumerDone)
		m.consumeLoop(ctx)
	}()
}

func (c *probeClient) sendFetches(t *testing.T, batch kgo.Fetches) {
	t.Helper()
	select {
	case c.fetches <- batch:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out sending fetches")
	}
}

func (c *probeClient) deliver(t *testing.T, topic string, records []*kgo.Record) {
	t.Helper()
	partitions := make([]kgo.FetchPartition, len(records))
	for i, record := range records {
		partitions[i] = kgo.FetchPartition{Partition: record.Partition, Records: []*kgo.Record{record}}
	}
	c.sendFetches(t, kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: partitions}}}})
	await(t, c.polling) // The next poll follows processing of the entire batch.
}

type produceCounts struct {
	success [3]int
	failure [3]int
}

func readCounter(t *testing.T, counter prometheus.Counter) int {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, counter.Write(&metric))
	return int(metric.GetCounter().GetValue())
}

func readProduceCounts(t *testing.T) produceCounts {
	t.Helper()
	var counts produceCounts
	for p := range 3 {
		label := strconv.Itoa(p)
		counts.success[p] = readCounter(t, ProduceMessageCount.WithLabelValues(label))
		counts.failure[p] = readCounter(t, ProduceMessageFailureCount.WithLabelValues(label))
	}
	return counts
}

func requireProduceDeltas(t *testing.T, m *Monitor, before produceCounts, successes, failures [3]int) {
	t.Helper()
	before.check(t, m, readProduceCounts(t), successes, failures)
}

func (before produceCounts) check(t *testing.T, m *Monitor, after produceCounts, successes, failures [3]int) {
	t.Helper()
	if m.isMirror {
		successes = [3]int{successes[0] + successes[1] + successes[2]}
		failures = [3]int{failures[0] + failures[1] + failures[2]}
		require.Len(t, m.producerAckStats, 1)
	} else {
		require.Len(t, m.producerAckStats, 3)
	}
	before.checkDeltas(t, after, successes, failures)
	for p, samples := range m.producerAckStats {
		require.Equal(t, successes[p], samples.Len(), "acknowledgements on label %d", p)
	}
}

func (before produceCounts) checkDeltas(t *testing.T, after produceCounts, successes, failures [3]int) {
	t.Helper()
	for p := range 3 {
		require.Equal(t, successes[p], after.success[p]-before.success[p], "successes on label %d", p)
		require.Equal(t, failures[p], after.failure[p]-before.failure[p], "failures on label %d", p)
	}
}

type monitorHarness struct {
	monitor  *Monitor
	producer *probeClient
	consumer *probeClient
	before   produceCounts
	warming  <-chan time.Duration
	timer    *time.Timer
	ctx      context.Context
	cancel   context.CancelFunc
}

func newMonitorHarness(t *testing.T, mirror bool) *monitorHarness {
	t.Helper()
	producer := newProbeClient()
	producer.holdCallbacks()
	consumer := producer
	if mirror {
		consumer = newProbeClient()
	}
	m := NewMonitorWithClients(producer, "source", consumer, "id", 3, time.Hour, 5*time.Minute, mirror)
	warming, timer := controlWarmup(t, m)
	ctx, cancel := context.WithCancel(context.Background())
	return &monitorHarness{
		monitor: m, producer: producer, consumer: consumer, before: readProduceCounts(t),
		warming: warming, timer: timer, ctx: ctx, cancel: cancel,
	}
}

func controlWarmup(t *testing.T, m *Monitor) (<-chan time.Duration, *time.Timer) {
	t.Helper()
	warming := make(chan time.Duration, 1)
	timer := time.NewTimer(time.Hour)
	t.Cleanup(func() { timer.Stop() })
	m.clock.warmupTimer = func(d time.Duration) *time.Timer {
		warming <- d
		return timer
	}
	return warming, timer
}

func (h *monitorHarness) start(t *testing.T) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	t.Cleanup(func() {
		h.cancel()
		await(t, done)
	})
	go func() {
		h.monitor.Start(h.ctx)
		close(done)
	}()
	return done
}

func (h *monitorHarness) finishWarmup(t *testing.T) {
	t.Helper()
	require.Equal(t, 3*time.Second, await(t, h.warming))
	for _, probe := range h.producer.takeProbes(t, 3) {
		probe.complete(&probe.record, nil)
	}
	h.timer.Reset(0)
	await(t, h.consumer.polling)
	h.monitor.publishProbeBatch(h.ctx)
}
