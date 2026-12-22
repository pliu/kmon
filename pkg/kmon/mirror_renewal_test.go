package kmon

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func testMirrorRenewal(t *testing.T) {
	h := newMonitorHarness(t, true)
	m := h.monitor
	m.consumerTopic = "destination"
	clock := useManualClock(m)
	holdPollDelays(m) // Mixed batches must not wait.
	capture := captureIncidents(m)
	next, last := newProbeClient(), newProbeClient()
	var samplesAtRenewal []int
	m.consumerFactory = func() (clients.KgoClient, error) {
		samplesAtRenewal = append(samplesAtRenewal, m.e2eStats[0].Len())
		if len(samplesAtRenewal) == 1 {
			return next, nil
		}
		return last, nil
	}

	done := h.start(t)
	h.finishWarmup(t)
	probes := h.producer.takeProbes(t, 3)
	clock.advance(t, 2*time.Millisecond)
	healthy, failed, pending := probes[0], probes[1], probes[2]
	healthy.complete(&healthy.record, nil)
	failed.complete(&failed.record, kgo.ErrMaxBuffered)
	stale := kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID}
	before := readFetchSnapshot(t, m)
	h.consumer.sendFetches(t, kgo.Fetches{namedFetch("destination",
		stale, kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID},
		kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{&healthy.record}},
	)})
	await(t, next.polling)
	require.Equal(t, []int{1}, samplesAtRenewal)
	requireFreshness(t, 1_700_000_000.002)
	first := m.incident.Load()
	require.Equal(t, &staleIncident{"id", "destination", 2, kerr.UnknownTopicID, clock.read()}, first)
	capture.check(t, m, first)
	before.checkFetch(t, m, [3]int{1}, map[int]int{0: 2})
	h.consumer.requireClosed(t, [3]int{})

	// Only partition zero exists on the replacement. The failed timestamp
	// stays excluded and the pending fetch still needs its original callback.
	pending.record.Partition, failed.record.Partition = 0, 0
	clock.advance(t, time.Second)
	before = readFetchSnapshot(t, m)
	next.deliver(t, "destination", []*kgo.Record{&failed.record, &pending.record})
	require.Nil(t, m.incident.Load())
	before.checkFetch(t, m, [3]int{}, nil)
	requireFreshness(t, 1_700_000_000.002)
	pending.complete(&pending.record, nil)
	requireFreshness(t, 1_700_000_001.002)
	before.checkConsumeDeltas(t, readMeasurementCounts(t), [3]int{1}, [3]int{})

	// Publish again under the same identity. A new incident can renew immediately.
	m.publishProbe(h.ctx, 2)
	probe := h.producer.takeProbes(t, 1)[2]
	require.Equal(t, "source", probe.record.Topic)
	require.Equal(t, "id", string(probe.record.Key))
	probe.complete(&probe.record, nil)
	requireProduceDeltas(t, m, h.before, [3]int{6}, [3]int{1})
	before = readFetchSnapshot(t, m)
	require.Equal(t, [3]int{2}, before.e2e)
	require.Equal(t, before.e2e, before.p2b)
	require.Equal(t, before.e2e, before.b2c)
	next.sendFetches(t, kgo.Fetches{namedFetch("destination", stale,
		kgo.FetchPartition{Partition: 2, Records: []*kgo.Record{&probe.record}},
	)})
	await(t, last.polling)
	before.checkFetch(t, m, [3]int{1}, map[int]int{0: 1})
	require.Equal(t, []int{1, 3}, samplesAtRenewal)
	requireFreshness(t, 1_700_000_001.002)
	second := m.incident.Load()
	require.NotNil(t, second)
	require.NotSame(t, first, second)
	capture.check(t, m, first, second)
	next.requireClosed(t, [3]int{})

	h.cancel()
	await(t, done)
	require.Same(t, h.producer, m.producerClient)
	require.Same(t, last, m.consumerClient)
	require.Equal(t, "id", m.instanceUUID)
	h.producer.requireClosed(t, [3]int{2, 2, 3})
	for _, c := range []*probeClient{h.consumer, next, last} {
		c.requireClosed(t, [3]int{})
	}
}

func testMirrorRenewalHealthyPeer(t *testing.T) {
	producer, old, next := newProbeClient(), newProbeClient(), newProbeClient()
	m := NewMonitorWithClients(producer, "source", old, "id", 3, time.Second, time.Minute, true)
	m.consumerTopic = "destination"
	useManualClock(m)
	holdPollDelays(m)
	capture := captureIncidents(m)
	calls := 0
	m.consumerFactory = func() (clients.KgoClient, error) {
		calls++
		if calls > 1 {
			return nil, errors.New("unexpected renewal during cooldown")
		}
		return next, nil
	}
	ctx, stop := startTestPublisher(t, m)
	old.startConsumerLoop(m, ctx)
	await(t, old.polling)
	foreign := kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{{Key: []byte("foreign")}}}
	old.sendFetches(t, kgo.Fetches{namedFetch("destination", foreign,
		kgo.FetchPartition{Partition: 7, Err: kerr.UnknownTopicID})})
	await(t, next.polling)
	first := m.incident.Load()
	require.NotNil(t, first)

	// Keep time fixed while partition 0 makes progress between stale polls.
	stale := kgo.Fetches{namedFetch("destination", foreign,
		kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID},
		kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID})}
	for range 5 {
		m.publishProbe(ctx, 0)
		probe := producer.takeProbes(t, 1)[0]
		before := readFetchSnapshot(t, m)
		next.sendFetches(t, stale)
		await(t, next.polling)
		next.deliver(t, "destination", []*kgo.Record{&probe.record})
		before.checkFetch(t, m, [3]int{1}, map[int]int{0: 2})
		require.Same(t, first, m.incident.Load())
		require.Equal(t, 1, calls)
		capture.check(t, m, first)
	}

	// Both current partitions must recover. Retired partition 7 need not exist.
	next.deliver(t, "destination", []*kgo.Record{{Partition: 1}})
	require.Same(t, first, m.incident.Load())
	next.deliver(t, "destination", []*kgo.Record{{Partition: 2}})
	require.Nil(t, m.incident.Load())
	stop()
	producer.requireClosed(t, [3]int{5})
	old.requireClosed(t, [3]int{})
	next.requireClosed(t, [3]int{})
}

func testMirrorRenewalRetries(t *testing.T) {
	producer, old, next, last := newProbeClient(), newProbeClient(), newProbeClient(), newProbeClient()
	m := NewMonitorWithClients(producer, "source", old, "id", 3, time.Second, time.Minute, true)
	m.consumerTopic = "destination"
	clock := useManualClock(m)
	waits := holdPollDelays(m)
	capture := captureIncidents(m)
	replacements := map[int]*probeClient{3: next, 9: last}
	calls := 0
	m.consumerFactory = func() (clients.KgoClient, error) {
		calls++
		if client := replacements[calls]; client != nil {
			return client, nil
		}
		return nil, errors.New("destination client unavailable")
	}
	ctx, stop := startTestPublisher(t, m)
	old.startConsumerLoop(m, ctx)
	await(t, old.polling)
	before := readFetchSnapshot(t, m)
	stale := kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID}
	old.sendFetches(t, kgo.Fetches{namedFetch("destination", stale)})
	wait := await(t, waits)
	require.Equal(t, 200*time.Millisecond, wait.delay)
	require.Zero(t, calls)
	first := m.incident.Load()
	require.NotNil(t, first)
	capture.check(t, m, first)
	capture.warnings.Reset()
	clock.advance(t, wait.delay)
	close(wait.release)
	await(t, old.polling)
	require.Equal(t, 1, calls)

	// Probe both sides of every boundary, including stale results from
	// the new client while the same incident is still open.
	mixed := kgo.Fetches{namedFetch("destination", stale,
		kgo.FetchPartition{Records: []*kgo.Record{{Key: []byte("foreign")}}})}
	current := old
	for i, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
		clock.advance(t, time.Duration(seconds)*time.Second-time.Nanosecond)
		current.sendFetches(t, mixed)
		await(t, current.polling)
		require.Equal(t, i+1, calls)
		clock.advance(t, time.Nanosecond)
		current.sendFetches(t, mixed)
		if replacement := replacements[i+2]; replacement != nil {
			current = replacement
		}
		await(t, current.polling)
		require.Equal(t, i+2, calls)
		require.Same(t, first, m.incident.Load())
	}
	old.requireClosed(t, [3]int{})
	next.requireClosed(t, [3]int{})
	before.checkFetch(t, m, [3]int{}, map[int]int{0: 17})

	// The cooldown has elapsed but absence, unrelated errors, and empty
	// polls supply no new stale evidence for this subscription.
	clock.advance(t, time.Minute)
	before = readFetchSnapshot(t, m)
	for i, fetch := range []kgo.Fetch{
		namedFetch("destination", kgo.FetchPartition{Err: kerr.UnknownTopicOrPartition}),
		namedFetch("destination", kgo.FetchPartition{Err: kerr.RequestTimedOut}),
		namedFetch("source", stale),
	} {
		last.sendFetches(t, kgo.Fetches{fetch})
		wait := await(t, waits)
		require.Equal(t, 200*time.Millisecond<<i, wait.delay)
		close(wait.release)
		await(t, last.polling)
	}
	last.sendFetches(t, nil)
	await(t, last.polling)
	require.Equal(t, 9, calls)
	require.Same(t, first, m.incident.Load())
	before.checkFetch(t, m, [3]int{}, map[int]int{0: 3})

	m.publishProbe(ctx, 2)
	probe := producer.takeProbes(t, 1)[2]
	probe.record.Partition = 0
	before = readFetchSnapshot(t, m)
	last.deliver(t, "destination", []*kgo.Record{&probe.record})
	before.checkFetch(t, m, [3]int{1}, nil)
	require.Nil(t, m.incident.Load())
	require.Empty(t, capture.wakes)
	require.Equal(t, []staleIncident{*first}, capture.observed)
	// Repeated failures add just one diagnostic after the stale warning.
	decoder := json.NewDecoder(&capture.warnings)
	var entry struct{ Level, Topic, UUID, Error string }
	require.NoError(t, decoder.Decode(&entry))
	require.Equal(t, "warn", entry.Level)
	require.Equal(t, "destination", entry.Topic)
	require.Equal(t, "id", entry.UUID)
	require.Equal(t, "destination client unavailable", entry.Error)
	require.ErrorIs(t, decoder.Decode(new(any)), io.EOF)
	stop()
	producer.requireClosed(t, [3]int{0, 0, 1})
	for _, c := range []*probeClient{old, next, last} {
		c.requireClosed(t, [3]int{})
	}
}

func testMirrorRenewalCancellation(t *testing.T) {
	for _, phase := range []string{"mixed warning", "delay", "construction", "retired close"} {
		t.Run(phase, func(t *testing.T) {
			h := newMonitorHarness(t, true)
			m := h.monitor
			m.consumerTopic = "destination"
			useManualClock(m)
			entered := make(chan struct{})
			next := newProbeClient()
			calls := 0
			partitions := []kgo.FetchPartition{{Partition: 1, Err: kerr.UnknownTopicID}}
			if phase == "mixed warning" {
				// A mixed poll goes straight from the synchronous warning to renewal.
				partitions = append(partitions, kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{
					{Key: []byte(m.instanceUUID), Value: []byte("1")},
				}})
				m.incidentLogger = &log.Logger{Writer: log.WriterFunc(func(*log.Entry) (int, error) {
					close(entered)
					<-h.ctx.Done()
					return 0, nil
				})}
			}
			m.pollDelay = func(ctx context.Context, _ time.Duration) error {
				if phase == "delay" {
					close(entered)
					<-ctx.Done()
				}
				return ctx.Err()
			}
			m.consumerFactory = func() (clients.KgoClient, error) {
				calls++
				if phase == "construction" {
					close(entered)
					<-h.ctx.Done()
				}
				return next, nil
			}
			if phase == "retired close" {
				h.consumer.onClose = func() {
					close(entered)
					<-h.ctx.Done()
				}
			}
			done := h.start(t)
			await(t, h.warming)
			h.producer.takeProbes(t, 3)
			h.timer.Reset(0)
			await(t, h.consumer.polling)
			h.consumer.sendFetches(t, kgo.Fetches{namedFetch("destination", partitions...)})
			await(t, entered)
			if phase == "mixed warning" {
				require.Equal(t, 1, m.e2eStats[0].Len())
			}
			// Neither construction nor closing the old client can hold up
			// the publisher while the consumer is blocked.
			runPromptly(t, func() { m.publishProbe(h.ctx, 0) })
			probe := h.producer.takeProbes(t, 1)[0]
			probe.complete(&probe.record, nil)
			h.cancel()
			await(t, done)
			require.Equal(t, 1, h.consumer.polls)
			require.Zero(t, next.polls)
			h.producer.requireClosed(t, [3]int{2, 1, 1})
			h.consumer.requireClosed(t, [3]int{})
			if phase == "delay" || phase == "mixed warning" {
				require.Zero(t, calls)
			} else {
				require.Equal(t, 1, calls)
				next.requireClosed(t, [3]int{})
			}
			if phase == "retired close" {
				require.Same(t, next, m.consumerClient)
			} else {
				require.Same(t, h.consumer, m.consumerClient)
			}
		})
	}
}
