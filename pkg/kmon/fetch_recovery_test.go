package kmon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/config"
	"github.com/pliu/kmon/pkg/fetchready"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type partitionCounters struct{ produced, rejected, consumed, failures int }

type fetchSnapshot struct {
	measurementCounts
	ack, p2b, b2c, e2e [3]int
	outside            map[int]partitionCounters
}

func readFetchSnapshot(t *testing.T, m *Monitor) fetchSnapshot {
	t.Helper()
	s := fetchSnapshot{measurementCounts: readMeasurementCounts(t)}
	windows := 3
	if m.isMirror {
		windows = 1
	}
	require.Len(t, m.producerAckStats, windows)
	require.Len(t, m.p2bStats, windows)
	require.Len(t, m.b2cStats, windows)
	require.Len(t, m.e2eStats, windows)
	for p := range windows {
		s.ack[p] = m.producerAckStats[p].Len()
		s.p2b[p] = m.p2bStats[p].Len()
		s.b2c[p] = m.b2cStats[p].Len()
		s.e2e[p] = m.e2eStats[p].Len()
	}
	s.outside = make(map[int]partitionCounters)
	for _, p := range []int{-1, 7} {
		label := strconv.Itoa(p)
		s.outside[p] = partitionCounters{
			readCounter(t, ProduceMessageCount.WithLabelValues(label)),
			readCounter(t, ProduceMessageFailureCount.WithLabelValues(label)),
			readCounter(t, ConsumeMessageCount.WithLabelValues(label)),
			readCounter(t, ConsumeMessageFailureCount.WithLabelValues(label)),
		}
	}
	return s
}

// Expectations are indexed by exported label, including in mirror mode.
func (before fetchSnapshot) checkFetch(t *testing.T, m *Monitor, consumed [3]int, failures map[int]int) {
	t.Helper()
	after := readFetchSnapshot(t, m)
	before.checkConsumeDeltas(t, after.measurementCounts, consumed, [3]int{failures[0], failures[1], failures[2]})
	require.Equal(t, before.produce, after.produce)
	require.Equal(t, before.ack, after.ack)
	for p, n := range consumed {
		require.Equal(t, n, after.p2b[p]-before.p2b[p], "producer to broker on %d", p)
		require.Equal(t, n, after.b2c[p]-before.b2c[p], "broker to consumer on %d", p)
		require.Equal(t, n, after.e2e[p]-before.e2e[p], "end to end on %d", p)
	}
	for p, want := range before.outside {
		want.failures += failures[p]
		require.Equal(t, want, after.outside[p], "counters on %d", p)
	}
}

func testFetch(partitions ...kgo.FetchPartition) kgo.Fetch {
	return namedFetch("topic", partitions...)
}

func namedFetch(topic string, partitions ...kgo.FetchPartition) kgo.Fetch {
	return kgo.Fetch{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: partitions}}}
}

func TestFetchRecovery(t *testing.T) {
	t.Run("service wake during mixed fetches", testServiceFetchRecovery)
	t.Run("mirror renewal", testMirrorRenewal)
	t.Run("mirror renewal healthy peer", testMirrorRenewalHealthyPeer)
	t.Run("mirror renewal retries", testMirrorRenewalRetries)
	t.Run("mirror renewal cancellation", testMirrorRenewalCancellation)
	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("mirror=%t", mirror), func(t *testing.T) {
			t.Run("error only", func(t *testing.T) { testErrorOnly(t, mirror) })
			t.Run("healthy records during retryable error", func(t *testing.T) { testHealthyFetchDuringBackoff(t, mirror) })
			t.Run("real delay cancellation", func(t *testing.T) { testRealPollDelay(t, mirror) })
			t.Run("incident boundaries", func(t *testing.T) { testIncidentBoundaries(t, mirror) })
			t.Run("mixed", func(t *testing.T) { testMixedFetch(t, mirror) })
			t.Run("partition bounds", func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				waits := holdPollDelays(m)
				client.startTestConsumer(t, m)
				before := readFetchSnapshot(t, m)
				client.sendFetches(t, kgo.Fetches{testFetch(
					kgo.FetchPartition{Partition: -1, Err: kerr.UnknownTopicID},
					kgo.FetchPartition{Partition: 7, Err: kerr.RequestTimedOut},
				)})
				wait := await(t, waits)
				require.Equal(t, 200*time.Millisecond, wait.delay)
				require.NotNil(t, m.incident.Load())
				require.Equal(t, int32(-1), m.incident.Load().partition)
				failures := map[int]int{-1: 1, 7: 1}
				if mirror {
					failures = map[int]int{0: 2}
				}
				before.checkFetch(t, m, [3]int{}, failures)

				before = readFetchSnapshot(t, m)
				records := []*kgo.Record{{Partition: 7, Key: []byte("id"), Value: []byte("1")}}
				var consumed [3]int
				if mirror {
					consumed[0] = 1
				} else {
					records = append(records, &kgo.Record{Partition: -1, Key: []byte("id"), Value: []byte("2")})
				}
				close(wait.release)
				await(t, client.polling)
				client.deliver(t, "topic", records)
				require.Nil(t, m.incident.Load())
				before.checkFetch(t, m, consumed, nil)
			})
			t.Run("control results", func(t *testing.T) { testFetchControls(t, mirror) })
			t.Run("parent shutdown", func(t *testing.T) { testFetchShutdown(t, mirror) })
		})
	}
}

func testHealthyFetchDuringBackoff(t *testing.T, mirror bool) {
	client := &struct {
		*probeClient
		*fetchready.Signal
	}{newProbeClient(), new(fetchready.Signal)}
	m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
	clock := useManualClock(m)
	capture := captureIncidents(m)
	type delayEntry struct {
		delay time.Duration
		err   error
	}
	entered := make(chan delayEntry, 1)
	m.pollDelay = func(ctx context.Context, delay time.Duration) error {
		entered <- delayEntry{delay, ctx.Err()}
		return waitForDelay(ctx, time.Hour) // Only a record or shutdown can release this.
	}
	client.startTestConsumer(t, m)
	for n, early := range []bool{true, false} {
		before := readFetchSnapshot(t, m)
		record := &kgo.Record{
			Partition: 2, Key: []byte("id"),
			Value:     []byte(strconv.FormatInt(clock.read().UnixNano(), 10)),
			Timestamp: clock.read().Add(time.Millisecond),
		}
		if early {
			client.beforePollReturn = func() { client.OnFetchRecordBuffered(record) }
		}
		client.sendFetches(t, kgo.Fetches{testFetch(kgo.FetchPartition{Partition: 1, Err: kerr.LeaderNotAvailable})})
		entry := await(t, entered)
		require.Equal(t, 200*time.Millisecond, entry.delay)
		if early {
			require.ErrorIs(t, entry.err, context.Canceled)
		} else {
			require.NoError(t, entry.err)
		}
		clock.advance(t, 3*time.Millisecond)
		if !early {
			client.OnFetchRecordBuffered(record)
		}
		await(t, client.polling)
		client.beforePollReturn = func() { client.OnFetchRecordUnbuffered(record, true) }
		client.deliver(t, "topic", []*kgo.Record{record})
		client.beforePollReturn = nil
		p := m.measurementPartition(2)
		var consumed [3]int
		consumed[p] = 1
		before.checkFetch(t, m, consumed, map[int]int{m.measurementPartition(1): 1})
		require.Equal(t, slices.Repeat([]int64{2}, n+1), m.b2cStats[p].Values())
		require.Equal(t, slices.Repeat([]int64{3}, n+1), m.e2eStats[p].Values())
		capture.check(t, m)
	}

	// Even a buffered record must not bypass stale-ID pacing.
	client.OnFetchRecordBuffered(&kgo.Record{})
	client.sendFetches(t, kgo.Fetches{testFetch(kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID})})
	require.Equal(t, delayEntry{delay: 200 * time.Millisecond}, await(t, entered))
}

type pollWait struct {
	delay   time.Duration
	release chan struct{}
}

func holdPollDelays(m *Monitor) <-chan pollWait {
	waits := make(chan pollWait)
	m.pollDelay = func(ctx context.Context, delay time.Duration) error {
		wait := pollWait{delay, make(chan struct{})}
		select {
		case waits <- wait:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-wait.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return waits
}

// The consumer writes these synchronously. Read only at poll or wait barriers.
type incidentCapture struct {
	warnings bytes.Buffer
	observed []staleIncident
	wakes    []*staleIncident
}

func captureIncidents(m *Monitor) *incidentCapture {
	c := new(incidentCapture)
	m.incidentLogger = &log.Logger{Writer: log.IOWriter{Writer: &c.warnings}}
	m.observeIncident = func(i staleIncident) { c.observed = append(c.observed, i) }
	m.wakeManager = func() { c.wakes = append(c.wakes, m.incident.Load()) }
	return c
}

func (c *incidentCapture) check(t *testing.T, m *Monitor, want ...*staleIncident) {
	t.Helper()
	require.Len(t, c.observed, len(want))
	if m.isMirror {
		require.Empty(t, c.wakes)
	} else {
		require.Len(t, c.wakes, len(want))
	}
	decoder := json.NewDecoder(bytes.NewReader(c.warnings.Bytes()))
	for n, incident := range want {
		require.Equal(t, *incident, c.observed[n])
		if !m.isMirror {
			require.Same(t, incident, c.wakes[n])
		}
		var entry struct {
			Level, Topic, UUID, Error string
			Partition                 int32
		}
		require.NoError(t, decoder.Decode(&entry))
		require.Equal(t, "warn", entry.Level)
		require.Equal(t, incident.topic, entry.Topic)
		require.Equal(t, incident.instanceUUID, entry.UUID)
		require.Equal(t, incident.partition, entry.Partition)
		require.Equal(t, incident.err.Error(), entry.Error)
		require.Contains(t, entry.Error, "UNKNOWN_TOPIC_ID")
	}
	require.ErrorIs(t, decoder.Decode(new(any)), io.EOF)
}

func testErrorOnly(t *testing.T, mirror bool) {
	client := newProbeClient()
	producer := client
	topic := "source"
	if mirror {
		producer = newProbeClient()
		topic = "destination"
	}
	m := NewMonitorWithClients(producer, "source", client, "id", 3, time.Second, time.Minute, mirror)
	clock := useManualClock(m)
	waits := holdPollDelays(m)
	capture := captureIncidents(m)
	ctx, stop := startTestPublisher(t, m)
	client.startConsumerLoop(m, ctx)
	await(t, client.polling)
	firstErr := fmt.Errorf("stale: %w", kerr.UnknownTopicID)
	firstTime := clock.read()
	before := readFetchSnapshot(t, m)
	client.sendFetches(t, kgo.Fetches{
		namedFetch(topic, kgo.FetchPartition{Partition: 1, Err: firstErr},
			kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID}),
		namedFetch(topic, kgo.FetchPartition{Partition: 2, Err: kerr.RequestTimedOut}),
	})
	retry := kgo.Fetches{namedFetch(topic, kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID})}
	var first *staleIncident
	delays := []int{200, 400, 800, 1000, 1000}
	for n, ms := range delays {
		wait := await(t, waits)
		require.Equal(t, time.Duration(ms)*time.Millisecond, wait.delay)
		client.sendFetches(t, retry)
		client.mu.Lock()
		polls := client.polls
		client.mu.Unlock()
		require.Equal(t, n+1, polls)
		require.Empty(t, client.polling)
		failures := map[int]int{1: 1, 2: 2 + n}
		if mirror {
			failures = map[int]int{0: 3 + n}
		}
		before.checkFetch(t, m, [3]int{}, failures)
		if n == 0 {
			first = m.incident.Load()
		}
		require.Same(t, first, m.incident.Load())
		require.Equal(t, &staleIncident{"id", topic, 1, firstErr, firstTime}, first)
		require.Same(t, firstErr, first.err)
		capture.check(t, m, first)
		if n == len(delays)-1 {
			// Cancel with another batch queued and the wait still held.
			stop()
			await(t, client.consumerDone)
			require.Equal(t, n+1, client.polls)
			require.Nil(t, m.incident.Load())
			before.checkFetch(t, m, [3]int{}, failures)
			client.requireClosed(t, [3]int{})
			if mirror {
				producer.requireClosed(t, [3]int{})
			}
			return
		}
		clock.advance(t, wait.delay)
		close(wait.release)
		await(t, client.polling)
	}
}

func testRealPollDelay(t *testing.T, mirror bool) {
	h := newMonitorHarness(t, mirror)
	entered := make(chan struct{})
	result := make(chan error, 1)
	delay := h.monitor.pollDelay
	h.monitor.pollDelay = func(ctx context.Context, _ time.Duration) error {
		err := delay(&delayContext{Context: ctx, entered: entered}, time.Hour)
		result <- err
		return err
	}
	done := h.start(t)
	require.Equal(t, 3*time.Second, await(t, h.warming))
	h.producer.takeProbes(t, 3)
	h.timer.Reset(0)
	await(t, h.consumer.polling)
	before := readFetchSnapshot(t, h.monitor)
	h.consumer.sendFetches(t, kgo.Fetches{testFetch(kgo.FetchPartition{Partition: 2, Err: kerr.RequestTimedOut})})
	await(t, entered)
	h.cancel()
	require.ErrorIs(t, await(t, result), context.Canceled)
	await(t, done)
	require.Equal(t, 1, h.consumer.polls)
	h.producer.requireClosed(t, [3]int{1, 1, 1})
	failures := map[int]int{2: 1}
	if mirror {
		h.consumer.requireClosed(t, [3]int{})
		failures = map[int]int{0: 1}
	}
	before.checkFetch(t, h.monitor, [3]int{}, failures)
}

func testIncidentBoundaries(t *testing.T, mirror bool) {
	cfg := &config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
		ProducerMonitoringTopic: "source",
		ConsumerMonitoringTopic: "destination",
	}
	topic := "source"
	if mirror {
		cfg.ConsumerKafkaConfig = &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:29092"}}
		topic = "destination"
	}
	configured, err := NewMonitorFromConfig(cfg, 3)
	require.NoError(t, err)
	configured.closeClients()
	require.Equal(t, topic, configured.consumerTopic)

	// Keep the subscription chosen by the constructor, but script all I/O.
	client := newProbeClient()
	m := NewMonitorWithClients(client, cfg.ProducerMonitoringTopic, client, "id", 3, time.Second, time.Minute, mirror)
	m.consumerTopic = configured.consumerTopic
	clock := useManualClock(m)
	waits := holdPollDelays(m)
	capture := captureIncidents(m)
	client.startTestConsumer(t, m)

	poll := func(fetch kgo.Fetch, delayMS int, failures ...int) {
		t.Helper()
		before := readFetchSnapshot(t, m)
		client.sendFetches(t, kgo.Fetches{fetch})
		if delayMS != 0 {
			wait := await(t, waits)
			require.Equal(t, time.Duration(delayMS)*time.Millisecond, wait.delay)
			clock.advance(t, wait.delay)
			close(wait.release)
		}
		await(t, client.polling)
		counts := map[int]int{}
		for _, p := range failures {
			if mirror {
				p = 0
			}
			counts[p]++
		}
		before.checkFetch(t, m, [3]int{}, counts)
	}
	filtered := func(p int32) kgo.FetchPartition {
		return kgo.FetchPartition{Partition: p, Records: []*kgo.Record{{Partition: p, Key: []byte("foreign")}}}
	}
	stale1 := kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID}
	stale2 := kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID}
	poll(namedFetch(topic, kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicOrPartition},
		kgo.FetchPartition{Partition: 2, Err: kerr.NotLeaderForPartition}), 200, 1, 2)
	poll(namedFetch("unexpected", stale2), 400, 2)
	require.Nil(t, m.incident.Load())
	capture.check(t, m)

	poll(kgo.Fetch{}, 0)
	firstTime := clock.read()
	poll(namedFetch("", stale1), 200, 1)
	first := m.incident.Load()
	require.Equal(t, &staleIncident{m.instanceUUID, topic, 1, kerr.UnknownTopicID, firstTime}, first)
	capture.check(t, m, first)

	// The mixed batch adds partition 2 and cannot clear partition 1.
	poll(namedFetch(topic, filtered(1), stale2), 0, 2)
	poll(namedFetch(topic, stale2), 200, 2)
	poll(kgo.Fetch{}, 0)
	poll(namedFetch(topic, filtered(0)), 0)
	poll(namedFetch("unexpected", filtered(1)), 0)
	poll(namedFetch(topic, filtered(2)), 0)
	require.Same(t, first, m.incident.Load())
	capture.check(t, m, first)

	poll(namedFetch(topic, stale2), 200, 2)
	poll(namedFetch(topic, filtered(1)), 0)
	require.Same(t, first, m.incident.Load())
	poll(namedFetch(topic, filtered(2)), 0)
	require.Nil(t, m.incident.Load())
	capture.check(t, m, first)

	secondTime := clock.read()
	poll(namedFetch(topic, stale2), 200, 2)
	second := m.incident.Load()
	require.NotSame(t, first, second)
	require.True(t, secondTime.After(firstTime))
	require.Equal(t, &staleIncident{m.instanceUUID, topic, 2, kerr.UnknownTopicID, secondTime}, second)
	capture.check(t, m, first, second)
}

func testMixedFetch(t *testing.T, mirror bool) {
	client := newProbeClient()
	m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
	clock := useManualClock(m)
	holdPollDelays(m) // Any wait here would prevent the expected repoll.
	capture := captureIncidents(m)
	observe := m.observeIncident
	samplesAtOpen := 0
	m.observeIncident = func(i staleIncident) {
		for _, window := range m.e2eStats {
			samplesAtOpen += window.Len()
		}
		observe(i)
	}
	client.holdCallbacks()
	ctx := client.startTestConsumer(t, m)
	m.publishProbeBatch(ctx)
	probes := client.takeProbes(t, 3)
	clock.advance(t, 2500*time.Microsecond)
	var records [3]*kgo.Record
	for p, probe := range probes {
		record := probe.record
		record.Timestamp = wireTime(t, probe).Add(time.Millisecond)
		records[p] = &record
		if p == 1 {
			probe.complete(&record, kgo.ErrMaxBuffered)
		} else {
			probe.complete(&record, nil)
		}
	}
	clock.advance(t, 5*time.Millisecond)
	foreign, malformed := *records[0], *records[2]
	foreign.Key = []byte("other")
	malformed.Value = []byte("bad timestamp")
	before := readFetchSnapshot(t, m)
	client.sendFetches(t, kgo.Fetches{testFetch(
		kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{&foreign, records[0]}},
		kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID, Records: []*kgo.Record{records[1]}},
		kgo.FetchPartition{Partition: 2, Err: kerr.NotLeaderForPartition, Records: []*kgo.Record{&malformed, records[2]}},
	)})
	await(t, client.polling)
	consumed, failures := [3]int{1, 0, 1}, map[int]int{1: 1, 2: 1}
	if mirror {
		consumed, failures = [3]int{2}, map[int]int{0: 2}
	}
	before.checkFetch(t, m, consumed, failures)
	require.Equal(t, 2, samplesAtOpen)
	first := m.incident.Load()
	require.NotNil(t, first)
	capture.check(t, m, first)
	for p := range m.measurements {
		require.Equal(t, slices.Repeat([]int64{1}, consumed[p]), m.p2bStats[p].Values())
		require.Equal(t, slices.Repeat([]int64{6}, consumed[p]), m.b2cStats[p].Values())
		require.Equal(t, slices.Repeat([]int64{7}, consumed[p]), m.e2eStats[p].Values())
	}

	// A subsequent fetch can arrive before acknowledgement. Keep its poll time.
	m.publishProbe(ctx, 2)
	next := client.takeProbes(t, 1)[2]
	next.record.Timestamp = clock.read().Add(time.Millisecond)
	clock.advance(t, 3*time.Millisecond)
	before = readFetchSnapshot(t, m)
	client.deliver(t, "topic", []*kgo.Record{&next.record})
	require.Same(t, first, m.incident.Load())
	capture.check(t, m, first)
	before.checkFetch(t, m, [3]int{}, nil)
	clock.advance(t, 5*time.Millisecond)
	next.complete(&next.record, nil)
	p := 2
	if mirror {
		p = 0
	}
	var released [3]int
	released[p] = 1
	before.checkConsumeDeltas(t, readMeasurementCounts(t), released, [3]int{})
	require.Contains(t, m.e2eStats[p].Values(), int64(3))
	require.Contains(t, m.b2cStats[p].Values(), int64(2))
}

func testFetchControls(t *testing.T, mirror bool) {
	for _, control := range []error{context.Canceled, context.DeadlineExceeded, kgo.ErrClientClosed} {
		for _, mixed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/mixed=%t", control, mixed), func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				client.startTestConsumer(t, m)
				err := control
				if mixed {
					err = fmt.Errorf("poll: %w", control)
				}
				batch := kgo.Fetches{testFetch(kgo.FetchPartition{Partition: -1, Err: err})}
				var consumed [3]int
				failures := map[int]int{}
				if mixed {
					record := &kgo.Record{Partition: 2, Key: []byte("id"), Value: []byte("1")}
					batch = append(batch, testFetch(
						kgo.FetchPartition{Partition: 1, Err: kerr.RequestTimedOut},
						kgo.FetchPartition{Partition: 2, Records: []*kgo.Record{record}},
					))
					consumed[2], failures[1] = 1, 1
					if mirror {
						consumed, failures = [3]int{1}, map[int]int{0: 1}
					}
				}
				before := readFetchSnapshot(t, m)
				client.sendFetches(t, batch)
				await(t, client.consumerDone)
				require.Equal(t, 1, client.polls)
				before.checkFetch(t, m, consumed, failures)
			})
		}
	}
}

func testFetchShutdown(t *testing.T, mirror bool) {
	for _, phase := range []string{"cancelled before poll", "expired before poll", "cancelled on return"} {
		t.Run(phase, func(t *testing.T) {
			client := newProbeClient()
			m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
			capture := captureIncidents(m)
			var ctx context.Context
			var cancel context.CancelFunc
			if phase == "expired before poll" {
				ctx, cancel = context.WithDeadline(context.Background(), time.Unix(0, 0))
			} else {
				ctx, cancel = context.WithCancel(context.Background())
				if phase == "cancelled before poll" {
					cancel()
				} else {
					client.beforePollReturn = cancel
				}
			}
			var stop func()
			t.Cleanup(func() {
				cancel()
				runPromptly(t, stop)
				client.requireClosed(t, [3]int{})
			})
			stop = m.startPublishing(ctx)
			before := readFetchSnapshot(t, m)
			client.startConsumerLoop(m, ctx)
			wantPolls := 0
			if phase == "cancelled on return" {
				wantPolls = 1
				await(t, client.polling)
				client.sendFetches(t, kgo.Fetches{testFetch(
					kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID},
					kgo.FetchPartition{Partition: 2, Records: []*kgo.Record{{Partition: 2, Key: []byte("id"), Value: []byte("1")}}},
				)})
			}
			await(t, client.consumerDone)
			require.Equal(t, wantPolls, client.polls)
			capture.check(t, m)
			before.checkFetch(t, m, [3]int{}, nil)
		})
	}
}
