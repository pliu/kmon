package kmon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type controlledRetry struct {
	delay   time.Duration
	fire    chan time.Time
	stopped chan struct{}
}

func controlRetries(tm *TopicManager) <-chan controlledRetry {
	timers := make(chan controlledRetry, 16)
	tm.newRetryTimer = func(delay time.Duration) (<-chan time.Time, func()) {
		timer := controlledRetry{delay, make(chan time.Time, 1), make(chan struct{})}
		timers <- timer
		return timer.fire, func() { close(timer.stopped) }
	}
	return timers
}

// Run both Start methods, including the default service ticker and the real
// consumer loop. Only Kafka I/O and the monitor warmup timer are scripted.
func testServiceFetchRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	k, err := NewKMonFromConfig(&config.KMonConfig{
		ProducerMonitoringTopic: identityTopic,
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
	}, ctx)
	require.NoError(t, err)
	tm := k.topicManager
	require.Equal(t, time.Hour, tm.reconciliationInterval)
	require.Equal(t, 1, cap(tm.wake))

	s := newTopicScript()
	s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.see(namedRead(visibleTopic(kadm.TopicID{1}, 3)), 5)
	s.see(namedRead(visibleTopic(kadm.TopicID{2}, 3)), 5)
	tm.writes, tm.listBrokers, tm.metadataDelay = s, s.tm.listBrokers, s.tm.metadataDelay
	firstRead := make(chan int, 1)
	release := make(chan struct{})
	tm.listTopics = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
		if len(names) > 0 && len(s.reads) == 5 {
			firstRead <- k.currentMonitor().e2eStats[0].Len()
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return s.listTopics(ctx, names...)
	}

	var clients []*probeClient
	installed := make(chan *probeClient, 3)
	k.newMonitor = func(_ *config.KMonConfig, n int) (*Monitor, error) {
		client := newProbeClient()
		clients = append(clients, client)
		m := NewMonitorWithClients(client, identityTopic, client, fmt.Sprint(len(clients)), n, time.Hour, time.Minute, false)
		m.clock.warmupTimer = func(time.Duration) *time.Timer { return time.NewTimer(0) }
		installed <- client
		return m, nil
	}
	done := make(chan struct{})
	stop := func() {
		cancel()
		await(t, done)
		runPromptly(t, k.monitorWG.Wait)
	}
	t.Cleanup(stop)
	go func() {
		defer close(done)
		k.Start()
	}()

	client := await(t, installed)
	await(t, client.polling)
	client.takeProbes(t, 3)
	m := k.currentMonitor()
	require.NotNil(t, m.wakeManager)
	before := readFetchSnapshot(t, m)
	batch := kgo.Fetches{namedFetch(identityTopic,
		kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID},
		kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{{Key: []byte(m.instanceUUID), Value: []byte("1")}}},
	)}
	client.sendFetches(t, batch)
	require.Equal(t, 1, await(t, firstRead), "record processed before wake")
	await(t, client.polling)
	incident := m.incident.Load()
	require.NotNil(t, incident)
	for range 20 {
		client.sendFetches(t, batch)
		await(t, client.polling)
		require.Same(t, incident, m.incident.Load())
	}
	before.checkFetch(t, m, [3]int{21}, map[int]int{1: 21})
	require.Empty(t, tm.wake)
	require.False(t, tm.reconcileMu.TryLock())
	require.Same(t, m, k.currentMonitor())
	close(release)

	next := await(t, installed)
	await(t, next.polling)
	next.takeProbes(t, 3)
	require.NotSame(t, m, k.currentMonitor())
	require.NotNil(t, k.currentMonitor().wakeManager)
	stop()
	require.Len(t, clients, 2)
	for _, c := range clients {
		c.requireClosed(t, [3]int{1, 1, 1})
	}
	require.NoError(t, s.unexpectedRead)
	require.Empty(t, s.reads)
	require.Len(t, s.requests, 1) // Only initial provisioning.
	require.Equal(t, kadm.TopicID{2}, tm.applied.id)
	require.ErrorIs(t, tm.client.Context().Err(), context.Canceled)
	require.True(t, tm.reconcileMu.TryLock())
	tm.reconcileMu.Unlock()
	runPromptly(t, m.wakeManager) // A late signal is safe even after shutdown.
}

func testIncidentRetries(t *testing.T) {
	s := newTopicScript()
	tm := s.tm
	tm.wake = make(chan struct{}, 1)
	timers := controlRetries(tm)
	ticks := make(chan time.Time, 1)
	k := &KMon{topicManager: tm}
	var inspected chan struct{} // Protected by reconcileMu.
	tm.activeIncident = func() incidentPair {
		pair := k.activeIncident()
		if inspected != nil {
			close(inspected)
			inspected = nil
		}
		return pair
	}
	a := namedRead(visibleTopic(kadm.TopicID{1}, 2))
	b := namedRead(visibleTopic(kadm.TopicID{2}, 2))
	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.see(a, 5)
	s.see(a, 8)
	s.see(b, 5)
	s.see(b, 3)

	installed := make(chan *Monitor, 2)
	withdraw, install := tm.changeDetectedCallback, tm.doneReconcilingCallback
	var retired *Monitor
	tm.changeDetectedCallback = func() {
		withdraw()
		retired = k.currentMonitor()
		k.changeDetectedCallback()
	}
	tm.doneReconcilingCallback = func(n int) {
		install(n)
		m := &Monitor{wakeManager: tm.signalIncident, instanceUUID: fmt.Sprint(len(s.events))}
		k.monitor.Store(m)
		if retired != nil {
			// Fill the slot with a late wake before B reports its own incident.
			retired.wakeManager()
			m.incident.Store(&staleIncident{instanceUUID: m.instanceUUID})
			m.wakeManager()
		}
		installed <- m
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		await(t, done)
	})
	go func() {
		defer close(done)
		tm.run(ctx, ticks)
	}()
	first := await(t, installed)
	first.incident.Store(&staleIncident{instanceUUID: first.instanceUUID, topic: "never an admin target"})
	first.wakeManager()
	var timer controlledRetry
	for i, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
		if i != 0 {
			tm.reconcileMu.Lock()
			if i == 2 {
				// All reasons are due before the manager can inspect state.
				ticks <- time.Time{}
				first.wakeManager()
			}
			timer.fire <- time.Time{}
			tm.reconcileMu.Unlock()
			await(t, timer.stopped)
		}
		timer = await(t, timers)
		require.Equal(t, time.Duration(seconds)*time.Second, timer.delay)
		require.Same(t, first, k.currentMonitor())
	}
	timer.fire <- time.Time{}
	await(t, timer.stopped)
	second := await(t, installed)
	require.NotSame(t, first, second)
	timer = await(t, timers)
	require.Equal(t, time.Second, timer.delay)

	// Wait for the loop to inspect this wake, then take the lock to
	// observe the completed decision before sending any other signal.
	requireIgnoredWake := func(m *Monitor) {
		t.Helper()
		seen := make(chan struct{})
		tm.reconcileMu.Lock()
		before := len(s.reads)
		inspected = seen
		tm.reconcileMu.Unlock()
		m.wakeManager()
		await(t, seen)
		tm.reconcileMu.Lock()
		after, err := len(s.reads), s.unexpectedRead
		tm.reconcileMu.Unlock()
		require.NoError(t, err)
		require.Equal(t, before, after)
		require.Empty(t, timers)
	}
	requireIgnoredWake(second)
	requireIgnoredWake(first)
	select {
	case <-timer.stopped:
		require.FailNow(t, "duplicate wake stopped the pending retry")
	default:
	}

	// A regular pass covers B and moves its retry forward.
	ticks <- time.Time{}
	await(t, timer.stopped)
	timer.fire <- time.Time{}
	timer = await(t, timers)
	require.Equal(t, 2*time.Second, timer.delay)
	// A new descriptor on the very same monitor invalidates the old
	// retry. Hold back its own wake until the obsolete check has returned.
	tm.reconcileMu.Lock()
	timer.fire <- time.Time{}
	second.incident.Store(&staleIncident{instanceUUID: second.instanceUUID})
	tm.reconcileMu.Unlock()
	await(t, timer.stopped)
	tm.reconcileMu.Lock()
	left, discoveries := len(s.reads), s.discoveries
	tm.reconcileMu.Unlock()
	require.Equal(t, 1, left)

	// Force the loop to select a wake first. The second send can only
	// enter the one-slot channel once the manager has taken the first.
	tm.reconcileMu.Lock()
	second.wakeManager()
	select {
	case tm.wake <- struct{}{}:
		ticks <- time.Time{}
	case <-time.After(2 * time.Second):
		tm.reconcileMu.Unlock()
		require.FailNow(t, "manager did not take the wake")
	}
	tm.reconcileMu.Unlock()
	timer = await(t, timers)
	require.Equal(t, time.Second, timer.delay)
	tm.reconcileMu.Lock()
	remaining, discovered, err := len(s.reads), s.discoveries, s.unexpectedRead
	tm.reconcileMu.Unlock()
	require.NoError(t, err)
	require.Equal(t, left-1, remaining, "one named read for the wake and tick")
	require.Equal(t, discoveries+1, discovered, "scheduled discovery takes precedence")

	second.incident.Store(nil)
	timer.fire <- time.Time{}
	await(t, timer.stopped)
	tm.reconcileMu.Lock()
	err = s.unexpectedRead
	tm.reconcileMu.Unlock()
	require.NoError(t, err, "cleared incident must not trigger a retry read")
	requireIgnoredWake(first)
	cancel()
	await(t, done)
	require.True(t, tm.reconcileMu.TryLock())
	tm.reconcileMu.Unlock()
	require.Same(t, second, k.currentMonitor())
	require.Equal(t, kadm.TopicID{2}, tm.applied.id)
	require.NoError(t, s.unexpectedRead)
	require.Empty(t, s.reads)
	require.Empty(t, timers)
	require.Equal(t, 8, s.discoveries) // Startup, three scheduled checks and adoption.
	require.Equal(t, []string{"withdraw", "create", "install 2", "withdraw", "install 2"}, s.events)
}

func testIncidentFailureDelay(t *testing.T) {
	s := newTopicScript()
	tm := s.tm
	tm.wake = make(chan struct{}, 1)
	timers := controlRetries(tm)
	a := namedRead(visibleTopic(kadm.TopicID{1}, 2))
	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.see(a, 5)
	s.see(metadataRead{err: kerr.TopicAuthorizationFailed}, 1)
	s.see(a, 1)
	k := &KMon{}
	tm.activeIncident = k.activeIncident
	m := &Monitor{}
	tm.doneReconcilingCallback = func(int) {
		k.monitor.Store(m)
		m.incident.Store(&staleIncident{})
		tm.signalIncident()
	}
	waiting := make(chan time.Duration, 1)
	release := make(chan struct{})
	tm.failureDelay = func(ctx context.Context, delay time.Duration) error {
		waiting <- delay
		select {
		case <-ctx.Done():
		case <-release:
		}
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		await(t, done)
	})
	go func() {
		defer close(done)
		tm.run(ctx, nil)
	}()
	require.Equal(t, 5*time.Second, await(t, waiting))
	runPromptly(t, func() {
		tm.signalIncident()
		tm.signalIncident()
	})
	require.Len(t, tm.wake, 1)
	require.Len(t, s.reads, 1)
	require.True(t, tm.reconcileMu.TryLock())
	tm.reconcileMu.Unlock()
	close(release)
	timer := await(t, timers)
	require.Equal(t, time.Second, timer.delay)
	cancel()
	await(t, done)
	await(t, timer.stopped)
	require.Empty(t, s.reads)
	require.NoError(t, s.unexpectedRead)
	require.Empty(t, tm.wake)
	require.Empty(t, timers)
	require.Len(t, s.requests, 1)
}
