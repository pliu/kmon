package kmon

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/pliu/kmon/internal/stats"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

func TestKMonLifecycle(t *testing.T) {
	t.Run("presence before launch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		k := &KMon{rootCtx: ctx, topicManager: newTopicScript().tm}
		first, next := &Monitor{}, &Monitor{}
		t.Cleanup(first.retireGauges)
		t.Cleanup(next.retireGauges)
		k.publishMonitor(ctx, first)
		require.Equal(t, 1.0, gatherProcessMetrics(t).present)
		k.publishMonitor(ctx, next)
		first.retireGauges()
		first.retireGauges()
		require.Equal(t, 1.0, gatherProcessMetrics(t).present)

		// The launch goroutine has not run. Service exit alone must
		// retire the published owner even though the pointer remains.
		cancel()
		k.Start()
		require.Same(t, next, k.currentMonitor())
		requireRetired(t, next)
		require.Zero(t, gatherProcessMetrics(t).present)
		k.publishMonitor(context.Background(), first)
		require.Zero(t, gatherProcessMetrics(t).present)
		k.publishMonitor(ctx, &Monitor{})
		require.Zero(t, gatherProcessMetrics(t).present)
	})
	t.Run("incident shutdown", testIncidentShutdown)
	t.Run("mirror incidents stay local", func(t *testing.T) {
		k := &KMon{}
		m := &Monitor{isMirror: true}
		m.incident.Store(&staleIncident{})
		k.monitor.Store(m)
		require.Empty(t, k.activeIncident())
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Exercise real Start and teardown without sending probes.
	k, err := NewKMonFromConfig(&config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
		ProducerMonitoringTopic: "lifecycle",
	}, ctx)
	require.NoError(t, err)
	t.Cleanup(k.topicManager.admin.Close)

	require.Nil(t, k.currentMonitor())
	observed := make(chan *Monitor, 1) // Each transition is received before the next.
	watch, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	var launched []*Monitor
	t.Cleanup(func() {
		stop()
		await(t, done)
		runPromptly(t, k.monitorWG.Wait)
		for _, m := range launched {
			require.True(t, m.stopping)
			require.Nil(t, m.measurements)
		}
	})
	go func() {
		defer close(done)
		var last *Monitor
		for watch.Err() == nil {
			if m := k.currentMonitor(); m != last {
				last = m
				observed <- m
			}
			runtime.Gosched()
		}
	}()

	for _, partitions := range []int{3, 4, 3} {
		k.doneReconcilingCallback(partitions)
		m := await(t, observed)
		require.NotNil(t, m)
		require.NotEmpty(t, m.instanceUUID)
		require.Equal(t, partitions, m.partitions)
		for _, family := range []map[int]*stats.Stats{m.e2eStats, m.b2cStats, m.p2bStats, m.producerAckStats} {
			require.Len(t, family, partitions)
			for p := range partitions {
				require.NotNil(t, family[p])
				require.Zero(t, family[p].Len())
			}
		}
		for _, previous := range launched {
			require.NotSame(t, previous, m)
			require.NotEqual(t, previous.instanceUUID, m.instanceUUID)
			require.NotSame(t, previous.e2eStats[0], m.e2eStats[0])
		}
		require.Same(t, m, k.currentMonitor())
		launched = append(launched, m)

		k.changeDetectedCallback()
		require.Nil(t, await(t, observed))
	}
}

func testIncidentShutdown(t *testing.T) {
	for _, phase := range []string{"retry", "withdrawal", "publication"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			k, err := NewKMonFromConfig(&config.KMonConfig{
				ProducerMonitoringTopic: identityTopic,
				ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
			}, ctx)
			require.NoError(t, err)
			tm := k.topicManager
			s := scriptTopicManager(tm)
			s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
			s.see(namedRead(visibleTopic(kadm.TopicID{1}, 2)), 5)
			if phase == "retry" {
				s.see(namedRead(visibleTopic(kadm.TopicID{1}, 2)), 1)
			} else {
				s.see(namedRead(visibleTopic(kadm.TopicID{2}, 2)), 5)
			}
			timers := controlRetries(tm)
			first := make(chan *Monitor, 1)
			paused := make(chan struct{})
			var launched []*Monitor
			k.newMonitor = func(_ *config.KMonConfig, n int) (*Monitor, error) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, identityTopic, client, fmt.Sprint(len(launched)), n, time.Hour, time.Minute, false)
				launched = append(launched, m)
				if phase == "publication" && len(launched) == 2 {
					close(paused)
					<-ctx.Done() // Cancellation after construction, before registration.
				}
				return m, nil
			}
			tm.activeIncident = k.activeIncident
			tm.changeDetectedCallback = func() {
				k.changeDetectedCallback()
				if phase == "withdrawal" && len(launched) == 1 {
					// Wait for cancellation to reach the pass's child context
					// before returning control to reconciliation.
					launched[0].wakeManager()
					cancel()
					launched[0].wakeManager()
				}
			}
			tm.doneReconcilingCallback = func(n int) {
				k.doneReconcilingCallback(n)
				if len(launched) == 1 {
					first <- k.currentMonitor()
				}
			}
			done := make(chan struct{})
			t.Cleanup(func() {
				cancel()
				await(t, done)
				runPromptly(t, k.monitorWG.Wait)
			})
			go func() {
				defer close(done)
				tm.Start(ctx)
			}()
			m := await(t, first)
			m.incident.Store(&staleIncident{instanceUUID: m.instanceUUID})
			m.wakeManager()
			if phase == "retry" {
				timer := await(t, timers)
				cancel()
				await(t, timer.stopped)
			} else if phase == "publication" {
				await(t, paused)
				require.Nil(t, k.currentMonitor())
				require.Empty(t, k.activeIncident())
				runPromptly(t, func() {
					m.wakeManager()
					cancel()
					m.wakeManager()
				})
			}
			await(t, done)
			runPromptly(t, k.monitorWG.Wait)
			require.Equal(t, 1, s.closes)
			require.True(t, tm.reconcileMu.TryLock())
			tm.reconcileMu.Unlock()
			require.NoError(t, s.unexpectedRead)
			require.Empty(t, s.reads)
			require.Len(t, s.requests, 1)
			for _, monitor := range launched {
				require.True(t, monitor.stopping)
				require.Equal(t, 1, monitor.producerClient.(*probeClient).closes)
			}
			switch phase {
			case "retry":
				require.Len(t, launched, 1)
				require.Same(t, m, k.currentMonitor())
			case "withdrawal":
				require.Len(t, launched, 1)
				require.Nil(t, k.currentMonitor())
				require.Empty(t, k.activeIncident())
			case "publication":
				require.Len(t, launched, 2)
				require.Same(t, launched[1], k.currentMonitor())
			}
		})
	}
}
