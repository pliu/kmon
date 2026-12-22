//go:build integration

package kmon

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

func TestKMonIntegration(t *testing.T) {
	t.Parallel()
	topic := newIntegrationFixture(t, "service").topics[0]
	input := topic.config()
	input.SampleFrequencyMs = 200
	input.TopicReconciliationFrequencyMin = 1
	data, err := json.Marshal(input)
	require.NoError(t, err)
	cfg, err := config.GetKMonConfigFromBytes(&data)
	require.NoError(t, err)

	kmon, err := NewKMonFromConfig(cfg, topic.f.work)
	require.NoError(t, err)
	kmon.topicManager.reconciliationInterval = 3 * time.Second
	topic.owned = true
	topic.f.start("KMon", kmon.Start, kmon.monitorWG.Wait)

	first := waitForRecovery(t, topic, kmon, "startup", true)

	deletion := topic.phase("explicit deletion", 8*time.Second)
	defer deletion.cancel()
	deletion.observed += fmt.Sprintf(" monitor=%p %s", first.monitor, first.stats)
	require.NoError(t, deletion.delete(false))
	t.Logf("%s deletion acknowledged after %s for %s", topic.name, time.Since(deletion.started), first)

	second := waitForRecovery(t, topic, kmon, "deletion recovery", false, first)
	four := recreateWithFourPartitions(t, topic, kmon, first, second)
	waitForRecovery(t, topic, kmon, "size correction", true, first, second, four)
}

func waitForRecovery(t *testing.T, topic *fixtureTopic, kmon *KMon, phase string, samples bool, previous ...serviceObservation) serviceObservation {
	t.Helper()
	p := topic.phase(phase, 15*time.Second)
	defer p.cancel()
	result, err := p.waitService(kmon.currentMonitor, serviceTarget{samples: samples, previous: previous})
	require.NoError(t, err)
	t.Logf("%s %s after %s: %s", topic.name, phase, time.Since(p.started), p.observed)
	return result
}

func recreateWithFourPartitions(t *testing.T, topic *fixtureTopic, kmon *KMon, first, second serviceObservation) serviceObservation {
	t.Helper()
	p := topic.phase("four-partition fault", 8*time.Second)
	defer p.cancel()
	four := second
	err := p.withFaultGuard(&kmon.topicManager.reconcileMu, func() error {
		if err := p.waitTopic("3 ready partitions with ID "+second.id.String(), func(td kadm.TopicDetail) (bool, error) {
			return td.ID == second.id && topicReady(td, 3, 1), nil
		}); err != nil {
			return err
		}
		if m := kmon.currentMonitor(); m != second.monitor {
			return p.failure("unchanged monitor before deletion", fmt.Errorf("current monitor=%p", m))
		}
		if err := p.delete(false); err != nil {
			return err
		}
		if err := p.createFourPartitions(); err != nil {
			return err
		}
		if err := p.ready(4, 1, second.id); err != nil {
			return err
		}
		if m := kmon.currentMonitor(); m != second.monitor {
			return p.failure("unchanged monitor after recreation", fmt.Errorf("current monitor=%p", m))
		}
		four.id = topic.last.ID
		if four.id == first.id {
			return p.failure("distinct four-partition topic ID", fmt.Errorf("reused startup ID %s", first.id))
		}
		t.Logf("%s four-partition fault after %s: %s with monitor=%p %s", topic.name, time.Since(p.started), p.observed, second.monitor, second.stats)
		return nil
	})
	require.NoError(t, err, "expected monitor=%p %s", second.monitor, second.stats)
	return four
}

func TestIntegrationRecoveryObservation(t *testing.T) {
	newMonitor := func(id string, populated bool) *Monitor {
		client := &MockKgoClient{}
		m := NewMonitorWithClients(client, "test", client, id, 3, time.Second, time.Minute, false)
		if populated {
			for i := range 3 {
				m.producerAckStats[i].Add(0)
				m.p2bStats[i].Add(0)
				m.b2cStats[i].Add(0)
				m.e2eStats[i].Add(0)
			}
		}
		return m
	}
	a, b, c := newMonitor("A", true), newMonitor("B", true), newMonitor("C", true)
	empty := newMonitor("empty", false)
	first := serviceObservation{id: kadm.TopicID{1}, monitor: a, stats: monitorObservation{uuid: "A"}}
	second := serviceObservation{id: kadm.TopicID{2}, monitor: b, stats: monitorObservation{uuid: "B"}}
	four := serviceObservation{id: kadm.TopicID{4}, monitor: b, stats: second.stats}
	recovery := serviceTarget{samples: true, previous: []serviceObservation{first, second, four}}
	intermediate := serviceTarget{previous: []serviceObservation{first}}
	fresh := fixtureLayout()
	stale := func(id kadm.TopicID) kadm.TopicDetail {
		td := fixtureLayout()
		td.ID = id
		return td
	}
	reused := newMonitor("A", true)
	for _, tc := range []struct {
		name          string
		target        serviceTarget
		topic         kadm.TopicDetail
		before, after *Monitor
		ready         bool
	}{
		{"zero ID", recovery, stale(kadm.TopicID{}), c, c, false},
		{"stale startup ID", recovery, stale(first.id), c, c, false},
		{"stale replacement ID", recovery, stale(second.id), c, c, false},
		{"stale fault ID", recovery, stale(four.id), c, c, false},
		{"nil during replacement", recovery, fresh, nil, nil, false},
		{"unchanged monitor", recovery, fresh, b, b, false},
		{"old startup monitor", recovery, fresh, a, a, false},
		{"new pointer reusing UUID", recovery, fresh, reused, reused, false},
		{"replacement during read", recovery, fresh, c, empty, false},
		{"old populated monitors cannot supply new samples", recovery, fresh, empty, empty, false},
		{"intermediate needs no samples", intermediate, fresh, empty, empty, true},
		{"coherent fresh recovery", recovery, fresh, c, c, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s := stubFixture(t)
			p := f.topics[0].phase("observation", time.Second)
			defer p.cancel()
			current := tc.before
			s.list = func(context.Context, string) (kadm.TopicDetails, error) {
				current = tc.after
				return kadm.TopicDetails{"test": tc.topic}, nil
			}
			obs, ready, err := p.observeService(p.ctx, func() *Monitor { return current }, tc.target)
			require.NoError(t, err)
			require.Equal(t, tc.ready, ready)
			require.Same(t, tc.before, obs.monitor)
			require.Equal(t, tc.topic.ID, obs.id)
			if tc.before != tc.after {
				require.Contains(t, p.observed, "changed during read")
			}
		})
	}

	t.Run("malformed monitor fails immediately", func(t *testing.T) {
		f, s := stubFixture(t)
		s.list = func(context.Context, string) (kadm.TopicDetails, error) {
			return kadm.TopicDetails{"test": fresh}, nil
		}
		m := newMonitor("broken", false)
		delete(m.p2bStats, 2)
		p := f.topics[0].phase("recovery", time.Second)
		defer p.cancel()
		_, err := p.waitService(func() *Monitor { return m }, intermediate)
		require.ErrorContains(t, err, "missing p2bStats[2]")
		require.Len(t, s.events, 1)

		// A concurrent retriable metadata error must not mask the malformed monitor.
		s.list = func(context.Context, string) (kadm.TopicDetails, error) { return nil, kerr.RequestTimedOut }
		_, err = p.waitService(func() *Monitor { return m }, intermediate)
		require.ErrorContains(t, err, "missing p2bStats[2]")
		require.ErrorContains(t, err, kerr.RequestTimedOut.Error())
		require.Len(t, s.events, 2)
	})

	t.Run("timeout keeps last snapshot", func(t *testing.T) {
		f, s := stubFixture(t)
		s.list = func(ctx context.Context, _ string) (kadm.TopicDetails, error) {
			if len(s.events) == 1 {
				return kadm.TopicDetails{"test": fresh}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		p := f.topics[0].phase("recovery", 250*time.Millisecond)
		defer p.cancel()
		_, err := p.waitService(func() *Monitor { return empty }, recovery)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, fresh.ID.String())
		require.ErrorContains(t, err, `UUID="empty"`)
		require.ErrorContains(t, err, "e2eStats:map[0:0 1:0 2:0]")
		require.ErrorContains(t, err, "last Kafka error=context deadline exceeded")
	})

	t.Run("busy guard times out without entering", func(t *testing.T) {
		f, _ := stubFixture(t)
		p := f.topics[0].phase("fault", 100*time.Millisecond)
		defer p.cancel()
		var mu sync.Mutex
		mu.Lock()
		entered := false
		err := p.withFaultGuard(&mu, func() error {
			entered = true
			return nil
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "busy=true")
		require.False(t, entered)
		require.False(t, mu.TryLock())
		mu.Unlock()
		require.True(t, mu.TryLock())
		mu.Unlock()
	})

	t.Run("ambiguous write releases guard without retry", func(t *testing.T) {
		f, s := stubFixture(t)
		f.topics[0].owned = true
		s.createErr = kerr.RequestTimedOut
		p := f.topics[0].phase("fault", time.Second)
		defer p.cancel()
		var mu sync.Mutex
		err := p.withFaultGuard(&mu, func() error {
			require.False(t, mu.TryLock())
			return p.createFourPartitions()
		})
		require.ErrorIs(t, err, s.createErr)
		require.Equal(t, []string{"create test"}, s.events)
		require.True(t, mu.TryLock())
		mu.Unlock()
	})

	t.Run("cancellation during deletion releases guard", func(t *testing.T) {
		f, s := stubFixture(t)
		p := f.topics[0].phase("fault", time.Second)
		defer p.cancel()
		var mu sync.Mutex
		f.topics[0].owned = true
		s.onDelete = func(context.Context, string) {
			require.False(t, mu.TryLock())
			f.cancel()
		}
		err := p.withFaultGuard(&mu, func() error { return p.delete(false) })
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, mu.TryLock())
		mu.Unlock()
	})
}
