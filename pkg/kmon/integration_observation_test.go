//go:build integration

package kmon

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

func TestIntegrationRecoveryObservation(t *testing.T) {
	t.Run("normal growth", testNormalGrowth)
	t.Run("mirror growth", testMirrorGrowth)
	t.Run("growth requires correct topic IDs", testGrowthTopicIDs)
	t.Run("extra installation between reads", testExtraInstallation)
	t.Run("growth deadline", testGrowthDeadline)
	newMonitor := func(id string, populated bool) *Monitor {
		client := &MockKgoClient{}
		m := NewMonitorWithClients(client, "test", client, id, 3, time.Second, time.Minute, false)
		if populated {
			addZeroSamples(m)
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
		t.Parallel()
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
		t.Parallel()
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

func stubRecovery(t *testing.T, mirror bool, age time.Duration) (*integrationPhase, *fixtureStub, *KMon) {
	t.Helper()
	f, s, k, start := stubService(t, mirror)
	fault, err := f.topics[0].beginFault(k, start)
	require.NoError(t, err)
	t0 := time.Now().Add(-age)
	fault.initiated = t0.Add(-time.Millisecond)
	f.events.record(staleIncident{"A", start.monitor.consumerTopic, 2, kerr.UnknownTopicID, t0})
	p, err := fault.waitRecovery()
	require.NoError(t, err)
	t.Cleanup(p.cancel)
	if !mirror {
		client := &MockKgoClient{}
		b := NewMonitorWithClients(client, "test", client, "B", 3, time.Second, time.Minute, false)
		f.events.install(b)
		k.monitor.Store(b)
	}
	s.events = nil
	return p, s, k
}

func testGrowthTopicIDs(t *testing.T) {
	replacement := kadm.TopicID{3}
	for _, tc := range []struct {
		name             string
		mirror           bool
		wrongTopic       string
		wrongID          kadm.TopicID // Zero keeps the original ID from stubService.
		exactDestination kadm.TopicID
	}{
		{name: "original topic on replacement monitor", wrongTopic: "test"},
		{name: "original destination on unchanged mirror", mirror: true, wrongTopic: "destination"},
		{name: "changed mirror source", mirror: true, wrongTopic: "test", wrongID: kadm.TopicID{5}},
		{name: "unexpected mirror destination", mirror: true, wrongTopic: "destination", wrongID: kadm.TopicID{4}, exactDestination: replacement},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p, s, k := stubRecovery(t, tc.mirror, time.Second)
			m := k.currentMonitor()
			addZeroSamples(m)
			original := s.list
			polls := 0
			s.list = func(ctx context.Context, name string) (kadm.TopicDetails, error) {
				details, err := original(ctx, name)
				if name == p.topic.name {
					polls++
					require.LessOrEqual(t, polls, 4)
					addZeroSamples(m)
				}
				// Every vector qualifies on counts alone. Only the first two
				// polls have a wrong ID, so neither can supply the baseline.
				td := details[name]
				if polls <= 2 && name == tc.wrongTopic {
					if tc.wrongID != (kadm.TopicID{}) {
						td.ID = tc.wrongID
					}
				} else if name == p.fault.subscribed {
					td.ID = replacement
				}
				details[name] = td
				return details, err
			}
			result, err := p.waitGrowth(k, serviceTarget{destinationID: tc.exactDestination, minConsume: 2})
			require.NoError(t, err)
			require.Equal(t, 4, polls)
			if tc.mirror {
				require.Equal(t, p.fault.start.id, result.id)
				require.Equal(t, replacement, result.destinationID)
			} else {
				require.Equal(t, replacement, result.id)
			}
			require.Equal(t, 4, p.growth.first.stats.counts["e2eStats"][0])
			require.Equal(t, 5, result.stats.counts["e2eStats"][0])
		})
	}
}

func testNormalGrowth(t *testing.T) {
	t.Parallel()
	p, s, k := stubRecovery(t, false, 5*time.Second)
	m := k.currentMonitor()
	addZeroSamples(m)
	s.list = func(ctx context.Context, name string) (kadm.TopicDetails, error) {
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(deadline), 2*time.Second)
		td := fixtureLayout()
		switch len(s.events) {
		case 1:
			td.ID = kadm.TopicID{8} // Fresh, but not the expected replacement.
		case 2:
			require.Nil(t, p.growth.first.monitor)
			addZeroSamples(m)
		case 3:
			require.Same(t, m, p.growth.first.monitor)
			return nil, kerr.RequestTimedOut
		case 4:
			m.producerAckStats[0].Add(0)
		case 5:
			addZeroSamples(m)
		default:
			t.Fatal("missed complete growth")
		}
		return kadm.TopicDetails{name: td}, nil
	}
	result, err := p.waitGrowth(k, serviceTarget{id: fixtureLayout().ID})
	require.NoError(t, err)
	require.Len(t, s.events, 5)
	require.Same(t, m, result.monitor)
	require.Equal(t, 2, p.growth.first.stats.counts["producerAckStats"][0])
	require.Equal(t, 4, result.stats.counts["producerAckStats"][0])
}

func testMirrorGrowth(t *testing.T) {
	t.Parallel()
	p, s, k := stubRecovery(t, true, time.Second)
	m := k.currentMonitor()
	dest := p.fault.start.destination
	original := s.list
	target := serviceTarget{destinationID: kadm.TopicID{3}, minConsume: 2}
	addZeroSamples(m)
	reads := 0
	s.list = func(ctx context.Context, name string) (kadm.TopicDetails, error) {
		details, err := original(ctx, name)
		td := details[name]
		if name == "test" {
			reads++
		} else {
			td.ID = target.destinationID
			switch reads {
			case 1:
				m.b2cStats[0].Add(0)
			case 2:
				m.p2bStats[0].Add(0)
			case 3:
				require.Nil(t, p.growth.first.monitor)
				m.e2eStats[0].Add(0)
			case 4:
				require.Same(t, m, p.growth.first.monitor)
				addZeroSamples(m)
			}
		}
		details[name] = td
		return details, err
	}
	result, err := p.waitGrowth(k, target)
	require.NoError(t, err)
	require.Equal(t, 4, reads)
	require.Same(t, m, result.monitor)
	require.Equal(t, target.destinationID, result.destinationID)
	require.Equal(t, p.fault.start.id, result.id)
	require.Equal(t, 1, p.growth.first.stats.counts["producerAckStats"][0])
	require.Equal(t, 2, p.growth.first.stats.counts["e2eStats"][0])

	target.destination = dest
	target.id = result.id
	target.unchanged = &result
	require.True(t, target.matches(result))
	for _, family := range []string{"p2bStats", "b2cStats", "e2eStats"} {
		below := result
		below.stats, err = observeMonitor(m, 3, true)
		require.NoError(t, err)
		below.stats.counts[family][0] = target.minConsume - 1
		require.False(t, target.matches(below), family)
	}
	for _, change := range []func(*serviceObservation){
		func(o *serviceObservation) { o.monitor = &Monitor{} },
		func(o *serviceObservation) { o.stats.uuid = "C" },
		func(o *serviceObservation) { o.id[0]++ },
		func(o *serviceObservation) { o.destinationID[0]++ },
	} {
		other := result
		change(&other)
		require.False(t, target.matches(other))
	}
}

func testExtraInstallation(t *testing.T) {
	t.Parallel()
	p, s, k := stubRecovery(t, false, time.Second)
	m := k.currentMonitor()
	addZeroSamples(m)
	s.list = func(_ context.Context, name string) (kadm.TopicDetails, error) {
		if len(s.events) == 2 {
			// Both pointer loads still see B, even with complete growth.
			p.topic.f.events.install(&Monitor{instanceUUID: "C"})
			addZeroSamples(m)
		}
		return kadm.TopicDetails{name: fixtureLayout()}, nil
	}
	_, err := p.waitGrowth(k, serviceTarget{})
	require.ErrorContains(t, err, "extra monitor installation")
	for _, id := range []string{"A", "B", "C"} {
		require.ErrorContains(t, err, fmt.Sprintf("UUID=%q", id))
	}
	require.Len(t, s.events, 2)
}

func testGrowthDeadline(t *testing.T) {
	t.Parallel()
	p, s, k := stubRecovery(t, false, 15*time.Second-350*time.Millisecond)
	m := k.currentMonitor()
	addZeroSamples(m)
	deadline := p.started.Add(15 * time.Second)
	s.list = func(ctx context.Context, name string) (kadm.TopicDetails, error) {
		end, _ := ctx.Deadline()
		require.Equal(t, deadline, end)
		switch len(s.events) {
		case 1:
			k.monitor.Store(nil)
		case 2:
			k.monitor.Store(m)
		case 3: // Baseline
		case 4:
			m.p2bStats[2].Add(0)
		default:
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return kadm.TopicDetails{name: fixtureLayout()}, nil
	}
	_, err := p.waitGrowth(k, serviceTarget{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	for _, evidence := range []string{"phase=stale ID recovery", "topic=test", "elapsed=", "expected=strict growth", "deadline=" + deadline.String(),
		"t0=" + p.started.String(), fixtureLayout().ID.String(), "partition=2 leader=3", "changed during read", `UUID="A"`, `UUID="B"`, "installations=[",
		"baseline=(", "p2bStats:map[0:1 1:1 2:1]", "latest=(", "p2bStats:map[0:1 1:1 2:2]", "last Kafka error=context deadline exceeded"} {
		require.ErrorContains(t, err, evidence)
	}
}

func TestIntegrationMonitorObservation(t *testing.T) {
	t.Run("growth requires a single complete vector", testGrowthVectors)
	newMonitor := func(id string, mirror bool) *Monitor {
		client := &MockKgoClient{}
		return NewMonitorWithClients(client, "topic", client, id, 3, time.Second, time.Minute, mirror)
	}

	t.Run("nil is pending", func(t *testing.T) {
		obs, err := observeMonitor(nil, 3, false)
		require.NoError(t, err)
		require.False(t, obs.samplesReady)
		require.Contains(t, obs.String(), "monitor=nil")
	})

	for _, tc := range []struct {
		name   string
		mirror bool
		change func(*Monitor)
		want   string
	}{
		{"empty UUID", false, func(m *Monitor) { m.instanceUUID = "" }, "nonempty UUID"},
		{"wrong mode", false, func(m *Monitor) { m.isMirror = true }, "mirror=false"},
		{"wrong physical count", true, func(m *Monitor) { m.partitions = 1 }, "3 physical partitions"},
		{"missing family", false, func(m *Monitor) { m.b2cStats = nil }, "missing b2cStats[0]"},
		{"nil statistic", false, func(m *Monitor) { m.producerAckStats[2] = nil }, "nil producerAckStats[2]"},
		{"wrong key", false, func(m *Monitor) {
			m.p2bStats[3] = m.p2bStats[1]
			delete(m.p2bStats, 1)
		}, "missing p2bStats[1]"},
		{"extra mirror key", true, func(m *Monitor) { m.e2eStats[1] = m.e2eStats[0] }, "unexpected keys in e2eStats: [0 1]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMonitor("invalid", tc.mirror)
			tc.change(m)
			obs, err := observeMonitor(m, 3, tc.mirror)
			require.ErrorContains(t, err, tc.want)
			require.False(t, obs.samplesReady)
			require.Empty(t, obs.counts)
		})
	}

	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("mirror=%t", mirror), func(t *testing.T) {
			m := newMonitor("first", mirror)
			keys := []int{0, 1, 2}
			if mirror {
				keys = []int{0}
			}
			for _, i := range keys {
				m.producerAckStats[i].Add(0)
			}
			warmup, err := observeMonitor(m, 3, mirror)
			require.NoError(t, err)
			require.False(t, warmup.samplesReady)

			last := keys[len(keys)-1]
			for _, i := range keys {
				m.p2bStats[i].Add(0)
				m.e2eStats[i].Add(0)
				if i != last {
					m.b2cStats[i].Add(0)
				}
			}
			partial, err := observeMonitor(m, 3, mirror)
			require.NoError(t, err)
			require.False(t, partial.samplesReady)
			require.Contains(t, partial.counts["b2cStats"], last)
			require.Zero(t, partial.counts["b2cStats"][last])

			m.b2cStats[last].Add(0)
			full, err := observeMonitor(m, 3, mirror)
			require.NoError(t, err)
			require.True(t, full.samplesReady)
			require.Equal(t, "first", full.uuid)
			require.Equal(t, mirror, full.mirror)
			require.Equal(t, 3, full.partitions)

			fresh, err := observeMonitor(newMonitor("second", mirror), 3, mirror)
			require.NoError(t, err)
			require.False(t, fresh.samplesReady)
			require.Equal(t, "second", fresh.uuid)
			for _, name := range []string{"producerAckStats", "p2bStats", "b2cStats", "e2eStats"} {
				require.Equal(t, keys, full.keys[name])
				require.Len(t, fresh.counts[name], len(keys))
				for _, i := range keys {
					require.Equal(t, 1, full.counts[name][i])
					require.Zero(t, fresh.counts[name][i])
				}
			}
		})
	}
}

func addZeroSamples(m *Monitor) {
	for i := range m.producerAckStats {
		m.producerAckStats[i].Add(0)
		m.p2bStats[i].Add(0)
		m.b2cStats[i].Add(0)
		m.e2eStats[i].Add(0)
	}
}

func testGrowthVectors(t *testing.T) {
	_, _, _, start := stubService(t, false)
	m := start.monitor
	snapshot := func(at time.Time) serviceObservation {
		obs := start
		obs.at = at
		var err error
		obs.stats, err = observeMonitor(m, 3, false)
		require.NoError(t, err)
		return obs
	}
	addZeroSamples(m)
	var growth sampleGrowth
	require.False(t, growth.advanced(snapshot(start.at)))
	addZeroSamples(m)
	later := start.at.Add(time.Second)
	// Different polls each miss a different entry. Their union would pass.
	for family, counts := range growth.first.stats.counts {
		for i, n := range counts {
			require.Equal(t, 1, n)
			partial := snapshot(later)
			partial.stats.counts[family][i] = 1
			require.False(t, growth.advanced(partial), "%s[%d] flat", family, i)
		}
	}
	for _, change := range []func(*serviceObservation){
		func(o *serviceObservation) { o.monitor = &Monitor{} },
		func(o *serviceObservation) { o.stats.uuid = "C" },
		func(o *serviceObservation) { o.id[0]++ },
		func(o *serviceObservation) { o.destinationID[0]++ },
		func(o *serviceObservation) { o.at = start.at },
	} {
		other := snapshot(later)
		change(&other)
		require.False(t, growth.advanced(other))
	}
	require.True(t, growth.advanced(snapshot(later)))
}
