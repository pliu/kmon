//go:build integration && brokeroutage

package kmon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
)

// Run alone. Broker control belongs to the verifier in the second terminal.
func TestKMonRestartWithOfflineBroker(t *testing.T) {
	seeds, err := integrationBrokers(os.LookupEnv("KMON_TEST_BROKERS"))
	require.NoError(t, err)
	require.Len(t, seeds, 3, "supply all three advertised endpoints on the owned deployment")
	f := &integrationFixture{test: t.Name(), seeds: seeds, logf: t.Logf}
	f.work, f.cancel = context.WithTimeout(context.Background(), 3*time.Minute)
	f.addTopic(integrationTopic("restart"))
	topic := f.topics[0]
	r := &restartExercise{topic: topic}
	t.Cleanup(func() {
		if err := r.cleanup(10*time.Second, 30*time.Second, 10*time.Second); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	t.Logf("topic=%s", topic.name)
	client, err := newFixtureClient(seeds)
	require.NoError(t, err)
	admin := kadm.NewClient(client)
	f.admin = admin
	require.NoError(t, f.reserve())

	first := r.launch(t, "initial", seeds)
	original := first.healthyGrowth(t, kadm.TopicID{})
	td := first.topics[0].last
	topic.last = td
	require.Equal(t, original.id, td.ID)
	r.layout = restartLayout{name: topic.name, id: td.ID}
	for i := range r.layout.replicas {
		r.layout.replicas[i] = td.Partitions[int32(i)].Replicas[0]
	}
	setup := topic.phase("advertised listeners", 5*time.Second)
	defer setup.cancel()
	require.NoError(t, setup.read("actual brokers", func(ctx context.Context) (bool, error) {
		md, err := admin.BrokerMetadata(ctx)
		if err != nil {
			return false, err
		}
		r.layout.addresses, err = brokerAddresses(md)
		return len(r.layout.addresses) == 3, err
	}))
	healthy, err := r.layout.healthySeeds(seeds)
	require.NoError(t, err)
	t.Logf("ID=%s replicas=%v addresses=%v", td.ID, r.layout.replicas, r.layout.addresses)
	settings := r.verifyHealthy(t, admin, original)
	require.NoError(t, r.stop(10*time.Second))

	write := topic.phase("marker", 8*time.Second)
	defer write.cancel()
	marker, err := write.writeMarker()
	require.NoError(t, err)
	require.Equal(t, int32(0), marker.Partition)
	require.GreaterOrEqual(t, marker.Offset, int64(0))

	second := r.launch(t, "healthy restart", seeds)
	restarted := second.healthyGrowth(t, td.ID)
	require.NotEqual(t, original.stats.uuid, restarted.stats.uuid)
	require.Equal(t, settings, r.verifyHealthy(t, admin, restarted))
	verify := second.topics[0].phase("marker persistence", 8*time.Second)
	defer verify.cancel()
	require.NoError(t, verify.readMarker(marker))
	require.NoError(t, verify.checkManagedIdentity(second.k, restarted))
	t.Logf("marker preserved at partition=%d offset=%d %s", marker.Partition, marker.Offset, restarted)
	require.NoError(t, r.stop(10*time.Second))

	stop := topic.phase("broker stop", 40*time.Second)
	defer stop.cancel()
	deadline, _ := stop.ctx.Deadline()
	r.restore = true
	id := r.layout.replicas[stoppedPartition]
	t.Logf("STOP BROKER partition=%d broker=%d address=%s at=%s deadline=%s", stoppedPartition, id, r.layout.addresses[id], stop.started, deadline)
	require.NoError(t, stop.readDuringOutage("only middle leader unavailable", func(ctx context.Context) (bool, error) {
		return r.layout.observe(ctx, stop, true)
	}))
	t.Logf("confirmed outage %s", stop.observed)
	third := r.launch(t, "degraded restart", healthy)
	outage := third.progress(t, r.layout, third.started, true, installation{})
	require.NotContains(t, []string{original.stats.uuid, restarted.stats.uuid}, outage.uuid)
	restoredAt := r.signalRestore()
	require.Equal(t, outage, third.progress(t, r.layout, restoredAt, false, outage))
	require.NoError(t, r.stop(10*time.Second))
}

func (a *liveRestart) healthyGrowth(t *testing.T, id kadm.TopicID) serviceObservation {
	t.Helper()
	p := a.topics[0].phaseAt(a.work, a.owner, a.started, a.started.Add(15*time.Second))
	defer p.cancel()
	obs, err := p.waitGrowth(a.k, serviceTarget{id: id})
	require.NoError(t, err)
	a.checkTiming(t, p.growth.first)
	return obs
}

func (r *restartExercise) verifyHealthy(t *testing.T, admin *kadm.Client, obs serviceObservation) map[string]string {
	t.Helper()
	a := r.current
	p := a.topics[0].phase("healthy layout and effective settings", 5*time.Second)
	defer p.cancel()
	var settings map[string]string
	require.NoError(t, p.read("original log and settings", func(ctx context.Context) (bool, error) {
		before := a.k.currentMonitor()
		ready, err := r.layout.observe(ctx, p, false)
		if err != nil || !ready {
			return false, err
		}
		configs, err := admin.DescribeTopicConfigs(ctx, r.layout.name)
		if err != nil {
			return false, err
		}
		if len(configs) != 1 || configs[0].Name != r.layout.name || configs[0].Err != nil {
			return false, fmt.Errorf("invalid config response for %s", r.layout.name)
		}
		settings = map[string]string{}
		for _, entry := range configs[0].Configs {
			switch entry.Key {
			case "message.timestamp.type", "min.insync.replicas", "retention.ms":
				if _, duplicate := settings[entry.Key]; duplicate || entry.Value == nil || entry.Sensitive {
					return false, fmt.Errorf("bad setting %s", entry.Key)
				}
				settings[entry.Key] = *entry.Value
			}
		}
		require.Same(t, obs.monitor, before)
		require.Same(t, before, a.k.currentMonitor())
		require.Equal(t, []installation{{before, obs.stats.uuid}}, a.events.snapshot().installations)
		return true, ctx.Err()
	}))
	require.Equal(t, map[string]string{"message.timestamp.type": "LogAppendTime", "min.insync.replicas": "1", "retention.ms": "1800000"}, settings)
	t.Logf("%s %s settings=%v", a.owner, p.observed, settings)
	return settings
}

type liveRestart struct {
	*restartLaunch
	started        time.Time
	warmup         atomic.Pointer[time.Time]
	warmupDuration atomic.Int64
	baseline       messageCounters
}

func (r *restartExercise) launch(t *testing.T, label string, seeds []string) *liveRestart {
	t.Helper()
	require.Nil(t, r.current)
	parent := r.topic.f
	f := &integrationFixture{test: parent.test, admin: parent.admin, seeds: seeds, logf: parent.logf}
	f.work, f.cancel = context.WithCancel(parent.work)
	f.addTopic(r.topic.name)
	r.current = &restartLaunch{integrationFixture: f}
	a := &liveRestart{restartLaunch: r.current}
	cfg := f.topics[0].config()
	require.Equal(t, 60, cfg.GetStatsWindowSeconds())
	_, a.baseline = gatherMeasurements(t)
	a.started = time.Now()
	k, err := NewKMonFromConfig(cfg, f.work)
	require.NoError(t, err)
	a.k = k
	if r.topic.owned {
		a.admin = &restartAdmin{topicAdmin: k.topicManager.admin}
		k.topicManager.admin = a.admin
	}
	k.beforeMonitorLaunch = func(m *Monitor) {
		// Observe the actual timer request without changing its duration or clock.
		timer := m.clock.warmupTimer
		m.clock.warmupTimer = func(d time.Duration) *time.Timer {
			now := time.Now()
			a.warmupDuration.Store(int64(d))
			a.warmup.Store(&now)
			return timer(d)
		}
		f.events.install(m)
	}
	r.topic.owned = true
	f.start(label, k.Start, k.monitorWG.Wait)
	t.Logf("%s t0=%s seeds=%v counters=%v", label, a.started, seeds, a.baseline)
	require.Equal(t, time.Hour, k.topicManager.reconciliationInterval)
	return a
}

func (a *liveRestart) checkTiming(t *testing.T, first serviceObservation) {
	t.Helper()
	require.Equal(t, 100*time.Millisecond, first.monitor.sampleFrequency)
	require.Equal(t, 3*time.Second, time.Duration(a.warmupDuration.Load()))
	warmup := a.warmup.Load()
	require.NotNil(t, warmup)
	require.GreaterOrEqual(t, first.at.Sub(*warmup), 3*time.Second)
	t.Logf("%s warmup started=%s first complete samples after %s", a.owner, *warmup, first.at.Sub(*warmup))
}

func (a *liveRestart) progress(t *testing.T, layout restartLayout, start time.Time, down bool, expected installation) installation {
	t.Helper()

	label, budget := "restoration", 30*time.Second
	if down {
		label, budget = "degraded restart", 15*time.Second
	}
	p := a.topics[0].phaseAt(a.work, label, start, start.Add(budget))
	defer p.cancel()
	deadline, _ := p.ctx.Deadline()
	g := restartGrowth{down: down, deadline: deadline}
	err := p.readDuringOutage(fmt.Sprintf("growth on %s down=%t", layout.id, down), func(ctx context.Context) (bool, error) {
		before, err := a.instance(expected)
		if err != nil || before.monitor == nil || a.warmup.Load() == nil {
			return false, err
		}
		expected = before
		ready, readErr := layout.observe(ctx, p, down)
		stats, structureErr := observeMonitor(before.monitor, 3, false)
		metrics := readRestartMetrics(t, a.baseline)
		if _, err := a.instance(before); err != nil {
			return false, err
		}
		if structureErr != nil {
			return false, structureErr
		}
		p.handoff = fmt.Sprintf("%s metrics=%+v", stats, metrics)
		if readErr != nil {
			return false, readErr
		}
		if !ready {
			if down {
				return false, errors.New("lost outage evidence before restoration signal")
			}
			return false, nil
		}
		s := restartSample{serviceObservation{monitor: before.monitor, id: layout.id, stats: stats, installations: 1, at: time.Now()}, metrics}
		n := len(g.samples)
		firstFailure := g.firstFailure
		done, err := g.add(s)
		if done {
			requireBrokerMapping(t, layout.replicas[:]...)
			t.Logf("%s confirmed broker mappings=%v", label, layout.replicas)
			require.Less(t, time.Since(start), budget)
		}
		if down && done {
			present := gatherProcessMetrics(t).present
			fresh := a.k.Ready()
			elapsed := time.Since(start)
			t.Logf("degraded restart elapsed=%s monitor_present=%v ready=%t", elapsed, present, fresh)
			require.Equal(t, 1.0, present)
			require.True(t, fresh)
			require.Less(t, elapsed, budget)
		}
		if down && (firstFailure != g.firstFailure || done) {
			t.Logf("offline partition=%d at=%s elapsed=%s deltas and gauges=%+v", stoppedPartition, s.at, s.at.Sub(start), metrics)
		}
		if len(g.samples) > n {
			t.Logf("%s vector %c at=%s elapsed=%s %s counts=%v metrics=%+v", label, 'A'+n, s.at, s.at.Sub(start), s.serviceObservation, stats.counts, metrics)
		}
		return done, err
	})
	require.NoError(t, err)
	if down {
		a.checkTiming(t, g.samples[0].serviceObservation)
	}
	return expected
}
