//go:build integration

package kmon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

const stoppedPartition = 1

// The reference comes from the healthy log, never from a computed assignment.
type restartLayout struct {
	name      string
	id        kadm.TopicID
	replicas  [3]int32
	addresses map[int32]string
}

func brokerAddresses(md kadm.Metadata) (map[int32]string, error) {
	addresses := make(map[int32]string)
	for _, b := range md.Brokers {
		if b.NodeID < 0 || addresses[b.NodeID] != "" || b.Host == "" || b.Port < 1 || b.Port > 65535 {
			return nil, fmt.Errorf("bad broker metadata %v", md.Brokers)
		}
		addresses[b.NodeID] = net.JoinHostPort(b.Host, strconv.Itoa(int(b.Port)))
	}
	return addresses, nil
}

func (l restartLayout) healthySeeds(seeds []string) ([]string, error) {
	remaining := slices.Clone(seeds)
	var healthy []string
	for i, id := range l.replicas {
		addr, ok := l.addresses[id]
		index := slices.Index(remaining, addr)
		if !ok || index < 0 || len(l.addresses) != 3 || id < 0 || slices.Contains(l.replicas[:i], id) || slices.Contains(remaining[index+1:], addr) {
			return nil, fmt.Errorf("assignments %v and advertised brokers %v do not match seeds %v", l.replicas, l.addresses, seeds)
		}
		remaining = slices.Delete(remaining, index, index+1)
		if i != stoppedPartition {
			healthy = append(healthy, addr)
		}
	}
	if len(remaining) > 0 {
		return nil, fmt.Errorf("unexpected seeds %v", remaining)
	}
	return healthy, nil
}

// Only partition 1 can transition. A stale view of that transition can be
// polled again, but a different log, assignment or failed peer is fatal.
func (l restartLayout) check(td kadm.TopicDetail, down bool) (bool, error) {
	if td.Err != nil || td.Topic != l.name || td.ID != l.id || l.id == (kadm.TopicID{}) || len(td.Partitions) != 3 {
		return false, fmt.Errorf("expected %s ID %s, got %q %s", l.name, l.id, td.Topic, describeTopic(td))
	}
	ready := true
	for i, id := range l.replicas {
		p, ok := td.Partitions[int32(i)]
		if !ok || p.Topic != l.name || p.Partition != int32(i) || len(p.Replicas) != 1 || p.Replicas[0] != id ||
			(p.Leader != id && p.Leader != -1) || (p.Err != nil && !errors.Is(p.Err, kerr.LeaderNotAvailable)) ||
			(len(p.OfflineReplicas) > 0 && !slices.Equal(p.OfflineReplicas, []int32{id})) {
			return false, fmt.Errorf("expected partition %d on broker %d, got %+v", i, id, p)
		}
		lost := p.Leader == -1 || p.Err != nil
		if i != stoppedPartition {
			if lost || len(p.OfflineReplicas) > 0 {
				return false, fmt.Errorf("unexpected unavailable peer %+v", p)
			}
		} else {
			ready = lost == down && (lost || len(p.OfflineReplicas) == 0)
		}
	}
	return ready, nil
}

// Corroborate the name, listing and live endpoints in one bounded observation.
func (l restartLayout) observe(ctx context.Context, p *integrationPhase, down bool) (bool, error) {
	admin := p.topic.f.admin
	ready := true
	for _, names := range [][]string{{l.name}, nil} {
		topics, err := admin.ListTopics(ctx, names...)
		if err != nil {
			return false, err
		}
		td, ok := topics[l.name]
		if !ok || len(names) == 1 && len(topics) != 1 {
			return false, fmt.Errorf("unexpected response to ListTopics(%v): %v", names, topics.Names())
		}
		match, err := l.check(td, down)
		if err != nil {
			return false, err
		}
		ready = ready && match
		p.observed = describeTopic(td)
	}
	md, err := admin.BrokerMetadata(ctx)
	if err != nil {
		return false, err
	}
	addresses, err := brokerAddresses(md)
	if err != nil {
		return false, err
	}
	p.observed += fmt.Sprintf(" live=%v controller=%d", addresses, md.Controller)
	want := maps.Clone(l.addresses)
	if down {
		delete(want, l.replicas[stoppedPartition])
	}
	for id, addr := range addresses {
		if l.addresses[id] != addr {
			return false, fmt.Errorf("unexpected broker %d at %s", id, addr)
		}
	}
	return ready && maps.Equal(want, addresses) && addresses[md.Controller] != "", ctx.Err()
}

type restartMetrics struct {
	active                       [3]float64
	last                         [3]float64
	produced, consumed, failures float64
	latency                      bool
}

func readRestartMetrics(t *testing.T, baseline messageCounters) restartMetrics {
	t.Helper()
	gauges, counters := gatherMeasurements(t)
	offline := strconv.Itoa(stoppedPartition)
	delta := func(name string) float64 {
		key := counterSeries{name, offline}
		return counters[key] - baseline[key]
	}
	m := restartMetrics{produced: delta(producedMetric), consumed: delta(consumedMetric), failures: delta(produceFailureMetric)}
	for key := range gauges {
		if key.partition == offline {
			m.latency = true
		}
	}
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		var values *[3]float64
		switch family.GetName() {
		case "kmon_partition_active":
			values = &m.active
		case "kmon_last_successful_consume_timestamp_seconds":
			values = &m.last
		default:
			continue
		}
		require.Len(t, family.Metric, 3)
		seen := map[int]bool{}
		for _, metric := range family.Metric {
			require.Len(t, metric.Label, 1)
			require.Equal(t, "partition", metric.Label[0].GetName())
			i, err := strconv.Atoi(metric.Label[0].GetValue())
			require.NoError(t, err)
			require.Contains(t, []int{0, 1, 2}, i)
			require.False(t, seen[i])
			seen[i] = true
			require.NotNil(t, metric.Gauge)
			require.NotNil(t, metric.Gauge.Value)
			values[i] = metric.Gauge.GetValue()
		}
		require.Len(t, seen, 3)
	}
	require.Equal(t, [3]float64{1, 1, 1}, m.active)
	return m
}

type restartSample struct {
	serviceObservation
	metrics restartMetrics
}

// Freeze each complete vector. No combination of partial advances on
// different polls can supply a single step.
type restartGrowth struct {
	down         bool
	deadline     time.Time
	samples      []restartSample
	firstFailure float64
}

func (g *restartGrowth) add(s restartSample) (bool, error) {
	if !s.at.Before(g.deadline) {
		return false, context.DeadlineExceeded
	}
	if s.monitor == nil || s.installations != 1 || s.stats.uuid == "" || s.id == (kadm.TopicID{}) || s.metrics.active != [3]float64{1, 1, 1} {
		return false, fmt.Errorf("invalid instance %s metrics=%+v", s.serviceObservation, s.metrics)
	}
	var prev restartSample
	if n := len(g.samples); n > 0 {
		prev = g.samples[n-1]
		if s.monitor != prev.monitor || s.stats.uuid != prev.stats.uuid || s.id != prev.id || !s.at.After(prev.at) {
			return false, fmt.Errorf("discontinuous sample %s after %s", s.serviceObservation, prev.serviceObservation)
		}
	}
	m := s.metrics
	if g.down && (m.last[stoppedPartition] != 0 || m.produced != 0 || m.consumed != 0 || m.latency) {
		return false, fmt.Errorf("unexpected offline activity %+v", m)
	}
	// Failure callbacks may start only after C. Require two positive
	// post-launch deltas on distinct observations without moving C.
	if g.down && g.firstFailure == 0 && m.failures > 0 {
		g.firstFailure = m.failures
	}
	advanced := true
	for i, ts := range m.last {
		offline := g.down && i == stoppedPartition
		if !offline && !(ts > prev.metrics.last[i]) {
			advanced = false
		}
		for _, family := range []string{"producerAckStats", "p2bStats", "b2cStats", "e2eStats"} {
			counts := s.stats.counts[family]
			n, ok := counts[i]
			if !ok || len(counts) != 3 || offline && n != 0 {
				return false, fmt.Errorf("invalid %s: %v", family, counts)
			}
			if !offline && n <= prev.stats.counts[family][i] {
				advanced = false
			}
		}
	}
	if g.down && len(g.samples) == 3 {
		return m.failures > g.firstFailure, nil
	}
	if !advanced {
		return false, nil
	}
	g.samples = append(g.samples, s)
	if !g.down {
		return len(g.samples) == 2, nil
	}
	return len(g.samples) >= 3 && m.failures > g.firstFailure, nil
}
