//go:build integration

package kmon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestRestartObservation(t *testing.T) {
	t.Run("named and listed evidence", testRestartLayout)
	t.Run("frozen vectors", testRestartVectors)
	t.Run("cleanup", testRestartCleanup)
	t.Run("missed installation", func(t *testing.T) {
		f, _, k, obs := stubService(t, false)
		a := restartLaunch{integrationFixture: f, k: k, admin: &restartAdmin{}}
		before, err := a.instance(installation{})
		require.NoError(t, err)
		require.Same(t, obs.monitor, before.monitor)
		f.events.install(&Monitor{instanceUUID: "unseen"})
		_, err = a.instance(before)
		require.ErrorContains(t, err, "unexpected lifecycle")
	})
	t.Run("real gauges and cumulative baselines", func(t *testing.T) {
		_, _, _, obs := stubService(t, false)
		m := obs.monitor
		t.Cleanup(m.retireGauges)
		m.startFreshness(context.Background())
		_, baseline := gatherMeasurements(t)
		require.Equal(t, restartMetrics{active: [3]float64{1, 1, 1}}, readRestartMetrics(t, baseline))
	})
	t.Run("forward all write paths", func(t *testing.T) {
		s := newTopicScript()
		a := restartAdmin{topicAdmin: s}
		ctx := context.Background()
		_, err := a.Request(ctx, &kmsg.CreateTopicsRequest{})
		require.NoError(t, err)
		_, err = a.Request(ctx, &kmsg.DeleteTopicsRequest{Topics: []kmsg.DeleteTopicsRequestTopic{{}}})
		require.NoError(t, err)
		_, err = a.DeleteTopic(ctx, identityTopic)
		require.NoError(t, err)
		require.Equal(t, int32(3), a.writes.Load())
		require.Equal(t, []string{"create", "delete", "delete " + identityTopic}, s.events)
	})
}

type restartStub struct {
	*fixtureStub
	named, listed kadm.TopicDetail
	md            kadm.Metadata
	polls         int
	onHealth      func()
	healthErr     error
}

func (s *restartStub) BrokerMetadata(context.Context) (kadm.Metadata, error) {
	s.events = append(s.events, "health")
	s.polls++
	if s.onHealth != nil {
		s.onHealth()
	}
	return s.md, s.healthErr
}

func (s *restartStub) ListTopics(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
	if len(names) == 0 {
		s.events = append(s.events, "listing")
		if s.listed.Topic == "" {
			return kadm.TopicDetails{}, nil
		}
		return kadm.TopicDetails{"test": s.listed}, nil
	}
	if s.named.Topic == "" {
		return s.fixtureStub.ListTopics(ctx, names...)
	}
	s.events = append(s.events, "named")
	return kadm.TopicDetails{"test": s.named}, nil
}

func restartScript(t *testing.T) (*restartExercise, *restartStub) {
	t.Helper()
	f, stub := stubFixture(t)
	s := &restartStub{fixtureStub: stub, named: fixtureLayout(), listed: fixtureLayout()}
	s.md = kadm.Metadata{Controller: 1, Brokers: kadm.BrokerDetails{
		{NodeID: 1, Host: "a", Port: 91}, {NodeID: 3, Host: "c", Port: 93}, {NodeID: 2, Host: "b", Port: 92},
	}}
	f.admin = s
	l := restartLayout{name: "test", id: s.named.ID, replicas: [3]int32{1, 2, 3}, addresses: map[int32]string{1: "a:91", 2: "b:92", 3: "c:93"}}
	// Advance the stability clock by one second per scripted broker read.
	now := func() time.Time { return time.Unix(int64(s.polls), 0) }
	return &restartExercise{topic: f.topics[0], layout: l, healthNow: now}, s
}

func testRestartLayout(t *testing.T) {
	r, s := restartScript(t)
	l := r.layout
	seeds, err := l.healthySeeds([]string{"b:92", "c:93", "a:91"})
	require.NoError(t, err)
	require.Equal(t, []string{"a:91", "c:93"}, seeds)
	_, err = l.healthySeeds([]string{"wrong:92", "c:93", "a:91"})
	require.Error(t, err)
	p := r.topic.phase("outage", time.Second)
	defer p.cancel()
	s.md.Brokers = s.md.Brokers[:2]
	part := s.named.Partitions[1]
	part.Leader = -1
	s.named.Partitions[1] = part
	ok, err := l.observe(p.ctx, p, true)
	require.NoError(t, err)
	require.False(t, ok, "listing still healthy")
	part.Err = fmt.Errorf("offline: %w", kerr.LeaderNotAvailable)
	s.listed.Partitions[1] = part
	ok, err = l.observe(p.ctx, p, true)
	require.NoError(t, err)
	require.True(t, ok)
	s.md.Brokers[0].Host = "wrong"
	_, err = l.observe(p.ctx, p, true)
	require.Error(t, err)
	s.md.Brokers[0].Host = "a"
	for _, td := range []*kadm.TopicDetail{&s.named, &s.listed} {
		td.ID = kadm.TopicID{99}
		_, err = l.observe(p.ctx, p, true)
		require.Error(t, err)
		td.ID = l.id
		original := td.Partitions[1]
		for _, change := range []func(*kadm.PartitionDetail){
			func(p *kadm.PartitionDetail) { p.Replicas = []int32{3} },
			func(p *kadm.PartitionDetail) { p.Leader = 1 },
			func(p *kadm.PartitionDetail) { p.Err = kerr.TopicAuthorizationFailed },
		} {
			bad := original
			change(&bad)
			td.Partitions[1] = bad
			_, err = l.observe(p.ctx, p, true)
			require.Error(t, err)
		}
		td.Partitions[1] = original
	}
}

func testRestartVectors(t *testing.T) {
	_, _, _, obs := stubService(t, false)
	t0 := time.Unix(100, 0)
	sample := func(n int, down bool) restartSample {
		s := restartSample{serviceObservation: obs}
		s.at = t0.Add(time.Duration(n) * time.Second)
		s.stats.counts = map[string]map[int]int{}
		s.metrics.active = [3]float64{1, 1, 1}
		s.metrics.failures = float64(n)
		for _, name := range []string{"producerAckStats", "p2bStats", "b2cStats", "e2eStats"} {
			c := map[int]int{}
			for i := range 3 {
				c[i] = n
				s.metrics.last[i] = float64(n)
				if down && i == 1 {
					c[i] = 0
					s.metrics.last[i] = 0
				}
			}
			s.stats.counts[name] = c
		}
		return s
	}
	growth := func() restartGrowth { return restartGrowth{down: true, deadline: t0.Add(15 * time.Second)} }
	step := func(g *restartGrowth, s restartSample, done bool) {
		t.Helper()
		got, err := g.add(s)
		require.NoError(t, err)
		require.Equal(t, done, got)
	}
	g := growth()
	one := sample(1, true)
	for _, c := range one.stats.counts {
		c[2] = 0
	}
	step(&g, one, false)
	require.Empty(t, g.samples)
	step(&g, sample(2, true), false)
	flat := sample(3, true)
	flat.stats.counts["b2cStats"][2] = 2
	step(&g, flat, false)
	require.Len(t, g.samples, 1)
	step(&g, sample(3, true), false)
	require.Len(t, g.samples, 2)
	noTime := sample(4, true)
	noTime.metrics.last[0] = 3
	step(&g, noTime, false)
	step(&g, sample(4, true), true)
	require.Len(t, g.samples, 3)

	for name, change := range map[string]func(*restartSample){
		"offline window":     func(s *restartSample) { s.stats.counts["producerAckStats"][1] = 1 },
		"missing index":      func(s *restartSample) { delete(s.stats.counts["p2bStats"], 1) },
		"wrong ID":           func(s *restartSample) { s.id = kadm.TopicID{9} },
		"wrong UUID":         func(s *restartSample) { s.stats.uuid = "new" },
		"changed pointer":    func(s *restartSample) { s.monitor = &Monitor{} },
		"extra installation": func(s *restartSample) { s.installations++ },
		"late C":             func(s *restartSample) { s.at = t0.Add(15 * time.Second) },
		"successful produce": func(s *restartSample) { s.metrics.produced++ },
		"successful consume": func(s *restartSample) { s.metrics.consumed++ },
		"nonzero timestamp":  func(s *restartSample) { s.metrics.last[1]++ },
		"inactive":           func(s *restartSample) { s.metrics.active[1] = 0 },
		"latency child":      func(s *restartSample) { s.metrics.latency = true },
	} {
		t.Run(name, func(t *testing.T) {
			g := growth()
			step(&g, sample(1, true), false)
			step(&g, sample(2, true), false)
			c := sample(3, true)
			change(&c)
			done, err := g.add(c)
			require.Error(t, err)
			require.False(t, done)
		})
	}
	g = growth()
	for n := 1; n <= 3; n++ {
		s := sample(n, true)
		s.metrics.failures = 7
		step(&g, s, false)
	}
	lateFailure := sample(4, true)
	lateFailure.metrics.failures = 8
	step(&g, lateFailure, true)
	require.Len(t, g.samples, 3)
	g = restartGrowth{deadline: t0.Add(30 * time.Second)}
	step(&g, sample(1, false), false)
	flat = sample(2, false)
	flat.stats.counts["e2eStats"][1] = 1
	step(&g, flat, false)
	_, err := g.add(sample(31, false))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	step(&g, sample(3, false), true)
}

func testRestartCleanup(t *testing.T) {
	t.Run("absent log still waits for broker and controller", func(t *testing.T) {
		r, s := restartScript(t)
		r.topic.owned = true
		r.restore = true
		s.named, s.listed = kadm.TopicDetail{}, kadm.TopicDetail{}
		s.deleteErr = kerr.UnknownTopicOrPartition
		brokers := s.md.Brokers
		s.md.Brokers = brokers[:2]
		s.onHealth = func() {
			switch s.polls {
			case 4:
				s.md.Brokers = brokers
				s.md.Controller = -1
			case 5:
				s.md.Controller = 2
			}
		}
		s.onDelete = func(context.Context, string) {
			require.Equal(t, 8, s.polls, "wait for three healthy seconds after controller recovery")
		}
		err := r.cleanup(time.Second, time.Second, time.Second)
		require.ErrorContains(t, err, "layout changed")
		require.ErrorContains(t, err, "absent")
		require.NotErrorIs(t, err, context.DeadlineExceeded)
		require.NotContains(t, err.Error(), "unexpected response")
		require.Contains(t, s.events, "delete test")
	})

	t.Run("listing alone cannot establish absence", func(t *testing.T) {
		r, s := restartScript(t)
		r.topic.owned = true
		r.signalRestore()
		s.listed = kadm.TopicDetail{}
		s.onHealth = func() {
			if s.polls == 2 {
				s.listed = fixtureLayout()
			}
		}
		s.onDelete = func(context.Context, string) {
			require.Equal(t, 5, s.polls)
			s.named, s.listed = kadm.TopicDetail{}, kadm.TopicDetail{}
		}
		err := r.cleanup(time.Second, time.Second, time.Second)
		require.ErrorContains(t, err, "absent from full listing")
		require.NotErrorIs(t, err, context.DeadlineExceeded)
		require.Contains(t, s.events, "delete test")
	})

	t.Run("stale first healthy view before peer stops", func(t *testing.T) {
		r, s := restartScript(t)
		r.topic.owned = true
		r.restore = true
		s.onHealth = func() {
			switch s.polls {
			case 2:
				peer := s.listed.Partitions[2]
				peer.Leader = -1
				s.listed.Partitions[2] = peer
			case 3:
				s.listed = fixtureLayout()
			case 5:
				s.healthErr = &kgo.ErrFirstReadEOF{}
			case 6:
				s.healthErr = nil
			}
		}
		s.onDelete = func(context.Context, string) {
			require.Equal(t, 9, s.polls, "both leader loss and read failure reset the healthy interval")
			s.named, s.listed = kadm.TopicDetail{}, kadm.TopicDetail{}
		}
		require.NoError(t, r.cleanup(time.Second, time.Second, time.Second))
		require.Contains(t, s.events, "delete test")
	})

	t.Run("unexpected peer recovers on original log", func(t *testing.T) {
		r, s := restartScript(t)
		r.topic.owned = true
		peer := s.named.Partitions[2]
		peer.Leader, peer.Err = -1, kerr.LeaderNotAvailable
		s.named.Partitions[2], s.listed.Partitions[2] = peer, peer
		s.onHealth = func() {
			switch s.polls {
			case 1:
				s.healthErr = fmt.Errorf("broker stopping: %w", &kgo.ErrFirstReadEOF{})
			case 2:
				s.healthErr = nil
			case 3:
				s.named = fixtureLayout()
			case 4:
				s.listed = fixtureLayout()
				s.md.Brokers[1].Host = "wrong"
			case 5:
				s.md.Brokers[1].Host = "c"
			}
		}
		s.onDelete = func(context.Context, string) {
			require.Equal(t, 5, s.polls)
			s.named, s.listed = kadm.TopicDetail{}, kadm.TopicDetail{}
		}
		require.NoError(t, r.cleanup(time.Second, time.Second, time.Second))
		require.Contains(t, s.events, "delete test")
	})

	t.Run("wait for unexpected peer and current leaders", func(t *testing.T) {
		r, s := restartScript(t)
		r.topic.owned = true
		r.restore = true
		// The replacement has a different assignment. Its third partition
		// remains unavailable even after all brokers have returned.
		replacement := namedLayout("test", kadm.TopicID{99})
		peer := replacement.Partitions[2]
		peer.Replicas = []int32{1}
		peer.Leader = -1
		replacement.Partitions[2] = peer
		s.named, s.listed = replacement, replacement
		brokers := s.md.Brokers
		s.onHealth = func() {
			switch s.polls {
			case 1:
				s.md.Brokers = brokers[:2]
			case 2:
				s.md.Brokers = brokers
			case 3:
				peer.Leader = 1
				replacement.Partitions[2] = peer
				s.md.Controller = 9
			case 4:
				s.md.Controller = 1
			}
		}
		s.onDelete = func(context.Context, string) {
			require.Equal(t, 7, s.polls, "delete must wait for a live controller and all current leaders")
			s.named, s.listed = kadm.TopicDetail{}, kadm.TopicDetail{}
		}
		err := r.cleanup(time.Second, time.Second, time.Second)
		require.ErrorContains(t, err, "layout changed")
		require.ErrorContains(t, err, replacement.ID.String())
		require.NotErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, "close", s.events[len(s.events)-1])
	})

	t.Run("layout mismatch and missing broker both reported", func(t *testing.T) {
		r, s := restartScript(t)
		r.topic.owned = true
		s.md.Brokers = s.md.Brokers[:2]
		s.named.ID = kadm.TopicID{99}
		s.onDelete = func(context.Context, string) {
			s.named, s.listed = kadm.TopicDetail{}, kadm.TopicDetail{}
		}
		err := r.cleanup(time.Second, 100*time.Millisecond, time.Second)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "restored cluster")
		require.ErrorContains(t, err, "layout changed")
		require.Contains(t, s.events, "health")
		require.Contains(t, s.events, "delete test")
		require.Equal(t, "close", s.events[len(s.events)-1])
	})

	r, s := restartScript(t)
	r.topic.owned = true
	r.restore = true
	f, _ := stubFixture(t)
	r.current = &restartLaunch{integrationFixture: f}
	signaled := false
	r.topic.f.logf = func(format string, args ...any) {
		if strings.HasPrefix(format, "RESTORE BROKER") {
			signaled = true
		}
	}
	joined := make(chan struct{})
	f.start("outage", func() { <-f.work.Done() }, func() { close(joined) })
	s.onDelete = func(ctx context.Context, name string) {
		require.NoError(t, ctx.Err())
		require.True(t, signaled)
		require.Equal(t, "test", name)
		select {
		case <-joined:
		default:
			require.FailNow(t, "delete before join")
		}
		s.named, s.listed = kadm.TopicDetail{}, kadm.TopicDetail{}
	}
	s.deleteErr = errors.New("delete failed")
	r.topic.f.cancel()
	require.ErrorContains(t, r.cleanup(time.Second, time.Second, time.Second), "delete failed")
	var expected []string
	for range 4 {
		expected = append(expected, "health", "named", "listing")
	}
	require.Equal(t, append(expected, "delete test", "listing", "close"), s.events)

	r, s = restartScript(t)
	r.topic.owned = true
	f, _ = stubFixture(t)
	r.current = &restartLaunch{integrationFixture: f}
	done := make(chan struct{})
	f.workers = []*fixtureWorker{{name: "live owner", done: done}}
	err := r.cleanup(0, time.Second, time.Second)
	close(done)
	require.ErrorContains(t, err, "live owner")
	require.ErrorContains(t, err, "skipping delete of test")
	require.Equal(t, []string{"health", "named", "listing", "close"}, s.events)
}
