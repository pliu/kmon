//go:build integration

package kmon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/pliu/kmon/internal/stats"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func integrationBrokers(value string, set bool) ([]string, error) {
	if !set {
		value = "localhost:10000"
	}
	seeds := strings.Split(value, ",")
	for i, entry := range seeds {
		seed := strings.TrimSpace(entry)
		host, port, err := net.SplitHostPort(seed)
		if err != nil || host == "" || strings.IndexFunc(host, unicode.IsSpace) >= 0 || strings.ContainsAny(host, "/?#@") {
			return nil, fmt.Errorf("invalid KMON_TEST_BROKERS address %q", entry)
		}
		if strings.HasPrefix(seed, "[") {
			if ip, err := netip.ParseAddr(host); err != nil || !ip.Is6() {
				return nil, fmt.Errorf("invalid IPv6 seed %q", entry)
			}
		}
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return nil, fmt.Errorf("invalid KMON_TEST_BROKERS port in %q", entry)
		}
		seeds[i] = seed
	}
	return seeds, nil
}

func integrationTopic(name string) string {
	return "kmon-it-" + name + "-" + uuid.NewString()
}

type fixtureAdmin interface {
	BrokerMetadata(context.Context) (kadm.Metadata, error)
	ListTopics(context.Context, ...string) (kadm.TopicDetails, error)
	CreateTopic(context.Context, int32, int16, map[string]*string, string) (kadm.CreateTopicResponse, error)
	DeleteTopic(context.Context, string) (kadm.DeleteTopicResponse, error)
	SetTimeoutMillis(int32)
	Close()
}

type integrationFixture struct {
	test   string
	work   context.Context
	cancel context.CancelFunc
	seeds  []string
	topic  string
	admin  fixtureAdmin
	owned  bool
	last   kadm.TopicDetail

	owner    string
	returned chan struct{}
	done     chan struct{}
	stage    string
}

func newIntegrationFixture(t *testing.T, name string) *integrationFixture {
	t.Helper()
	seeds, err := integrationBrokers(os.LookupEnv("KMON_TEST_BROKERS"))
	require.NoError(t, err)
	f := &integrationFixture{test: t.Name(), seeds: seeds, topic: integrationTopic(name)}
	t.Logf("topic=%s", f.topic)
	f.work, f.cancel = context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(func() {
		if err := f.shutdown(10 * time.Second); err != nil {
			t.Errorf("cleanup %s: %v", f.topic, err)
		} else if f.owned {
			t.Logf("cleanup confirmed absence of %s", f.topic)
		}
	})
	client, err := newFixtureClient(f.seeds)
	require.NoError(t, err)
	f.admin = kadm.NewClient(client)
	require.NoError(t, f.reserve())
	return f
}

func newFixtureClient(seeds []string) (*kgo.Client, error) {
	// A lost create response followed by an automatic resend can masquerade
	// as an initial collision. Only the fixture may decide to repeat a request.
	return kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.RequestRetries(0))
}

func (f *integrationFixture) config() *config.KMonConfig {
	return &config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: f.seeds},
		ProducerMonitoringTopic: f.topic,
	}
}

func (f *integrationFixture) start(owner string, start func(), join func()) {
	f.owner = owner
	f.returned = make(chan struct{})
	f.done = make(chan struct{})
	go func() {
		start()
		close(f.returned)
		if join != nil {
			join()
		}
		close(f.done)
	}()
}

func (f *integrationFixture) shutdown(joinBudget time.Duration) error {
	if f.admin != nil {
		defer f.admin.Close()
	}
	var early error
	select {
	case <-f.returned:
		early = fmt.Errorf("%s returned before shutdown after %s (work=%v)", f.owner, f.stage, f.work.Err())
	default:
	}
	f.cancel()
	if f.done != nil {
		timer := time.NewTimer(joinBudget)
		defer timer.Stop()
		select {
		case <-f.done:
			f.returned = nil
		case <-timer.C:
			return fmt.Errorf("%s may still be running after %s, skipping delete of %s", f.owner, f.stage, f.topic)
		}
	}
	if !f.owned {
		return early
	}
	p := f.phase(context.Background(), "cleanup", 10*time.Second)
	defer p.cancel()
	if err := p.delete(true); err != nil {
		return errors.Join(early, err)
	}
	err := p.waitTopic("confirmed absence", func(td kadm.TopicDetail) (bool, error) {
		return errors.Is(td.Err, kerr.UnknownTopicOrPartition), nil
	})
	return errors.Join(early, err)
}

// One deadline covers all operations in a phase, including Kafka request time.
type integrationPhase struct {
	f        *integrationFixture
	ctx      context.Context
	cancel   context.CancelFunc
	name     string
	started  time.Time
	observed string
	lastErr  error
}

func (f *integrationFixture) phase(parent context.Context, name string, budget time.Duration) *integrationPhase {
	ctx, cancel := context.WithTimeout(parent, budget)
	p := &integrationPhase{
		f: f, ctx: ctx, cancel: cancel, name: name, started: time.Now(),
		observed: "no completed observation",
	}
	if f.last.Topic != "" {
		p.observed = describeTopic(f.last)
	}
	return p
}

func (p *integrationPhase) failure(want string, cause error) error {
	return fmt.Errorf("%s phase=%s topic=%s elapsed=%s expected=%s observed=%s context=%v last Kafka error=%v: %w",
		p.f.test, p.name, p.f.topic, time.Since(p.started), want, p.observed, p.ctx.Err(), p.lastErr, cause)
}

func (p *integrationPhase) active() error {
	select {
	case <-p.f.returned:
		return fmt.Errorf("%s returned unexpectedly", p.f.owner)
	default:
		return p.ctx.Err()
	}
}

// Only an unmet condition is polled again. In particular, a write error
// is terminal even if Kafka may have committed the request.
func (p *integrationPhase) poll(want string, check func() (bool, error)) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := p.active(); err != nil {
			return p.failure(want, err)
		}
		ok, err := check()
		if err != nil {
			return p.failure(want, err)
		}
		if err := p.active(); err != nil {
			return p.failure(want, err)
		}
		if ok {
			p.f.stage = p.name + " " + want
			return nil
		}
		select {
		case <-p.ctx.Done():
		case <-p.f.returned:
		case <-ticker.C:
		}
	}
}

func retryRead(err error) bool {
	var op *net.OpError
	return errors.Is(err, context.DeadlineExceeded) || kerr.IsRetriable(err) ||
		kgo.IsRetryableBrokerErr(err) ||
		(errors.As(err, &op) && op.Op == "dial" && !errors.Is(err, context.Canceled))
}

func (p *integrationPhase) read(want string, check func(context.Context) (bool, error)) error {
	return p.poll(want, func() (bool, error) {
		ctx, cancel := context.WithTimeout(p.ctx, 2*time.Second)
		defer cancel()
		ok, err := check(ctx)
		if err != nil {
			p.lastErr = err
			if retryRead(err) {
				return false, nil
			}
		}
		return ok, err
	})
}

func (f *integrationFixture) reserve() error {
	p := f.phase(f.work, "setup", 5*time.Second)
	defer p.cancel()
	err := p.read("three distinct brokers and a controller", func(ctx context.Context) (bool, error) {
		md, err := f.admin.BrokerMetadata(ctx)
		if err != nil {
			return false, err
		}
		ids := make(map[int32]bool)
		for _, broker := range md.Brokers {
			if broker.NodeID < 0 || ids[broker.NodeID] {
				return false, fmt.Errorf("invalid or duplicate broker ID %d in %v", broker.NodeID, md.Brokers)
			}
			ids[broker.NodeID] = true
		}
		p.observed = fmt.Sprintf("brokers=%v controller=%d", ids, md.Controller)
		return len(md.Brokers) == 3 && len(ids) == 3 && md.Controller >= 0, nil
	})
	if err != nil {
		return err
	}
	return p.waitTopic("initial absence", func(td kadm.TopicDetail) (bool, error) {
		if !errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
			return false, errors.New("topic collision")
		}
		return true, nil
	})
}

func describeTopic(td kadm.TopicDetail) string {
	if errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
		return "absent"
	}
	var layout strings.Builder
	fmt.Fprintf(&layout, "id=%s topic error=%v", td.ID, td.Err)
	for _, part := range td.Partitions.Sorted() {
		fmt.Fprintf(&layout, " [partition=%d leader=%d replicas=%v error=%v]", part.Partition, part.Leader, part.Replicas, part.Err)
	}
	return layout.String()
}

func topicError(td kadm.TopicDetail) error {
	if td.Err != nil && !errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
		return td.Err
	}
	var pending error
	for n, part := range td.Partitions {
		if part.Partition != n || n < 0 || part.Topic != td.Topic || td.Err != nil {
			return fmt.Errorf("malformed partition %d for %s", n, td.Topic)
		}
		if part.Err != nil {
			if !retryRead(part.Err) {
				return part.Err
			}
			pending = part.Err
		}
	}
	return pending
}

func (p *integrationPhase) observeTopic(ctx context.Context) (kadm.TopicDetail, error) {
	f := p.f
	topics, err := f.admin.ListTopics(ctx, f.topic)
	if err != nil {
		return kadm.TopicDetail{}, err
	}
	td, ok := topics[f.topic]
	if !ok || td.Topic != f.topic || len(topics) != 1 {
		return kadm.TopicDetail{}, fmt.Errorf("malformed topic response: %+v", topics)
	}
	if err := topicError(td); err != nil {
		return td, fmt.Errorf("%s: %w", describeTopic(td), err)
	}
	f.last = td
	p.observed = describeTopic(td)
	return td, nil
}

func (p *integrationPhase) waitTopic(want string, match func(kadm.TopicDetail) (bool, error)) error {
	return p.read(want, func(ctx context.Context) (bool, error) {
		td, err := p.observeTopic(ctx)
		if err != nil {
			return false, err
		}
		return match(td)
	})
}

func topicReady(td kadm.TopicDetail, partitions, replicas int) bool {
	if td.ID == (kadm.TopicID{}) || len(td.Partitions) != partitions {
		return false
	}
	for i := range partitions {
		part, ok := td.Partitions[int32(i)]
		if !ok || part.Leader < 0 || len(part.Replicas) != replicas {
			return false
		}
	}
	return true
}

func (p *integrationPhase) ready(partitions, replicas int, previous kadm.TopicID) error {
	want := fmt.Sprintf("%d ready partitions with %d replicas each, ID other than %s", partitions, replicas, previous)
	return p.waitTopic(want, func(td kadm.TopicDetail) (bool, error) {
		return td.ID != previous && topicReady(td, partitions, replicas), nil
	})
}

func (p *integrationPhase) setWriteTimeout() {
	deadline, _ := p.ctx.Deadline()
	p.f.admin.SetTimeoutMillis(max(1, int32(time.Until(deadline).Milliseconds())))
}

func (p *integrationPhase) delete(cleanup bool) error {
	return p.poll("successful delete", func() (bool, error) {
		p.setWriteTimeout()
		_, err := p.f.admin.DeleteTopic(p.ctx, p.f.topic)
		if cleanup && errors.Is(err, kerr.UnknownTopicOrPartition) {
			return true, nil
		}
		p.lastErr = err
		return err == nil, err
	})
}

func (f *integrationFixture) createInitial(partitions, replicas int) error {
	p := f.phase(f.work, "initial create", 8*time.Second)
	defer p.cancel()
	err := p.poll("successful create", func() (bool, error) {
		p.setWriteTimeout()
		f.owned = true
		_, err := f.admin.CreateTopic(p.ctx, int32(partitions), int16(replicas), nil, f.topic)
		if errors.Is(err, kerr.TopicAlreadyExists) {
			f.owned = false
		}
		p.lastErr = err
		return err == nil, err
	})
	if err != nil {
		return err
	}
	return p.ready(partitions, replicas, kadm.TopicID{})
}

type monitorObservation struct {
	uuid         string
	mirror       bool
	partitions   int
	keys         map[string][]int
	counts       map[string]map[int]int
	samplesReady bool
}

func (o monitorObservation) String() string {
	if o.keys == nil {
		return "monitor=nil"
	}
	return fmt.Sprintf("UUID=%q mirror=%t partitions=%d keys=%v counts=%v",
		o.uuid, o.mirror, o.partitions, o.keys, o.counts)
}

func observeMonitor(m *Monitor, partitions int, mirror bool) (monitorObservation, error) {
	if m == nil {
		return monitorObservation{}, nil
	}
	o := monitorObservation{
		uuid: m.instanceUUID, mirror: m.isMirror, partitions: m.partitions,
		keys: make(map[string][]int), counts: make(map[string]map[int]int),
	}
	families := map[string]map[int]*stats.Stats{
		"producerAckStats": m.producerAckStats, "p2bStats": m.p2bStats,
		"b2cStats": m.b2cStats, "e2eStats": m.e2eStats,
	}
	for name, family := range families {
		o.keys[name] = slices.Sorted(maps.Keys(family))
	}
	if o.uuid == "" || o.mirror != mirror || o.partitions != partitions {
		return o, fmt.Errorf("expected nonempty UUID, mirror=%t and %d physical partitions", mirror, partitions)
	}
	indices := partitions
	if mirror {
		indices = 1
	}
	for name, family := range families {
		for i := range indices {
			s, ok := family[i]
			if !ok {
				return o, fmt.Errorf("missing %s[%d]", name, i)
			}
			if s == nil {
				return o, fmt.Errorf("nil %s[%d]", name, i)
			}
		}
		if len(family) != indices {
			return o, fmt.Errorf("unexpected keys in %s: %v", name, o.keys[name])
		}
	}

	// Read every length even when one window is empty, so diagnostics
	// describe one complete pass over this instance.
	o.samplesReady = true
	for name, family := range families {
		o.counts[name] = make(map[int]int, indices)
		for i, s := range family {
			n := s.Len()
			o.counts[name][i] = n
			if n == 0 {
				o.samplesReady = false
			}
		}
	}
	return o, nil
}

type serviceObservation struct {
	id      kadm.TopicID
	monitor *Monitor
	stats   monitorObservation
}

func (o serviceObservation) String() string {
	return fmt.Sprintf("id=%s monitor=%p UUID=%q", o.id, o.monitor, o.stats.uuid)
}

type serviceTarget struct {
	samples  bool
	previous []serviceObservation
}

func (p *integrationPhase) observeService(ctx context.Context, current func() *Monitor, target serviceTarget) (serviceObservation, bool, error) {
	m := current()
	td, readErr := p.observeTopic(ctx)
	stats, structureErr := observeMonitor(m, 3, false)
	after := current()
	obs := serviceObservation{id: td.ID, monitor: m, stats: stats}

	detail := fmt.Sprintf("monitor=%p %s", m, stats)
	if m != after {
		detail += fmt.Sprintf(" changed during read to %p", after)
		if after != nil {
			detail += fmt.Sprintf(" UUID=%q", after.instanceUUID)
		}
	}
	if structureErr != nil {
		return obs, false, fmt.Errorf("%w (%s), metadata error: %v", structureErr, detail, readErr)
	}
	if readErr != nil {
		return obs, false, fmt.Errorf("%w (%s)", readErr, detail)
	}
	// Keep the last complete snapshot even if the final request times out.
	p.observed += " " + detail
	if m == nil || m != after || !topicReady(td, 3, 1) {
		return obs, false, nil
	}
	for _, old := range target.previous {
		if td.ID == old.id || m == old.monitor || stats.uuid == old.stats.uuid {
			return obs, false, nil
		}
	}
	return obs, !target.samples || stats.samplesReady, nil
}

func (p *integrationPhase) waitService(current func() *Monitor, target serviceTarget) (serviceObservation, error) {
	var result serviceObservation
	want := fmt.Sprintf("3 ready partitions with one replica, fresh topic ID, normal monitor with fresh pointer and UUID, previous=%v require all samples=%t", target.previous, target.samples)
	err := p.read(want, func(ctx context.Context) (bool, error) {
		obs, ready, err := p.observeService(ctx, current, target)
		if ready {
			result = obs
		}
		return ready, err
	})
	return result, err
}

func (p *integrationPhase) withFaultGuard(mu *sync.Mutex, fault func() error) error {
	// Arrange release before polling because poll can see cancellation
	// between a successful TryLock and its return.
	locked := false
	defer func() {
		if locked {
			mu.Unlock()
		}
	}()
	err := p.poll("reconciliation lock", func() (bool, error) {
		locked = mu.TryLock()
		return locked, nil
	})
	if err != nil {
		return fmt.Errorf("reconciliation busy=%t: %w", !locked, err)
	}
	if err := fault(); err != nil {
		return fmt.Errorf("reconciliation lock held: %w", err)
	}
	return nil
}

func (p *integrationPhase) createFourPartitions() error {
	configs := map[string]*string{"min.insync.replicas": kadm.StringPtr("1")}
	return p.poll("create four partitions", func() (bool, error) {
		p.setWriteTimeout()
		_, err := p.f.admin.CreateTopic(p.ctx, 4, 1, configs, p.f.topic)
		p.lastErr = err
		if errors.Is(err, kerr.TopicAlreadyExists) {
			return false, nil
		}
		return err == nil, err
	})
}
