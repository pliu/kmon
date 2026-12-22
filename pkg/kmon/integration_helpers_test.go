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

type fixtureTopic struct {
	f     *integrationFixture
	name  string
	owned bool
	last  kadm.TopicDetail
}

type integrationFixture struct {
	test   string
	work   context.Context
	cancel context.CancelFunc
	seeds  []string
	topics []*fixtureTopic
	admin  fixtureAdmin
	events serviceEvents
	logf   func(string, ...any)

	owner    string
	returned chan struct{}
	stage    string
	workers  []*fixtureWorker
	closes   []fixtureClose
}

func (f *integrationFixture) addTopic(name string) {
	f.topics = append(f.topics, &fixtureTopic{f: f, name: name})
}

func newIntegrationFixture(t *testing.T, tokens ...string) *integrationFixture {
	t.Helper()
	seeds, err := integrationBrokers(os.LookupEnv("KMON_TEST_BROKERS"))
	require.NoError(t, err)
	f := &integrationFixture{test: t.Name(), seeds: seeds, logf: t.Logf}
	f.work, f.cancel = context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(func() {
		if err := f.shutdown(10*time.Second, 10*time.Second); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	for _, token := range tokens {
		name := integrationTopic(token)
		f.addTopic(name)
		t.Logf("topic=%s", name)
	}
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

func (topic *fixtureTopic) config() *config.KMonConfig {
	return &config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: topic.f.seeds},
		ProducerMonitoringTopic: topic.name,
	}
}

type fixtureWorker struct {
	name string
	done chan struct{}
	err  error // read only after done closes
}

type fixtureClose struct {
	name  string
	close func() error
}

// Register workers and client closes on the test goroutine as resources
// are acquired. Workers use the case work context and return errors here.
func (f *integrationFixture) run(name string, work func() error) *fixtureWorker {
	w := &fixtureWorker{name: name, done: make(chan struct{})}
	f.workers = append(f.workers, w)
	go func() {
		w.err = work()
		close(w.done)
	}()
	return w
}

func (f *integrationFixture) onClose(name string, closeClient func() error) {
	f.closes = append(f.closes, fixtureClose{name, closeClient})
}

func (f *integrationFixture) start(owner string, start func(), join func()) {
	f.owner = owner
	f.returned = make(chan struct{})
	f.run(owner, func() error {
		start()
		close(f.returned)
		if join != nil {
			join()
		}
		return nil
	})
}

func (f *integrationFixture) stopAndJoin(budget time.Duration) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	var errs []error
	select {
	case <-f.returned:
		errs = append(errs, fmt.Errorf("%s returned before shutdown after %s (work=%v)", f.owner, f.stage, f.work.Err()))
	default:
	}
	f.cancel()
	// Start every close before waiting. A blocked reader may need its
	// client closed, and a blocked close must not prevent other closes.
	for _, c := range f.closes {
		f.run(c.name, c.close)
	}
	var pending []string
	for _, w := range f.workers {
		select {
		case <-w.done:
		case <-ctx.Done():
			// Still collect errors from other workers that already finished.
			select {
			case <-w.done:
			default:
				pending = append(pending, w.name)
				continue
			}
		}
		if w.err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", w.name, w.err))
		}
	}
	return pending, errors.Join(errs...)
}

func (f *integrationFixture) shutdown(joinBudget, cleanupBudget time.Duration) error {
	if f.admin != nil {
		defer f.admin.Close()
	}
	pending, err := f.stopAndJoin(joinBudget)
	var owned []*fixtureTopic
	for _, topic := range f.topics {
		if topic.owned {
			owned = append(owned, topic)
		}
	}
	if len(pending) != 0 {
		var names []string
		for _, topic := range owned {
			names = append(names, topic.name)
		}
		return errors.Join(err, fmt.Errorf("%v may still be running after %s, skipping delete of %v: %w", pending, f.stage, names, context.DeadlineExceeded))
	}
	f.returned = nil
	// SetTimeoutMillis is shared. Finish each name's requests before
	// changing it, dividing the remaining time among the remaining names.
	ctx, cancel := context.WithTimeout(context.Background(), cleanupBudget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	for i, topic := range owned {
		share := time.Until(deadline) / time.Duration(len(owned)-i)
		if cleanupErr := topic.cleanup(ctx, share); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		} else {
			f.logf("cleanup confirmed absence of %s", topic.name)
		}
	}
	return err
}

func (topic *fixtureTopic) cleanup(parent context.Context, budget time.Duration) error {
	p := topic.phaseWithParent(parent, "cleanup", budget)
	defer p.cancel()
	if err := p.delete(true); err != nil {
		return err
	}
	return p.waitTopic("confirmed absence", func(td kadm.TopicDetail) (bool, error) {
		return errors.Is(td.Err, kerr.UnknownTopicOrPartition), nil
	})
}

// One deadline covers all operations in a phase, including Kafka request time.
type integrationPhase struct {
	topic     *fixtureTopic
	deletedID kadm.TopicID
	createdID kadm.TopicID
	ctx       context.Context
	cancel    context.CancelFunc
	name      string
	started   time.Time
	observed  string
	lastErr   error
	handoff   string
	fault     *serviceFault
	recovery  string
	growth    sampleGrowth
	worker    *fixtureWorker
}

func (topic *fixtureTopic) phase(name string, budget time.Duration) *integrationPhase {
	return topic.phaseWithParent(topic.f.work, name, budget)
}

func (topic *fixtureTopic) phaseWithParent(parent context.Context, name string, budget time.Duration) *integrationPhase {
	start := time.Now()
	return topic.phaseAt(parent, name, start, start.Add(budget))
}

func (topic *fixtureTopic) phaseAt(parent context.Context, name string, start, deadline time.Time) *integrationPhase {
	ctx, cancel := context.WithDeadline(parent, deadline)
	p := &integrationPhase{
		topic: topic, ctx: ctx, cancel: cancel, name: name, started: start,
		observed: "no completed observation",
	}
	if topic.last.Topic != "" {
		p.observed = describeTopic(topic.last)
	}
	return p
}

func (p *integrationPhase) failure(want string, cause error) error {
	deadline, _ := p.ctx.Deadline()
	details := p.observed
	if p.handoff != "" {
		details += " " + p.handoff
	}
	if p.recovery != "" {
		details += " " + p.recovery
	}
	if p.growth.first.monitor != nil {
		details += " " + p.growth.String()
	}
	return fmt.Errorf("%s phase=%s topic=%s elapsed=%s deadline=%s expected=%s observed=%s %s context=%v last Kafka error=%v: %w",
		p.topic.f.test, p.name, p.topic.name, time.Since(p.started), deadline, want, details,
		p.topic.f.events.snapshot(), p.ctx.Err(), p.lastErr, cause)
}

func (p *integrationPhase) active() error {
	if p.worker != nil {
		select {
		case <-p.worker.done:
			if p.worker.err != nil {
				return fmt.Errorf("%s: %w", p.worker.name, p.worker.err)
			}
			return fmt.Errorf("%s returned unexpectedly", p.worker.name)
		default:
		}
	}
	select {
	case <-p.topic.f.returned:
		return fmt.Errorf("%s returned unexpectedly", p.topic.f.owner)
	default:
		if err := p.ctx.Err(); err != nil {
			return err
		}
		if deadline, ok := p.ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		return nil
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
			p.topic.f.stage = p.name + " " + want
			return nil
		}
		select {
		case <-p.ctx.Done():
		case <-p.topic.f.returned:
		case <-ticker.C:
		}
	}
}

func retryRead(err error) bool {
	return retryableMetadataError(err) && !errors.Is(err, context.Canceled)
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
	if len(f.topics) == 0 {
		return errors.New("no topics to reserve")
	}
	p := f.topics[0].phase("setup", 5*time.Second)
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
	for _, topic := range f.topics {
		// All names share the original setup deadline.
		check := topic.phaseWithParent(p.ctx, "setup", 5*time.Second)
		err := check.waitTopic("initial absence", func(td kadm.TopicDetail) (bool, error) {
			if !errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
				return false, errors.New("topic collision")
			}
			return true, nil
		})
		check.cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

func describeTopic(td kadm.TopicDetail) string {
	if errors.Is(td.Err, kerr.UnknownTopicOrPartition) && td.ID == (kadm.TopicID{}) && len(td.Partitions) == 0 {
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
	if errors.Is(td.Err, kerr.UnknownTopicOrPartition) && td.ID != (kadm.TopicID{}) && len(td.Partitions) == 0 {
		// During propagation Kafka can know the ID before it has the
		// layout. Retry the read without accepting it as absence.
		return fmt.Errorf("topic ID %s without layout: %w", td.ID, td.Err)
	}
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
	td, err := p.topic.readTopic(ctx)
	if err == nil {
		p.observed = describeTopic(td)
	}
	return td, err
}

func (topic *fixtureTopic) readTopic(ctx context.Context) (kadm.TopicDetail, error) {
	topics, err := topic.f.admin.ListTopics(ctx, topic.name)
	if err != nil {
		return kadm.TopicDetail{}, err
	}
	td, ok := topics[topic.name]
	if !ok || td.Topic != topic.name || len(topics) != 1 {
		return kadm.TopicDetail{}, fmt.Errorf("malformed topic response: %+v", topics)
	}
	if err := topicError(td); err != nil {
		return td, fmt.Errorf("%s: %w", describeTopic(td), err)
	}
	topic.last = td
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
	p.topic.f.admin.SetTimeoutMillis(max(1, int32(time.Until(deadline).Milliseconds())))
}

// kadm returns the named per-topic error as the call error too. Only a
// matching response can establish a definite collision or absence.
func mutationResult(name, received string, result, request error) error {
	if request != nil && !errors.Is(result, request) {
		return fmt.Errorf("request failed: %w", request)
	}
	if received != name {
		return fmt.Errorf("malformed mutation response for %q, got %q", name, received)
	}
	return result
}

func (p *integrationPhase) delete(cleanup bool) error {
	return p.poll("successful delete", func() (bool, error) {
		topic := p.topic
		if !topic.owned {
			return false, errors.New("cannot delete unowned topic")
		}
		p.setWriteTimeout()
		resp, err := topic.f.admin.DeleteTopic(p.ctx, topic.name)
		err = mutationResult(topic.name, resp.Topic, resp.Err, err)
		if cleanup && err == kerr.UnknownTopicOrPartition {
			return true, nil
		}
		if err == nil && !cleanup {
			p.deletedID = topic.last.ID
		}
		p.lastErr = err
		return err == nil, err
	})
}

func (p *integrationPhase) create(partitions, replicas int, configs map[string]*string, initial bool) error {
	topic := p.topic
	want := fmt.Sprintf("create %d partitions with %d replicas", partitions, replicas)
	return p.poll(want, func() (bool, error) {
		if initial && topic.owned {
			return false, errors.New("initial create on owned topic")
		}
		if !initial && !topic.owned {
			return false, errors.New("recreation on unowned topic")
		}
		p.setWriteTimeout()
		topic.owned = true
		resp, err := topic.f.admin.CreateTopic(p.ctx, int32(partitions), int16(replicas), configs, topic.name)
		err = mutationResult(topic.name, resp.Topic, resp.Err, err)
		p.lastErr = err
		if err == kerr.TopicAlreadyExists {
			if initial {
				topic.owned = false
			} else if p.deletedID != (kadm.TopicID{}) {
				// Only retry while the old topic is disappearing. A different
				// visible ID is a competing creation, even for an owned name.
				err := p.waitTopic("deletion propagation", func(td kadm.TopicDetail) (bool, error) {
					if td.ID == p.deletedID || errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
						return true, nil
					}
					return false, kerr.TopicAlreadyExists
				})
				return false, err
			}
		}
		if err == nil {
			p.deletedID = kadm.TopicID{}
			p.createdID = resp.ID
		}
		return err == nil, err
	})
}

func (topic *fixtureTopic) createInitial(partitions, replicas int) error {
	p := topic.phase("initial create", 8*time.Second)
	defer p.cancel()
	if err := p.create(partitions, replicas, nil, true); err != nil {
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
	id            kadm.TopicID
	destination   *fixtureTopic
	destinationID kadm.TopicID
	monitor       *Monitor
	stats         monitorObservation
	installations int
	at            time.Time
}

func (o serviceObservation) String() string {
	return fmt.Sprintf("id=%s destinationID=%s monitor=%p UUID=%q installations=%d", o.id, o.destinationID, o.monitor, o.stats.uuid, o.installations)
}

type serviceTarget struct {
	samples       bool
	previous      []serviceObservation
	id            kadm.TopicID // Zero allows any non-excluded, nonzero ID.
	unchanged     *serviceObservation
	installations int // Zero leaves ordinary readiness unconstrained.

	// A separate destination selects mirror mode.
	destination        *fixtureTopic
	destinationAbsent  bool
	destinationID      kadm.TopicID
	excludeDestination kadm.TopicID
	minConsume         int
}

func (target serviceTarget) String() string {
	want := fmt.Sprintf("3 ready partitions with one replica, ID=%s previous=%v unchanged=%v installations=%d require all samples=%t",
		target.id, target.previous, target.unchanged, target.installations, target.samples)
	if target.destinationAbsent {
		want += " absent mirror destination=" + target.destination.name
	} else if target.destination != nil {
		want += fmt.Sprintf(" mirror destination=%s 3 partitions with three replicas ID=%s excluded=%s minimum consume=%d",
			target.destination.name, target.destinationID, target.excludeDestination, target.minConsume)
	}
	return want
}

func (p *integrationPhase) observeService(ctx context.Context, current func() *Monitor, target serviceTarget) (serviceObservation, bool, error) {
	m := current()
	td, readErr := p.topic.readTopic(ctx)
	mirror := target.destination != nil
	var dest kadm.TopicDetail
	if mirror && readErr == nil {
		dest, readErr = target.destination.readTopic(ctx)
	}
	stats, structureErr := observeMonitor(m, 3, mirror)
	after := current()
	installs := p.topic.f.events.snapshot().installations
	obs := serviceObservation{id: td.ID, destination: target.destination, destinationID: dest.ID,
		monitor: m, stats: stats, installations: len(installs), at: time.Now()}

	detail := fmt.Sprintf("monitor=%p %s", m, stats)
	if m != after {
		p.handoff = fmt.Sprintf("%s changed during read to %p", detail, after)
		if after != nil {
			p.handoff += fmt.Sprintf(" UUID=%q", after.instanceUUID)
		}
		detail = p.handoff
	} else if m == nil && p.handoff == "" {
		p.handoff = "monitor=nil"
	}
	if structureErr != nil {
		return obs, false, fmt.Errorf("%w (%s), metadata error: %v", structureErr, detail, readErr)
	}
	if target.installations > 0 && len(installs) > target.installations {
		return obs, false, fmt.Errorf("extra monitor installation: %v (metadata error: %v)", installs, readErr)
	}
	if readErr == nil {
		readErr = ctx.Err()
	}
	if readErr != nil {
		return obs, false, fmt.Errorf("%w (%s)", readErr, detail)
	}
	// Keep the last complete snapshot even if the final request times out.
	p.observed = describeTopic(td)
	if mirror {
		p.observed += " destination=" + target.destination.name + " " + describeTopic(dest)
	}
	p.observed += " " + detail
	if m == nil || m != after || !topicReady(td, 3, 1) {
		return obs, false, nil
	}
	if target.installations > 0 && (len(installs) != target.installations ||
		installs[len(installs)-1] != (installation{m, stats.uuid})) {
		return obs, false, nil
	}
	if m.producerTopic != p.topic.name || (mirror && m.consumerTopic != target.destination.name) {
		return obs, false, nil
	}
	if target.destinationAbsent {
		if !errors.Is(dest.Err, kerr.UnknownTopicOrPartition) {
			if dest.ID == target.destinationID {
				return obs, false, nil // D1 may still be visible during deletion.
			}
			return obs, false, fmt.Errorf("competing destination: %s", describeTopic(dest))
		}
	} else if mirror && !topicReady(dest, 3, 3) {
		return obs, false, nil
	}
	return obs, target.matches(obs), nil
}

func (target serviceTarget) matches(obs serviceObservation) bool {
	if target.id != (kadm.TopicID{}) && obs.id != target.id {
		return false
	}
	if old := target.unchanged; old != nil && (obs.monitor != old.monitor || obs.stats.uuid != old.stats.uuid) {
		return false
	}
	for _, old := range target.previous {
		if obs.id == old.id || obs.monitor == old.monitor || obs.stats.uuid == old.stats.uuid {
			return false
		}
	}
	if target.destination != nil && !target.destinationAbsent {
		if obs.destinationID == target.excludeDestination ||
			(target.destinationID != (kadm.TopicID{}) && obs.destinationID != target.destinationID) {
			return false
		}
		for _, family := range []string{"p2bStats", "b2cStats", "e2eStats"} {
			if obs.stats.counts[family][0] < target.minConsume {
				return false
			}
		}
	}
	return !target.samples || obs.stats.samplesReady
}

func (p *integrationPhase) waitService(current func() *Monitor, target serviceTarget) (serviceObservation, error) {
	var result serviceObservation
	err := p.read(target.String(), func(ctx context.Context) (bool, error) {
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
	return p.create(4, 1, configs, false)
}
