package kmon

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/pliu/kmon/internal/set"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The zero value denotes absence. A visible topic can have a zero ID on older brokers.
type topicObservation struct {
	present    bool
	id         kadm.TopicID
	partitions int
}

// A snapshot owns its replica slices. Physical partition numbers index layout
// even when a partition cannot currently serve probes.
type topicSnapshot struct {
	topicObservation
	layout []partitionSnapshot
}

type partitionSnapshot struct {
	replicas  []int32 // sorted to compare membership independent of Kafka's order
	leader    int32
	available bool
}

func (s topicSnapshot) sameAssignment(other topicSnapshot) bool {
	if s.topicObservation != other.topicObservation {
		return false
	}
	for i, p := range s.layout {
		if !slices.Equal(p.replicas, other.layout[i].replicas) {
			return false
		}
	}
	return true
}

// Only the serialized reconciliation pass tracks candidates. Standalone
// partition counts can establish ID support but never touch candidate maps.
func (pass *topicPass) observeTopic(ctx context.Context) (topicSnapshot, error) {
	return pass.TopicManager.readTopic(ctx, pass)
}

func (tm *TopicManager) readTopic(ctx context.Context, pass *topicPass) (topicSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return topicSnapshot{}, err
	}
	topics, err := tm.admin.ListTopics(ctx, tm.topicName)
	td, ok := topics[tm.topicName]
	for _, detail := range topics {
		tm.ids.noteSupport(detail.ID)
	}
	if pass != nil {
		pass.recordManaged("named metadata", td, err)
	}
	if err := ctx.Err(); err != nil {
		return topicSnapshot{}, err
	}
	if err != nil {
		return topicSnapshot{}, fmt.Errorf("list topic %q: %w", tm.topicName, err)
	}
	if !ok || len(topics) != 1 || td.Topic == "" || td.Topic != tm.topicName {
		return topicSnapshot{}, fmt.Errorf("expected metadata for exactly topic %q, got %v (entry name %q)", tm.topicName, topics.Names(), td.Topic)
	}
	if errors.Is(td.Err, kerr.UnknownTopicOrPartition) && len(td.Partitions) == 0 && td.ID == (kadm.TopicID{}) {
		return topicSnapshot{}, nil
	}
	if pass != nil && td.Err == nil {
		tm.ids.rememberCandidate(td.ID)
	}
	return validateTopic(tm.topicName, td)
}

func (tm *TopicManager) getTopicNumPartitions(ctx context.Context) (int, error) {
	observed, err := tm.readTopic(ctx, nil)
	return observed.partitions, err
}

func validateTopic(name string, td kadm.TopicDetail) (topicSnapshot, error) {
	if td.Err != nil {
		return topicSnapshot{}, fmt.Errorf("metadata for topic %q: %w", name, td.Err)
	}
	if name == "" || td.Topic != name || len(td.Partitions) == 0 {
		return topicSnapshot{}, fmt.Errorf("invalid metadata for topic %q: name %q, %d partitions", name, td.Topic, len(td.Partitions))
	}
	snapshot := topicSnapshot{
		topicObservation: topicObservation{present: true, id: td.ID, partitions: len(td.Partitions)},
		layout:           make([]partitionSnapshot, len(td.Partitions)),
	}
	var loss error
	usable := false
	for i := range snapshot.layout {
		p, ok := td.Partitions[int32(i)]
		if !ok || p.Partition != int32(i) || p.Topic != name {
			return topicSnapshot{}, fmt.Errorf("missing or mismatched partition %q[%d]", name, i)
		}
		part, err := validatePartition(p)
		if err != nil {
			return topicSnapshot{}, fmt.Errorf("metadata for %q[%d]: %w", name, i, err)
		}
		snapshot.layout[i] = part
		usable = usable || part.available
		if !part.available && loss == nil {
			cause := p.Err
			if cause == nil {
				cause = kerr.LeaderNotAvailable
			}
			loss = fmt.Errorf("metadata for %q[%d]: %w", name, i, cause)
		}
	}
	if loss != nil && (!usable || td.ID == (kadm.TopicID{})) {
		return topicSnapshot{}, loss
	}
	return snapshot, nil
}

func validatePartition(p kadm.PartitionDetail) (partitionSnapshot, error) {
	if p.Err != nil && !errors.Is(p.Err, kerr.LeaderNotAvailable) {
		return partitionSnapshot{}, p.Err
	}
	if len(p.Replicas) == 0 {
		return partitionSnapshot{}, errors.New("missing replicas")
	}
	replicas := slices.Clone(p.Replicas)
	slices.Sort(replicas)
	for i, id := range replicas {
		if id < 0 || (i > 0 && replicas[i-1] == id) {
			return partitionSnapshot{}, fmt.Errorf("invalid replica ID %d", id)
		}
	}
	if p.Leader < -1 || (p.Leader >= 0 && !slices.Contains(replicas, p.Leader)) {
		return partitionSnapshot{}, fmt.Errorf("invalid leader %d for replicas %v", p.Leader, replicas)
	}
	available := p.Err == nil && p.Leader >= 0
	for i, id := range p.OfflineReplicas {
		if !slices.Contains(replicas, id) || slices.Contains(p.OfflineReplicas[:i], id) || (available && p.Leader == id) {
			return partitionSnapshot{}, fmt.Errorf("invalid offline replica %d", id)
		}
	}
	return partitionSnapshot{replicas: replicas, leader: p.Leader, available: available}, nil
}

type brokerDiscovery struct {
	live             *set.Set[int32]
	listed           topicSnapshot
	ids              *set.Set[int32]
	incomplete       bool
	presenceConflict bool
}

// A smaller live set cannot cover the target size. Identify a missing
// broker without treating an equal-size membership change as an outage.
func (d *brokerDiscovery) offline(targets *set.Set[int32]) error {
	if d.live.Len() >= targets.Len() {
		return nil
	}
	for _, id := range targets.Items() {
		if !d.live.Contains(id) {
			return fmt.Errorf("broker %d missing from live broker list", id)
		}
	}
	return nil
}

// Topic and partition errors need not hide replica assignments. Collect
// usable IDs even if some assignments are missing or malformed.
func (d *brokerDiscovery) addReplicas(name string, td kadm.TopicDetail) {
	if len(td.Partitions) == 0 || td.Topic != name {
		d.incomplete = true
	}
	for i, p := range td.Partitions {
		if i < 0 || int(i) >= len(td.Partitions) || p.Partition != i || p.Topic != name || len(p.Replicas) == 0 {
			d.incomplete = true
		}
		for j, id := range p.Replicas {
			if id < 0 || slices.Contains(p.Replicas[:j], id) {
				d.incomplete = true
				continue
			}
			d.ids.Add(id)
		}
	}
}

// Compare physical membership separately from identity. Leadership can
// move between requests, but at least one index must be usable in both.
// Without a topic ID every index needs live leadership on both reads.
func (d *brokerDiscovery) corroborate(name string, named topicSnapshot) error {
	if d.presenceConflict || !named.present {
		return nil // The caller handles propagation with paced named reads.
	}
	if named.topicObservation != d.listed.topicObservation {
		return fmt.Errorf("conflicting metadata for %q: named ID %s count %d, listed ID %s count %d",
			name, named.id, named.partitions, d.listed.id, d.listed.partitions)
	}
	common := false
	for i, p := range named.layout {
		q := d.listed.layout[i]
		if !slices.Equal(p.replicas, q.replicas) {
			return fmt.Errorf("conflicting replicas for %q[%d]: named %v, listed %v", name, i, p.replicas, q.replicas)
		}
		live := p.available && q.available && d.live.Contains(p.leader) && d.live.Contains(q.leader)
		if !live && named.id == (kadm.TopicID{}) {
			return fmt.Errorf("metadata for %q[%d]: %w", name, i, kerr.LeaderNotAvailable)
		}
		common = common || live
	}
	if !common {
		return fmt.Errorf("no common live leader for %q: %w", name, kerr.LeaderNotAvailable)
	}
	return nil
}

// Live brokers alone can understate the layout while a replica is unavailable.
func (pass *topicPass) getAllBrokers(ctx context.Context, observed topicSnapshot) (*brokerDiscovery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	brokers, err := pass.admin.ListBrokers(ctx)
	if err != nil {
		return nil, fmt.Errorf("list brokers: %w", err)
	}
	if len(brokers) == 0 {
		return nil, errors.New("no brokers returned")
	}
	d := &brokerDiscovery{ids: set.NewSet[int32](), live: set.NewSet[int32]()}
	for _, b := range brokers {
		if b.NodeID < 0 || d.live.Contains(b.NodeID) {
			return nil, fmt.Errorf("invalid or duplicate broker ID %d", b.NodeID)
		}
		d.live.Add(b.NodeID)
		d.ids.Add(b.NodeID)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	topics, err := pass.admin.ListTopics(ctx)
	for _, td := range topics {
		pass.ids.noteSupport(td.ID)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("list topics for broker discovery: %w", err)
	}
	if topics == nil {
		return nil, errors.New("missing topic list for broker discovery")
	}
	for name, td := range topics {
		if name != pass.topicName {
			d.addReplicas(name, td)
			continue
		}
		if td.Topic == name && td.Err == nil {
			pass.ids.rememberCandidate(td.ID)
		}
		pass.recordManaged("topic listing", td, nil)
		d.listed, err = validateTopic(name, td)
		if err != nil {
			return nil, fmt.Errorf("discover brokers: %w", err)
		}
	}
	for _, snapshot := range []topicSnapshot{observed, d.listed} {
		for _, partition := range snapshot.layout {
			for _, id := range partition.replicas {
				d.ids.Add(id)
			}
		}
	}
	pass.recordDiscovery(d)
	if observed.present && pass.ids.unexpectedZero(observed.id) {
		return nil, fmt.Errorf("missing ID for %q on a cluster reporting topic IDs", pass.topicName)
	}
	d.presenceConflict = d.listed.present != observed.present ||
		(d.listed.present && pass.superseded(d.listed.id, d.listed.partitions))
	minimum := pass.largest
	if d.presenceConflict && !d.incomplete {
		// Only the managed name is still propagating. Protect established
		// targets while paced confirmation resolves the conflicting count.
		minimum = pass.targetSize
		d.incomplete = true
	}
	if d.incomplete && d.ids.Len() < minimum {
		return nil, fmt.Errorf("cannot downsize %q to %d brokers with incomplete replica metadata", pass.topicName, d.ids.Len())
	}
	if err := d.corroborate(pass.topicName, observed); err != nil {
		return nil, err
	}
	return d, nil
}

// Count the caller's observation as the first sighting. Return a changed
// candidate immediately so the caller can reconsider it without another read.
func (pass *topicPass) confirmTopicState(ctx context.Context, initial topicSnapshot, discovery *brokerDiscovery) (topicSnapshot, error) {
	next := initial
	for sightings := 1; sightings < 5; sightings++ {
		var err error
		next, err = pass.nextTopicObservation(ctx, true)
		if err != nil || !next.sameAssignment(initial) {
			return next, err
		}
		if discovery != nil {
			if err := discovery.corroborate(pass.topicName, next); err != nil {
				return topicSnapshot{}, err
			}
		}
	}
	return next, nil
}

// Metadata may come from a different broker on every request. Pace all
// attempts after the first, including retries that contribute no sighting.
func (pass *topicPass) nextTopicObservation(ctx context.Context, delay bool) (topicSnapshot, error) {
	for {
		if delay {
			if err := pass.metadataDelay(ctx, 200*time.Millisecond); err != nil {
				return topicSnapshot{}, err
			}
		}
		next, err := pass.observeTopic(ctx)
		if err == nil || ctx.Err() != nil || !retryableMetadataError(err) {
			return next, err
		}
		delay = true
	}
}

// A single request can expire while the wait still has time. A fresh lookup
// can also use another broker after kgo declines to retry a failed dial.
func retryableMetadataError(err error) bool {
	var op *net.OpError
	return kerr.IsRetriable(err) || kgo.IsRetryableBrokerErr(err) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		(errors.As(err, &op) && op.Op == "dial")
}
