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

// Reconciliation records identities even if the layout cannot be used.
// Standalone partition counts never touch the pass-owned candidate maps.
func (tm *TopicManager) observeTopic(ctx context.Context) (topicObservation, error) {
	return tm.readTopic(ctx, true)
}

func (tm *TopicManager) readTopic(ctx context.Context, trackCandidate bool) (topicObservation, error) {
	if err := ctx.Err(); err != nil {
		return topicObservation{}, err
	}
	topics, err := tm.admin.ListTopics(ctx, tm.topicName)
	if err := ctx.Err(); err != nil {
		return topicObservation{}, err
	}
	if err != nil {
		return topicObservation{}, fmt.Errorf("list topic %q: %w", tm.topicName, err)
	}
	td, ok := topics[tm.topicName]
	if !ok || len(topics) != 1 || td.Topic == "" || td.Topic != tm.topicName {
		return topicObservation{}, fmt.Errorf("expected metadata for exactly topic %q, got %v (entry name %q)", tm.topicName, topics.Names(), td.Topic)
	}
	if errors.Is(td.Err, kerr.UnknownTopicOrPartition) && len(td.Partitions) == 0 && td.ID == (kadm.TopicID{}) {
		return topicObservation{}, nil
	}
	// The exact entry can establish ID support even if a partition error
	// makes this layout unusable. Never fall back to a name delete afterward.
	if td.Err == nil {
		tm.ids.noteSupport(td.ID)
		if trackCandidate {
			tm.ids.rememberCandidate(td.ID)
		}
	}
	if err := validateTopic(tm.topicName, td); err != nil {
		return topicObservation{}, err
	}
	return topicObservation{present: true, id: td.ID, partitions: len(td.Partitions)}, nil
}

func (tm *TopicManager) getTopicNumPartitions(ctx context.Context) (int, error) {
	observed, err := tm.readTopic(ctx, false)
	return observed.partitions, err
}

func validateTopic(name string, td kadm.TopicDetail) error {
	if td.Err != nil {
		return fmt.Errorf("metadata for topic %q: %w", name, td.Err)
	}
	if name == "" || td.Topic != name || len(td.Partitions) == 0 {
		return fmt.Errorf("invalid metadata for topic %q: name %q, %d partitions", name, td.Topic, len(td.Partitions))
	}
	for i := range len(td.Partitions) {
		p, ok := td.Partitions[int32(i)]
		if p.Err != nil {
			return fmt.Errorf("metadata for %q[%d]: %w", name, i, p.Err)
		}
		if !ok || p.Partition != int32(i) || p.Topic != name {
			return fmt.Errorf("missing or mismatched partition %q[%d]", name, i)
		}
		if p.Leader < 0 {
			return fmt.Errorf("metadata for %q[%d]: %w", name, i, kerr.LeaderNotAvailable)
		}
		replicas := set.NewSet[int32]()
		for _, id := range p.Replicas {
			if id < 0 || replicas.Contains(id) {
				return fmt.Errorf("invalid replica ID %d for %q[%d]", id, name, i)
			}
			replicas.Add(id)
		}
		if !replicas.Contains(p.Leader) {
			return fmt.Errorf("leader %d missing from replicas %v for %q[%d]", p.Leader, p.Replicas, name, i)
		}
	}
	return nil
}

type brokerDiscovery struct {
	ids              *set.Set[int32]
	incomplete       bool
	presenceConflict bool
	offline          bool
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

// Live brokers alone can understate the layout while a replica is unavailable.
func (tm *TopicManager) getAllBrokers(ctx context.Context, observed topicObservation) (*brokerDiscovery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	brokers, err := tm.admin.ListBrokers(ctx)
	if err != nil {
		return nil, fmt.Errorf("list brokers: %w", err)
	}
	if len(brokers) == 0 {
		return nil, errors.New("no brokers returned")
	}
	discovery := &brokerDiscovery{ids: set.NewSet[int32]()}
	for _, b := range brokers {
		if b.NodeID < 0 || discovery.ids.Contains(b.NodeID) {
			return nil, fmt.Errorf("invalid or duplicate broker ID %d", b.NodeID)
		}
		discovery.ids.Add(b.NodeID)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	topics, err := tm.admin.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics for broker discovery: %w", err)
	}
	if topics == nil {
		return nil, errors.New("missing topic list for broker discovery")
	}
	for name, td := range topics {
		tm.ids.noteSupport(td.ID)
		if name == tm.topicName {
			if td.Topic == name && td.Err == nil {
				tm.ids.rememberCandidate(td.ID)
			}
			if err := validateTopic(name, td); err != nil {
				return nil, fmt.Errorf("discover brokers: %w", err)
			}
			for _, partition := range td.Partitions {
				for _, id := range partition.Replicas {
					discovery.ids.Add(id)
				}
				if len(partition.OfflineReplicas) > 0 {
					discovery.offline = true
				}
			}
			// ID fencing cannot protect against an in-place expansion.
			if observed.present && (td.ID != observed.id || len(td.Partitions) != observed.partitions) {
				return nil, fmt.Errorf("conflicting metadata for %q: named ID %s count %d, listed ID %s count %d",
					name, observed.id, observed.partitions, td.ID, len(td.Partitions))
			}
			continue
		}
		discovery.addReplicas(name, td)
	}
	// Removing the managed log could erase the last reference to a
	// replica whose broker is missing from the live broker list.
	if discovery.ids.Len() > len(brokers) {
		discovery.offline = true
	}
	if observed.present && tm.ids.unexpectedZero(observed.id) {
		return nil, fmt.Errorf("missing ID for %q on a cluster reporting topic IDs", tm.topicName)
	}
	// A newly created topic may only be visible to one of the two brokers.
	listed := len(topics[tm.topicName].Partitions)
	if (listed > 0) != observed.present {
		discovery.presenceConflict = true
		discovery.incomplete = true
	}
	if discovery.incomplete {
		largest := max(listed, observed.partitions)
		if tm.previousBrokerSet != nil {
			largest = max(largest, tm.previousBrokerSet.Len())
		}
		if tm.pending != nil {
			largest = max(largest, tm.pending.brokers.Len())
		}
		if discovery.ids.Len() < largest {
			return nil, fmt.Errorf("cannot downsize %q to %d brokers with incomplete replica metadata", tm.topicName, discovery.ids.Len())
		}
	}
	return discovery, nil
}

// Count the caller's observation as the first sighting. Return a changed
// candidate immediately so the caller can reconsider it without another read.
func (tm *TopicManager) confirmTopicState(ctx context.Context, initial topicObservation) (topicObservation, error) {
	for sightings := 1; sightings < 5; sightings++ {
		next, err := tm.nextTopicObservation(ctx, true)
		if err != nil || next != initial {
			return next, err
		}
	}
	return initial, nil
}

// Metadata may come from a different broker on every request. Pace all
// attempts after the first, including retries that contribute no sighting.
func (tm *TopicManager) nextTopicObservation(ctx context.Context, delay bool) (topicObservation, error) {
	for {
		if delay {
			if err := tm.metadataDelay(ctx, 200*time.Millisecond); err != nil {
				return topicObservation{}, err
			}
		}
		next, err := tm.observeTopic(ctx)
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
