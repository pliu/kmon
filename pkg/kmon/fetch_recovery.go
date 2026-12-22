package kmon

import (
	"context"
	"errors"
	"time"

	"github.com/pliu/kmon/internal/set"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Only this immutable snapshot is shared outside the consumer loop.
type staleIncident struct {
	instanceUUID string
	topic        string
	partition    int32
	err          error
	observedAt   time.Time
}

type pollSummary struct {
	errors     int
	hasRecords bool
	terminal   bool
	hasStale   bool
	firstStale kgo.FetchError
}

const topicLevelPartition int32 = -1

// fetchState belongs exclusively to consumeLoop.
type fetchState struct {
	topic    string
	affected *set.Set[int32]
}

func (m *Monitor) consumeLoop(ctx context.Context) {
	defer m.incident.Store(nil)
	state := fetchState{topic: m.consumerTopic, affected: set.NewSet[int32]()}
	const initialDelay = 200 * time.Millisecond
	delay := initialDelay
	for ctx.Err() == nil {
		fetches := m.consumerClient.PollFetches(ctx)
		if ctx.Err() != nil || (fetches.IsClientClosed() && fetches.Empty()) {
			return
		}

		now := m.clock.now()
		poll := m.handleFetches(fetches, now, &state)
		if ctx.Err() != nil {
			return
		}
		if poll.firstStale.Err != nil && m.incident.Load() == nil {
			m.openIncident(poll.firstStale, now)
		} else if state.affected.Len() == 0 && m.incident.Load() != nil {
			m.incident.Store(nil)
		}
		if poll.terminal {
			return
		}
		if poll.hasRecords || poll.errors == 0 {
			delay = initialDelay
			continue
		}
		if err := m.pollDelay(ctx, delay); err != nil {
			return
		}
		delay = min(2*delay, time.Second)
	}
}

func (m *Monitor) handleFetches(fetches kgo.Fetches, now time.Time, state *fetchState) pollSummary {
	var poll pollSummary
	fetches.EachError(func(topic string, partition int32, err error) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrClientClosed) {
			poll.terminal = true
			return
		}
		poll.errors++
		p := m.measurementPartition(int(partition))
		ConsumeMessageFailureCount.WithLabelValues(m.partitionLabel(p)).Inc()
		if !errors.Is(err, kerr.UnknownTopicID) {
			return
		}
		poll.hasStale = true
		if topic == "" {
			topic = state.topic
		}
		if state.topic == "" {
			// Injected mirrors have no configured destination.
			state.topic = topic
		}
		if topic == "" || topic != state.topic {
			return
		}
		if poll.firstStale.Err == nil {
			poll.firstStale = kgo.FetchError{Topic: topic, Partition: partition, Err: err}
		}
		state.affected.Add(max(partition, topicLevelPartition))
	})

	// A stale batch cannot demonstrate recovery, even if its records
	// precede the error. Use the fetch metadata before filtering records.
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		poll.hasRecords = true
		if !poll.hasStale && state.affected.Len() != 0 && (p.Topic == "" || p.Topic == state.topic) {
			state.affected.Remove(topicLevelPartition)
			state.affected.Remove(p.Partition)
		}
		for _, record := range p.Records {
			m.handleConsumedRecord(record, now)
		}
	})
	return poll
}

func (m *Monitor) openIncident(first kgo.FetchError, now time.Time) {
	incident := &staleIncident{
		instanceUUID: m.instanceUUID,
		topic:        first.Topic,
		partition:    first.Partition,
		err:          first.Err,
		observedAt:   now,
	}
	m.incident.Store(incident)
	if m.observeIncident != nil {
		m.observeIncident(*incident)
	}
	m.incidentLogger.Warn().
		Str("topic", incident.topic).
		Str("uuid", incident.instanceUUID).
		Int32("partition", incident.partition).
		Err(incident.err).
		Msg("Kafka fetch returned UNKNOWN_TOPIC_ID")
	if !m.isMirror && m.consumerTopic != "" && m.wakeManager != nil {
		m.wakeManager()
	}
}
