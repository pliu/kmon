package kmon

import (
	"context"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type partitionPublisher struct {
	queue chan *probeAttempt
	// A reservation stays here from admission through the first callback,
	// including time in the queue and time blocked inside Produce.
	pending map[*probeAttempt]struct{}
}

type probeOutcome uint8

const (
	probePending probeOutcome = iota
	probeSucceeded
	probeFailed
)

type probeAttempt struct {
	target int

	// Protected by Monitor.mu. Deciding delivery and returning capacity
	// are separate operations on this specific attempt.
	sentAt   time.Time
	outcome  probeOutcome
	released bool
}

// startPublishing is called once by the owner, before the first batch.
func (m *Monitor) startPublishing(parent context.Context) func() {
	ctx, cancel := context.WithCancel(parent)
	m.parent = parent
	if parent.Err() == nil {
		m.publishers = make([]partitionPublisher, m.partitions)
		for p := range m.publishers {
			queue := make(chan *probeAttempt, m.probePolicy.partitionLimit)
			m.publishers[p] = partitionPublisher{queue: queue, pending: make(map[*probeAttempt]struct{})}
			m.work.Add(1)
			go m.publishLoop(ctx, queue)
		}
	}

	return func() {
		m.mu.Lock()
		m.stopping = true
		m.mu.Unlock()
		cancel()
		m.work.Wait()

		m.producerClient.Close()
		if m.consumerClient != nil && m.consumerClient != m.producerClient {
			m.consumerClient.Close()
		}

		m.mu.Lock()
		m.publishers = nil
		m.parent = nil
		m.mu.Unlock()
	}
}

// The parent can already be cancelled when a callback runs, before
// the sampling loop has entered teardown.
func (m *Monitor) stoppedLocked() bool {
	return m.stopping || m.parent.Err() != nil
}

func (m *Monitor) publishProbeBatch(ctx context.Context) {
	for partition := range m.partitions {
		if ctx.Err() != nil {
			return
		}
		m.publishProbe(ctx, partition)
	}
}

func (m *Monitor) publishProbe(ctx context.Context, partition int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stoppedLocked() || ctx.Err() != nil {
		return
	}

	pub := &m.publishers[partition]
	if len(pub.pending) < m.probePolicy.partitionLimit {
		attempt := &probeAttempt{target: partition}
		pub.pending[attempt] = struct{}{}
		select {
		case pub.queue <- attempt:
			return
		default:
			m.releaseLocked(attempt)
		}
	}

	m.recordProduceFailure(partition)
}

func (m *Monitor) publishLoop(ctx context.Context, queue <-chan *probeAttempt) {
	defer m.work.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case attempt := <-queue:
			if ctx.Err() != nil {
				return
			}
			m.submitProbe(ctx, attempt)
		}
	}
}

func (m *Monitor) submitProbe(ctx context.Context, attempt *probeAttempt) {
	record := &kgo.Record{
		Topic:     m.producerTopic,
		Partition: int32(attempt.target),
		Key:       []byte(m.instanceUUID),
	}
	m.mu.Lock()
	if m.stoppedLocked() {
		m.mu.Unlock()
		return
	}
	attempt.sentAt = time.Now()
	m.mu.Unlock()

	record.Value = strconv.AppendInt(nil, attempt.sentAt.UnixNano(), 10)
	m.producerClient.Produce(ctx, record, func(_ *kgo.Record, err error) {
		m.completeProbe(attempt, err)
	})
}

func (m *Monitor) releaseLocked(attempt *probeAttempt) {
	if !attempt.released {
		delete(m.publishers[attempt.target].pending, attempt)
		attempt.released = true
	}
}

func (m *Monitor) completeProbe(attempt *probeAttempt, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stoppedLocked() || attempt.released {
		return
	}
	m.releaseLocked(attempt)
	if attempt.outcome != probePending {
		return
	}
	if err != nil {
		attempt.outcome = probeFailed
		m.recordProduceFailure(attempt.target)
		return
	}

	attempt.outcome = probeSucceeded
	p := m.measurementPartition(attempt.target)
	m.producerAckStats[p].Add(time.Since(attempt.sentAt).Milliseconds())
	ProduceMessageCount.WithLabelValues(m.partitionLabel(p)).Inc()
}

func (m *Monitor) recordProduceFailure(target int) {
	p := m.measurementPartition(target)
	ProduceMessageFailureCount.WithLabelValues(m.partitionLabel(p)).Inc()
}

func (m *Monitor) measurementPartition(target int) int {
	if m.isMirror {
		return 0
	}
	return target
}
