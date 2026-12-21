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
	probeAbandoned
)

type probeAttempt struct {
	target   int
	deadline time.Time
	ctx      context.Context
	cancel   context.CancelFunc
	stopHook func() bool

	// Protected by Monitor.mu. Deciding delivery and returning capacity
	// are separate operations on this specific attempt.
	sentAt    time.Time
	timestamp int64
	held      *fetchObservation
	outcome   probeOutcome
	released  bool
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
		now := m.clock.now()
		for _, pub := range m.publishers {
			for attempt := range pub.pending {
				m.checkProbeLocked(attempt, now)
			}
		}
		m.mu.Unlock()
		cancel()
		m.work.Wait()

		m.producerClient.Close()
		if m.consumerClient != nil && m.consumerClient != m.producerClient {
			m.consumerClient.Close()
		}

		m.mu.Lock()
		m.publishers = nil
		m.measurements = nil
		m.parent = nil
		m.mu.Unlock()
	}
}

// The parent can already be cancelled when a callback runs, before
// the sampling loop has entered teardown.
func (m *Monitor) stoppedLocked() bool {
	return m.stopping || (m.parent != nil && m.parent.Err() != nil)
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
	if len(pub.pending) >= m.probePolicy.partitionLimit {
		m.recordProduceFailure(partition)
		return
	}

	attempt := &probeAttempt{target: partition, deadline: m.clock.now().Add(probeDeliveryBudget)}
	pub.pending[attempt] = struct{}{}
	// The hook may start immediately if the parent was just cancelled.
	// Admission and shutdown share mu, so Add always precedes Wait.
	m.work.Add(1)
	attempt.ctx, attempt.cancel, attempt.stopHook = m.clock.schedule(m.parent, attempt.deadline, func() {
		defer m.work.Done()
		m.mu.Lock()
		defer m.mu.Unlock()
		m.checkProbeLocked(attempt, m.clock.now())
	})
	select {
	case pub.queue <- attempt:
	default:
		m.finishProbeLocked(attempt, probeFailed, m.clock.now())
		m.releaseLocked(attempt)
	}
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
			m.submitProbe(attempt)
		}
	}
}

func (m *Monitor) submitProbe(attempt *probeAttempt) {
	record := &kgo.Record{
		Topic:     m.producerTopic,
		Partition: int32(attempt.target),
		Key:       []byte(m.instanceUUID),
	}
	m.mu.Lock()
	now := m.clock.now()
	if !m.checkProbeLocked(attempt, now) {
		m.releaseLocked(attempt)
		m.mu.Unlock()
		return
	}
	m.measurements[m.measurementPartition(attempt.target)].register(attempt, now)
	m.mu.Unlock()

	record.Value = strconv.AppendInt(nil, attempt.timestamp, 10)
	m.producerClient.Produce(attempt.ctx, record, func(_ *kgo.Record, err error) {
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

	if m.stopping || attempt.released {
		return
	}
	now := m.clock.now()
	if m.checkProbeLocked(attempt, now) {
		outcome := probeSucceeded
		if err != nil {
			outcome = probeFailed
		}
		m.finishProbeLocked(attempt, outcome, now)
	}
	// Only a submitted probe reaches this callback. Until then an expired
	// probe stays in the active lookup along with its physical reservation.
	state := &m.measurements[m.measurementPartition(attempt.target)]
	delete(state.active, attempt.timestamp)
	if attempt.outcome == probeFailed {
		state.failed.add(attempt.timestamp)
	}
	m.releaseLocked(attempt)
}

// checkProbeLocked reports whether delivery can still succeed. Expiry takes
// precedence over shutdown, even when the deadline notification is delayed.
func (m *Monitor) checkProbeLocked(attempt *probeAttempt, now time.Time) bool {
	if attempt.outcome != probePending {
		return false
	}
	if !now.Before(attempt.deadline) {
		m.finishProbeLocked(attempt, probeFailed, now)
		return false
	}
	if m.stoppedLocked() {
		m.finishProbeLocked(attempt, probeAbandoned, now)
		return false
	}
	return true
}

func (m *Monitor) finishProbeLocked(attempt *probeAttempt, outcome probeOutcome, now time.Time) {
	attempt.outcome = outcome
	// A hook that has already started owns its own Done, including when
	// it is the handler making this decision.
	if attempt.stopHook() {
		m.work.Done()
	}
	attempt.cancel()
	switch outcome {
	case probeFailed:
		m.recordProduceFailure(attempt.target)
	case probeSucceeded:
		p := m.measurementPartition(attempt.target)
		m.producerAckStats[p].Add(now.Sub(attempt.sentAt).Milliseconds())
		ProduceMessageCount.WithLabelValues(m.partitionLabel(p)).Inc()
		if attempt.held != nil {
			m.recordObservation(p, attempt.timestamp, *attempt.held)
		}
	}
	attempt.held = nil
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
