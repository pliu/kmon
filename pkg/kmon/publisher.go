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

type probeFailureCause string

const (
	noFailure      probeFailureCause = ""
	localRejection probeFailureCause = "local_rejection"
	expiration     probeFailureCause = "expiration"
	callbackError  probeFailureCause = "callback_error"
)

type probeAttempt struct {
	target     int
	admittedAt time.Time
	deadline   time.Time
	ctx        context.Context
	cancel     context.CancelFunc
	stopHook   func() bool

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
		m.startFreshness(parent)
		m.publishers = make([]partitionPublisher, m.partitions)
		for p := range m.publishers {
			queue := make(chan *probeAttempt, m.partitionLimit)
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
		m.retireGauges()
		m.work.Wait()

		m.closeClients()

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
	if len(pub.pending) >= m.partitionLimit {
		m.recordProduceFailure(partition, localRejection)
		return
	}

	now := m.clock.now()
	attempt := &probeAttempt{target: partition, admittedAt: now, deadline: now.Add(probeDeliveryBudget)}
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
		m.finishProbeLocked(attempt, probeFailed, localRejection, m.clock.now())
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
	producer, refusal := m.producerClient, error(nil)
	if m.producerAccess != nil {
		producer, refusal = m.producerAccess.producer(attempt.ctx)
	}
	record := &kgo.Record{
		Topic:     m.producerTopic,
		Partition: int32(attempt.target),
		Key:       []byte(m.instanceUUID),
	}
	m.mu.Lock()
	now := m.clock.now()
	live := m.checkProbeLocked(attempt, now)
	if live && refusal != nil {
		// Count this like the error the client would have reported.
		m.finishProbeLocked(attempt, probeFailed, callbackError, now)
		live = false
	}
	if !live {
		m.releaseLocked(attempt)
		m.mu.Unlock()
		return
	}
	m.measurements[m.measurementPartition(attempt.target)].register(attempt, now, m.warmingUp)
	m.mu.Unlock()

	record.Value = strconv.AppendInt(nil, attempt.timestamp, 10)
	producer.Produce(attempt.ctx, record, func(_ *kgo.Record, err error) {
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
		if err != nil {
			m.finishProbeLocked(attempt, probeFailed, callbackError, now)
		} else {
			m.finishProbeLocked(attempt, probeSucceeded, noFailure, now)
		}
	}
	// Only a submitted probe reaches this callback. Until then an expired
	// probe stays in the active lookup along with its physical reservation.
	m.measurements[m.measurementPartition(attempt.target)].unregister(attempt)
	m.releaseLocked(attempt)
}

// checkProbeLocked reports whether delivery can still succeed. Expiry takes
// precedence over shutdown, even when the deadline notification is delayed.
func (m *Monitor) checkProbeLocked(attempt *probeAttempt, now time.Time) bool {
	if attempt.outcome != probePending {
		return false
	}
	if !now.Before(attempt.deadline) {
		m.finishProbeLocked(attempt, probeFailed, expiration, now)
		return false
	}
	if m.stoppedLocked() {
		m.finishProbeLocked(attempt, probeAbandoned, noFailure, now)
		return false
	}
	return true
}

func (m *Monitor) finishProbeLocked(attempt *probeAttempt, outcome probeOutcome, cause probeFailureCause, now time.Time) {
	if outcome != probeFailed && cause != noFailure {
		panic("only failed probes can have a failure cause")
	}
	attempt.outcome = outcome
	// A hook that has already started owns its own Done, including when
	// it is the handler making this decision.
	if attempt.stopHook() {
		m.work.Done()
	}
	attempt.cancel()
	switch outcome {
	case probeFailed:
		m.recordProduceFailure(attempt.target, cause)
	case probeSucceeded:
		m.recordProduceSuccess(attempt, now)
	}
	attempt.held = nil
}

func (m *Monitor) probeAgeLoop(ctx context.Context) {
	ticks, stop := m.clock.ageTicker(time.Second)
	defer stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			m.commitProbeAges(ctx, m.oldestProbeAges())
		}
	}
}

// oldestProbeAges returns the age of the oldest reservation per measurement
// index, or nil once the monitor is stopping. It locks one partition at a time
// so a pass over a large topic cannot hold up admission or callbacks.
func (m *Monitor) oldestProbeAges() []time.Duration {
	ages := make([]time.Duration, len(m.producerAckStats))
	for p := range m.partitions {
		age, ok := m.oldestProbeAge(p)
		if !ok {
			return nil
		}
		index := m.measurementPartition(p)
		ages[index] = max(ages[index], age)
	}
	return ages
}

func (m *Monitor) oldestProbeAge(partition int) (time.Duration, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stoppedLocked() {
		return 0, false
	}
	now := m.clock.now()
	var oldest time.Duration // Starting at zero also clamps negative ages.
	for attempt := range m.publishers[partition].pending {
		oldest = max(oldest, now.Sub(attempt.admittedAt))
	}
	return oldest, true
}
