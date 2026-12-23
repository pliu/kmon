//go:build integration

package kmon

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Count attempts before forwarding, including rejected and ambiguous writes.
type restartAdmin struct {
	topicAdmin
	writes atomic.Int32
}

func (a *restartAdmin) Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error) {
	switch req.(type) {
	case *kmsg.CreateTopicsRequest, *kmsg.DeleteTopicsRequest:
		a.writes.Add(1)
	}
	return a.topicAdmin.Request(ctx, req)
}

func (a *restartAdmin) DeleteTopic(ctx context.Context, name string) (kadm.DeleteTopicResponse, error) {
	a.writes.Add(1)
	return a.topicAdmin.DeleteTopic(ctx, name)
}

// Only the parent owns the topic and independent admin. Each child has its
// own cancellation, recorder, return signal and Start-then-monitor barrier.
type restartExercise struct {
	topic   *fixtureTopic
	layout  restartLayout
	current *restartLaunch
	restore bool
	joinErr error

	confirmFor time.Duration
	healthNow  func() time.Time
}

type restartLaunch struct {
	*integrationFixture
	k     *KMon
	admin *restartAdmin
}

func (r *restartExercise) stop(budget time.Duration) error {
	if r.joinErr != nil {
		return r.joinErr
	}
	a := r.current
	if a == nil {
		return nil
	}
	pending, err := a.stopAndJoin(budget)
	if len(pending) > 0 {
		r.joinErr = errors.Join(err, fmt.Errorf("%v may still be running, skipping delete of %s: %w", pending, r.topic.name, context.DeadlineExceeded))
		return r.joinErr
	}
	r.current = nil
	history := a.events.snapshot()
	a.logf("joined %s at %s %s", a.owner, time.Now(), history)
	if a.k != nil && len(history.installations) != 1 {
		err = errors.Join(err, fmt.Errorf("%s expected one installation: %s", a.owner, history))
	}
	if a.admin != nil {
		n := a.admin.writes.Load()
		a.logf("%s admin writes=%d", a.owner, n)
		if n != 0 {
			err = errors.Join(err, fmt.Errorf("%s issued %d admin writes", a.owner, n))
		}
	}
	return err
}

func (r *restartExercise) signalRestore() time.Time {
	r.restore = false
	// A peer may still report its pre-stop metadata when restoration is requested.
	r.confirmFor = 3 * time.Second
	now := time.Now()
	r.topic.f.logf("RESTORE BROKER partition=%d broker=%d at=%s deadline=%s", stoppedPartition, r.layout.replicas[stoppedPartition], now, now.Add(30*time.Second))
	return now
}

func (l restartLayout) matchesAssignment(td kadm.TopicDetail) bool {
	if td.ID != l.id || len(td.Partitions) != len(l.replicas) {
		return false
	}
	for i, id := range l.replicas {
		if !slices.Equal(td.Partitions[int32(i)].Replicas, []int32{id}) {
			return false
		}
	}
	return true
}

func currentLeadersReady(td kadm.TopicDetail, live map[int32]string) bool {
	for i := range len(td.Partitions) {
		part, ok := td.Partitions[int32(i)]
		if !ok || live[part.Leader] == "" || !slices.Contains(part.Replicas, part.Leader) ||
			slices.Contains(part.OfflineReplicas, part.Leader) {
			return false
		}
	}
	return len(td.Partitions) > 0
}

// The verified listener can close a new connection as the broker stops.
// Limit this exception to read-only polling during the fault and restoration.
func (p *integrationPhase) readDuringOutage(want string, check func(context.Context) (bool, error)) error {
	return p.read(want, func(ctx context.Context) (bool, error) {
		ok, err := check(ctx)
		var eof *kgo.ErrFirstReadEOF
		if errors.As(err, &eof) {
			p.lastErr = err
			return false, nil
		}
		return ok, err
	})
}

// An unexpected outage or replacement fails the exercise, but cleanup
// must still wait for the brokers and the leaders of the current log.
func (r *restartExercise) waitRestored(budget time.Duration) error {
	p := r.topic.phaseWithParent(context.Background(), "restored cluster", budget)
	defer p.cancel()
	admin := r.topic.f.admin
	var layoutErr error
	observe := func(ctx context.Context) (bool, error) {
		md, err := admin.BrokerMetadata(ctx)
		if err != nil {
			return false, err
		}
		live, err := brokerAddresses(md)
		if err != nil {
			return false, err
		}
		p.observed = fmt.Sprintf("live=%v controller=%d", live, md.Controller)
		ready := len(live) == 3 && live[md.Controller] != ""
		for id, addr := range r.layout.addresses {
			if live[id] != addr {
				ready = false
			}
		}
		if !r.topic.owned {
			return ready, ctx.Err()
		}
		namedAbsent := false
		for _, names := range [][]string{{r.topic.name}, nil} {
			topics, err := admin.ListTopics(ctx, names...)
			if err != nil {
				return false, err
			}
			td, ok := topics[r.topic.name]
			if len(names) == 0 && !ok {
				// A deleted topic has no leaders to wait for. Require the
				// named read to corroborate absence before accepting health.
				p.observed += " listing absent"
				if !namedAbsent && layoutErr == nil {
					layoutErr = fmt.Errorf("%s present by name but absent from full listing", r.topic.name)
				}
				return ready && namedAbsent, ctx.Err()
			}
			if !ok || td.Topic != r.topic.name || len(names) == 1 && len(topics) != 1 {
				return false, fmt.Errorf("unexpected response to ListTopics(%v): %v", names, topics.Names())
			}
			p.observed += fmt.Sprintf(" ListTopics(%v) %s", names, describeTopic(td))
			if layoutErr == nil && r.layout.id != (kadm.TopicID{}) && !r.layout.matchesAssignment(td) {
				layoutErr = fmt.Errorf("%s layout changed: expected ID %s replicas %v, got %s",
					r.topic.name, r.layout.id, r.layout.replicas, describeTopic(td))
			}
			if err := topicError(td); err != nil {
				return false, err
			}
			if len(names) == 1 && errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
				namedAbsent = true
				continue
			}
			ready = ready && !namedAbsent && currentLeadersReady(td, live)
		}
		return ready, ctx.Err()
	}

	now := r.healthNow
	if now == nil {
		now = time.Now
	}
	var healthySince time.Time
	healthErr := p.readDuringOutage("three brokers, controller and restored leaders", func(ctx context.Context) (bool, error) {
		ready, err := observe(ctx)
		if err != nil || !ready {
			healthySince = time.Time{}
			return false, err
		}
		at := now()
		if healthySince.IsZero() {
			healthySince = at
		}
		stable := at.Sub(healthySince)
		p.observed += fmt.Sprintf(" healthy=%s required=%s", stable, r.confirmFor)
		return stable >= r.confirmFor, nil
	})
	if healthErr == nil {
		r.topic.f.logf("cluster restored: %s", p.observed)
	}
	return errors.Join(layoutErr, healthErr)
}

func (r *restartExercise) cleanup(join, health, cleanup time.Duration) error {
	topic := r.topic
	f := topic.f
	if f.admin == nil {
		f.cancel()
		return nil
	}
	defer f.admin.Close()
	if r.restore {
		r.signalRestore()
	}
	err := r.stop(join)
	f.cancel()

	// Even a failed join must leave the verifier with a health result.
	err = errors.Join(err, r.waitRestored(health))
	if r.current != nil || !topic.owned {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), cleanup)
	defer cancel()
	err = errors.Join(err, topic.cleanup(ctx, cleanup))
	list := topic.phaseWithParent(ctx, "post-delete listing", cleanup)
	defer list.cancel()
	listErr := list.read("exact absence", func(ctx context.Context) (bool, error) {
		topics, err := f.admin.ListTopics(ctx)
		_, present := topics[topic.name]
		return !present, err
	})
	if listErr == nil {
		f.logf("cleanup confirmed absence of %s", topic.name)
	}
	return errors.Join(err, listErr)
}

// Snapshot the event history on both sides of the independent Kafka and
// window reads. A publication in progress is pending only before first use.
func (a *restartLaunch) instance(expected installation) (installation, error) {
	m := a.k.currentMonitor()
	h := a.events.snapshot()
	if len(h.installations) > 1 || a.admin.writes.Load() != 0 {
		return installation{}, fmt.Errorf("unexpected lifecycle %s writes=%d", h, a.admin.writes.Load())
	}
	if m == nil && expected.monitor == nil {
		return installation{}, nil
	}
	if m == nil || len(h.installations) != 1 || h.installations[0] != (installation{m, m.instanceUUID}) ||
		(expected.monitor != nil && h.installations[0] != expected) || m.producerTopic != a.topics[0].name || m.consumerTopic != a.topics[0].name {
		return installation{}, fmt.Errorf("current=%p expected=%s history=%s", m, expected, h)
	}
	return h.installations[0], nil
}
