//go:build integration

package kmon

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
)

type installation struct {
	monitor *Monitor
	uuid    string
}

func (i installation) String() string {
	return fmt.Sprintf("%p UUID=%q", i.monitor, i.uuid)
}

type serviceHistory struct {
	installations []installation
	incidents     []staleIncident
}

func (h serviceHistory) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "installations=%v", h.installations)
	for _, i := range h.incidents {
		fmt.Fprintf(&b, " [poll=%s UUID=%q topic=%s partition=%d error=%v]", i.observedAt, i.instanceUUID, i.topic, i.partition, i.err)
	}
	return b.String()
}

type serviceEvents struct {
	mu      sync.Mutex
	history serviceHistory
}

func (f *integrationFixture) startKMon(k *KMon) {
	k.beforeMonitorLaunch = f.events.install
	f.start("KMon", k.Start, k.monitorWG.Wait)
}

// Called before publication. Neither callback waits for the test or the manager.
func (e *serviceEvents) install(m *Monitor) {
	m.observeIncident = e.record
	e.mu.Lock()
	defer e.mu.Unlock()
	e.history.installations = append(e.history.installations, installation{m, m.instanceUUID})
}

func (e *serviceEvents) record(i staleIncident) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.history.incidents = append(e.history.incidents, i)
}

func (e *serviceEvents) snapshot() serviceHistory {
	e.mu.Lock()
	defer e.mu.Unlock()
	return serviceHistory{slices.Clone(e.history.installations), slices.Clone(e.history.incidents)}
}

const recoveryBudget = 15 * time.Second

type serviceFault struct {
	source     *fixtureTopic
	start      serviceObservation
	subscribed string
	position   int
	initiated  time.Time
}

// Mark the boundary immediately before initiating the fault. An incident
// from an earlier poll can still arrive after we save the recorder position.
func (topic *fixtureTopic) beginFault(k *KMon, start serviceObservation) (serviceFault, error) {
	subscribed := topic.name
	if start.destination != nil {
		subscribed = start.destination.name
	}
	e := &topic.f.events
	e.mu.Lock()
	defer e.mu.Unlock()
	installs := e.history.installations
	m := k.currentMonitor()
	if m == nil || m != start.monitor || m.consumerTopic != subscribed ||
		len(installs) == 0 || len(installs) != start.installations ||
		installs[len(installs)-1] != (installation{m, start.stats.uuid}) {
		return serviceFault{}, fmt.Errorf("expected %s subscribed to %s before fault, current=%p installations=%v", start, subscribed, m, installs)
	}
	return serviceFault{topic, start, subscribed, len(e.history.incidents), time.Now()}, nil
}

func (fault serviceFault) firstIncident() (staleIncident, bool) {
	history := fault.source.f.events.snapshot()
	var first staleIncident
	for _, i := range history.incidents[fault.position:] {
		if i.instanceUUID != fault.start.stats.uuid || i.topic != fault.subscribed ||
			!errors.Is(i.err, kerr.UnknownTopicID) || !i.observedAt.After(fault.initiated) ||
			!i.observedAt.Before(fault.initiated.Add(recoveryBudget)) {
			continue
		}
		if first.observedAt.IsZero() || i.observedAt.Before(first.observedAt) {
			first = i
		}
	}
	return first, !first.observedAt.IsZero()
}

// Check stored poll times first, including incidents delivered under the
// fault guard. Only a missing event requires waiting for evidence.
func (fault serviceFault) waitRecovery() (*integrationPhase, error) {
	topic := fault.source
	want := fmt.Sprintf("UNKNOWN_TOPIC_ID on %s for %s since %s", fault.subscribed, fault.start, fault.initiated)
	first, found := fault.firstIncident()
	if !found {
		evidence := topic.phaseAt(topic.f.work, "first stale ID", fault.initiated, fault.initiated.Add(recoveryBudget))
		defer evidence.cancel()
		if err := evidence.poll(want, func() (bool, error) {
			first, found = fault.firstIncident()
			return found, nil
		}); err != nil {
			return nil, err
		}
	}
	t0 := first.observedAt
	p := topic.phaseAt(topic.f.work, "stale ID recovery", t0, t0.Add(recoveryBudget))
	p.recovery = fmt.Sprintf("t0=%s fault=%s", t0, want)
	p.fault = &fault
	if err := p.active(); err != nil {
		defer p.cancel()
		return nil, p.failure("remaining recovery time", err)
	}
	return p, nil
}

type sampleGrowth struct {
	first, latest serviceObservation
}

func (g sampleGrowth) String() string {
	baseline := fmt.Sprintf("baseline=(%s at=%s counts=%v)", g.first, g.first.at, g.first.stats.counts)
	if g.latest.monitor == nil {
		return baseline + " no later complete observation"
	}
	return fmt.Sprintf("%s latest=(%s at=%s counts=%v)", baseline, g.latest, g.latest.at, g.latest.stats.counts)
}

// observeMonitor allocates a new vector of lengths on every pass. Retain
// the first complete one, never a rolling maximum of partial observations.
func (g *sampleGrowth) advanced(obs serviceObservation) bool {
	if g.first.monitor == nil {
		g.first = obs
		return false
	}
	g.latest = obs
	first := g.first
	if obs.monitor != first.monitor || obs.stats.uuid != first.stats.uuid ||
		obs.id != first.id || obs.destinationID != first.destinationID ||
		obs.installations != first.installations || !obs.at.After(first.at) {
		return false
	}
	for family, counts := range first.stats.counts {
		for i, n := range counts {
			if obs.stats.counts[family][i] <= n {
				return false
			}
		}
	}
	return true
}

func (p *integrationPhase) waitGrowth(k *KMon, target serviceTarget) (serviceObservation, error) {
	target.samples = true
	if p.fault != nil {
		start := &p.fault.start
		target.installations = start.installations
		if start.destination == nil {
			target.previous = append(target.previous, *start)
			target.installations++
		} else {
			target.id = start.id
			target.unchanged = start
			target.destination = start.destination
			target.excludeDestination = start.destinationID
		}
	} else if target.installations == 0 {
		target.installations = 1
	}
	err := p.read("strict growth "+target.String(), func(ctx context.Context) (bool, error) {
		obs, ready, err := p.observeService(ctx, k.currentMonitor, target)
		if !ready {
			return false, err
		}
		return p.growth.advanced(obs), nil
	})
	if err != nil {
		return serviceObservation{}, err
	}
	p.topic.f.logf("%s %s %s first after %s, growth after %s: %s %s", p.topic.name, p.name, p.recovery,
		p.growth.first.at.Sub(p.started), p.growth.latest.at.Sub(p.started), p.observed, p.growth)
	return p.growth.latest, nil
}
