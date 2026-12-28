package kmon

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Matches the pause after a failed reconciliation.
const producerAccessDelay = 5 * time.Second

type idempotentClient interface {
	clients.KgoClient
	ProducerID(context.Context) (id int64, epoch int16, err error)
}

// producerAccess owns the monitor's current producer client and makes sure that
// it has a producer ID before it gets probes. franz-go remembers a refusal for
// the life of the client and fails every later record without asking again, so
// a client that starts without Write permission would never notice a later
// grant. Until Kafka accepts one, each refused client is replaced. Kafka does
// not check this permission again once a client has its ID, so that client then
// stays for the rest of the monitor's life.
type producerAccess struct {
	newClient    func() (idempotentClient, error) // Without a subscription.
	consuming    idempotentClient                 // Client that the ordinary consumer keeps polling, nil in mirror mode.
	now          func() time.Time
	logger       *log.Logger
	topic        string
	instanceUUID string

	accepted atomic.Bool // The client no longer changes once this is set.

	mu       sync.Mutex // Held during requests, so that only one is outstanding.
	client   idempotentClient
	refusal  error     // Set while the current client is refused.
	next     time.Time // Earliest time to replace a refused client.
	reported bool
}

// producer returns the client for the next probe, or the error that refused
// it. Requests end with ctx, so each caller waits no longer than the probes
// ahead of it have left.
func (a *producerAccess) producer(ctx context.Context) (clients.KgoClient, error) {
	if a.accepted.Load() {
		return a.client, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.accepted.Load() {
		return a.client, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The probe may have expired during the wait for mu, before its context
	// is cancelled. Judge that by the clock, as the publisher does.
	if deadline, ok := ctx.Deadline(); ok && !a.now().Before(deadline) {
		return nil, context.DeadlineExceeded
	}
	if a.refusal != nil {
		if a.now().Before(a.next) {
			return nil, a.refusal
		}
		a.next = a.now().Add(producerAccessDelay)
		client, err := a.newClient()
		if err != nil {
			return nil, a.refusal
		}
		if a.client != a.consuming {
			a.client.Close()
		}
		a.client, a.refusal = client, nil
	}

	// Ask through the client itself. Another broker could refuse its own
	// request even after accepting one from somewhere else.
	_, _, err := a.client.ProducerID(ctx)
	if err == nil {
		if a.reported {
			a.logger.Info().Str("topic", a.topic).Str("uuid", a.instanceUUID).
				Msg("Kafka granted a producer ID, sending probes")
		}
		a.accepted.Store(true)
		return a.client, nil
	}
	// The client wraps every error after which it asks again. Only one that it
	// keeps is a bare Kafka error, so do not look for a wrapped one here.
	refusal, refused := err.(*kerr.Error)
	if !refused {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Let the client handle connection errors. If it is refused while
		// doing so, the next probe finds out here.
		return a.client, nil
	}
	a.refusal, a.next = refusal, a.now().Add(producerAccessDelay)
	if !a.reported {
		a.reported = true
		a.logger.Warn().Str("topic", a.topic).Str("uuid", a.instanceUUID).Err(refusal).
			Msg("Kafka refused a producer ID, check the Write permission - probes fail until it is granted")
	}
	return nil, refusal
}
