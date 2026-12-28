//go:build integration

package kmon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKMonDeletionRecovery(t *testing.T) {
	t.Parallel()
	topic, k, start := startManagedService(t, "deletion")
	p := topic.phase("delete managed topic", 8*time.Second)
	defer p.cancel()
	fault, err := topic.beginFault(k, start)
	require.NoError(t, err)
	require.NoError(t, p.delete(false))

	// Automatic creation can finish before we observe absence.
	requireManagedRecovery(t, k, fault, kadm.TopicID{})
}

func TestKMonSameSizeReplacement(t *testing.T) {
	t.Parallel()
	topic, k, start := startManagedService(t, "replacement")
	p := topic.phase("same-size replacement", 8*time.Second)
	defer p.cancel()
	var fault serviceFault
	var replacement kadm.TopicID
	var marker *kgo.Record
	err := p.withFaultGuard(&k.topicManager.reconcileMu, func() error {
		if err := p.checkManagedIdentity(k, start); err != nil {
			return err
		}
		var err error
		fault, err = topic.beginFault(k, start)
		if err != nil {
			return err
		}
		if err := p.delete(false); err != nil {
			return err
		}
		configs := map[string]*string{
			"min.insync.replicas":    kadm.StringPtr("1"),
			"message.timestamp.type": kadm.StringPtr("LogAppendTime"),
		}
		if err := p.create(3, 1, configs, false); err != nil {
			return err
		}
		if err := p.ready(3, 1, start.id); err != nil {
			return err
		}
		replacement = topic.last.ID
		if p.createdID != (kadm.TopicID{}) && p.createdID != replacement {
			return p.failure("created ID "+p.createdID.String(), fmt.Errorf("metadata ID %s", replacement))
		}
		marker, err = p.writeMarker()
		if err != nil {
			return err
		}
		// Polling continues under the guard, but A must still be installed.
		if m := k.currentMonitor(); m != start.monitor || m.instanceUUID != start.stats.uuid {
			return p.failure("unchanged "+start.String(), fmt.Errorf("current monitor=%p", m))
		}
		return nil
	})
	require.NoError(t, err)

	recovered := requireManagedRecovery(t, k, fault, replacement)
	verify := topic.phase("marker persistence", 8*time.Second)
	defer verify.cancel()
	require.NoError(t, verify.checkManagedIdentity(k, recovered))
	require.NoError(t, verify.readMarker(marker))
	require.NoError(t, verify.checkManagedIdentity(k, recovered))
	t.Logf("%s marker persisted on partition=%d offset=%d after %s with %s", topic.name, marker.Partition, marker.Offset, time.Since(verify.started), recovered)
}

func startManagedService(t *testing.T, token string) (*fixtureTopic, *KMon, serviceObservation) {
	t.Helper()
	topic := newIntegrationFixture(t, token).topics[0]
	k := launchRecoveryService(t, topic, topic.config())
	p := topic.phase("startup", 15*time.Second)
	defer p.cancel()
	start, err := p.waitGrowth(k, serviceTarget{})
	require.NoError(t, err)
	return topic, k, start
}

func launchRecoveryService(t *testing.T, topic *fixtureTopic, cfg *config.KMonConfig) *KMon {
	t.Helper()
	require.Zero(t, cfg.TopicReconciliationFrequencyMin)
	require.Equal(t, 100, cfg.GetSampleFrequencyMs())
	require.Equal(t, 60, cfg.GetStatsWindowSeconds())
	k, err := NewKMonFromConfig(cfg, topic.f.work)
	require.NoError(t, err)
	if k.topicManager.reconciliationInterval != time.Hour {
		k.topicManager.admin.Close()
	}
	require.Equal(t, time.Hour, k.topicManager.reconciliationInterval)
	topic.owned = true
	topic.f.startKMon(k)
	return k
}

func requireManagedRecovery(t *testing.T, k *KMon, fault serviceFault, id kadm.TopicID) serviceObservation {
	t.Helper()
	p, err := fault.waitRecovery()
	require.NoError(t, err)
	defer p.cancel()
	recovered, err := p.waitGrowth(k, serviceTarget{id: id})
	require.NoError(t, err)
	require.NoError(t, p.checkManagedIdentity(k, recovered))
	t.Logf("%s recovered from %s to %s after %s, %s", p.topic.name, fault.start, recovered, time.Since(p.started), p.topic.f.events.snapshot())
	return recovered
}

func (p *integrationPhase) checkManagedIdentity(k *KMon, expected serviceObservation) error {
	_, err := p.waitService(k.currentMonitor, serviceTarget{
		id: expected.id, unchanged: &expected, installations: expected.installations,
	})
	return err
}

func (p *integrationPhase) writeMarker() (*kgo.Record, error) {
	const want = "acknowledged marker on partition 0"
	deadline, _ := p.ctx.Deadline()
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(p.topic.f.seeds...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProduceRequestTimeout(time.Until(deadline)),
	)
	if err != nil {
		return nil, p.failure(want, err)
	}
	defer producer.Close()
	record := &kgo.Record{
		Topic: p.topic.name, Partition: 0,
		Key: []byte("marker-" + uuid.NewString()), Value: []byte(uuid.NewString()),
	}

	ack, err := deliverOne(p.ctx, producer, record, p.topic.f.returned)
	if activeErr := p.active(); activeErr != nil {
		return nil, p.failure(want, activeErr)
	}
	if err != nil {
		p.lastErr = err
		return nil, p.failure(want, err)
	}
	p.topic.f.logf("%s marker acknowledged at partition=%d offset=%d after %s on %s", ack.Topic, ack.Partition, ack.Offset, time.Since(p.started), p.observed)
	return ack, nil
}

func (p *integrationPhase) readMarker(marker *kgo.Record) error {
	want := fmt.Sprintf("marker partition=%d offset=%d key=%q value=%q", marker.Partition, marker.Offset, marker.Key, marker.Value)
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(p.topic.f.seeds...),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			p.topic.name: {marker.Partition: kgo.NewOffset().At(marker.Offset)},
		}),
	)
	if err != nil {
		return p.failure(want, err)
	}
	defer reader.Close()
	return p.poll(want, func() (bool, error) {
		fetches := reader.PollRecords(p.ctx, 1)
		if err := fetches.Err(); err != nil {
			p.lastErr = err
			return false, err
		}
		records := fetches.Records()
		if len(records) == 0 {
			return false, nil
		}
		got := records[0]
		if got.Topic != marker.Topic || got.Partition != marker.Partition || got.Offset != marker.Offset ||
			!bytes.Equal(got.Key, marker.Key) || !bytes.Equal(got.Value, marker.Value) {
			return false, fmt.Errorf("got topic=%s partition=%d offset=%d key=%q value=%q", got.Topic, got.Partition, got.Offset, got.Key, got.Value)
		}
		return true, nil
	})
}

func TestKMonMirrorDestinationRecovery(t *testing.T) {
	t.Parallel()
	f := newIntegrationFixture(t, "source", "destination")
	source, dest := f.topics[0], f.topics[1]
	require.NotEqual(t, source.name, dest.name)
	d1 := createMirrorDestination(t, f.work, dest, kadm.TopicID{})

	cfg := source.config()
	cfg.ConsumerKafkaConfig = &config.KafkaConfig{SeedBrokers: f.seeds}
	cfg.ConsumerMonitoringTopic = dest.name
	k := launchRecoveryService(t, source, cfg)
	startup := source.phase("mirror startup", 15*time.Second)
	defer startup.cancel()
	target := serviceTarget{destination: dest, destinationID: d1, installations: 1}
	start, err := startup.waitService(k.currentMonitor, target)
	require.NoError(t, err)
	// A refused producer can still be replaced. The accepted one is final.
	access := start.monitor.producerAccess
	require.NoError(t, startup.poll("accepted producer", func() (bool, error) { return access.accepted.Load(), nil }))
	producer := access.client
	require.NotNil(t, producer)
	target.id, target.unchanged = start.id, &start
	before := relayUntilGrowth(t, startup, k, target, 0)
	_, err = startup.waitService(k.currentMonitor, target)
	require.NoError(t, err)
	require.Same(t, producer, access.client)
	t.Logf("before deletion %s producer=%p %s", start, producer, f.events.snapshot())

	remove := dest.phase("delete mirror destination", 8*time.Second)
	defer remove.cancel()
	fault, err := source.beginFault(k, start)
	require.NoError(t, err)
	require.NoError(t, remove.delete(false))
	absent := target
	absent.destinationAbsent = true
	check := source.phaseWithParent(remove.ctx, "confirm destination absence", 8*time.Second)
	defer check.cancel()
	_, err = check.waitService(k.currentMonitor, absent)
	require.NoError(t, err)

	recovery, err := fault.waitRecovery()
	require.NoError(t, err)
	defer recovery.cancel()
	_, err = recovery.waitService(k.currentMonitor, absent)
	require.NoError(t, err)
	require.Same(t, producer, access.client)

	target.destinationID = createMirrorDestination(t, recovery.ctx, dest, d1)
	// Even if every D1 write was still buffered, it cannot supply this baseline.
	target.minConsume = before.copies + 1
	after := relayUntilGrowth(t, recovery, k, target, before.next)
	require.Greater(t, after.next, before.next)
	final, err := recovery.waitService(k.currentMonitor, target)
	require.NoError(t, err)
	require.Same(t, producer, final.monitor.producerAccess.client)
	t.Logf("after recreation %s producer=%p %s", final, producer, f.events.snapshot())
}

func createMirrorDestination(t *testing.T, parent context.Context, dest *fixtureTopic, previous kadm.TopicID) kadm.TopicID {
	t.Helper()
	p := dest.phaseWithParent(parent, "create mirror destination", 8*time.Second)
	defer p.cancel()
	p.deletedID = previous
	require.NoError(t, p.create(3, 3, nil, previous == (kadm.TopicID{})))
	require.NoError(t, p.ready(3, 3, previous))
	if p.createdID != (kadm.TopicID{}) {
		require.Equal(t, p.createdID, dest.last.ID)
	}
	return dest.last.ID
}

type mirrorRelay struct {
	stop   context.CancelFunc
	worker *fixtureWorker
	// Only the worker updates these. Read them after joining.
	next   int64
	copies int
}

func newRelayClient(seeds []string, source string, next int64) (*kgo.Client, error) {
	offset := kgo.NewOffset().AtStart()
	if next != 0 {
		offset = kgo.NewOffset().At(next)
	}
	return kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{source: {1: offset}}),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		// A broker can still be applying the creation seen by the admin.
		// Allow metadata refresh within the first delivery's deadline.
		kgo.MetadataMinAge(250*time.Millisecond),
		kgo.RecordDeliveryTimeout(5*time.Second),
		kgo.ProduceRequestTimeout(5*time.Second),
	)
}

func relayUntilGrowth(t *testing.T, p *integrationPhase, k *KMon, target serviceTarget, next int64) *mirrorRelay {
	t.Helper()
	f := p.topic.f
	client, err := newRelayClient(f.seeds, p.topic.name, next)
	require.NoError(t, err)
	relay := f.startRelay(client, p.topic.name, target.destination.name, target.unchanged.stats.uuid, next)
	p.worker = relay.worker
	_, err = p.waitGrowth(k, target)
	require.NoError(t, err)
	p.worker = nil
	require.NoError(t, relay.stopAndJoin(p.ctx))
	require.Positive(t, relay.copies)
	t.Logf("relay %s[1] to %s[2] ID=%s from=%d next=%d copies=%d", p.topic.name, target.destination.name, target.destinationID, next, relay.next, relay.copies)
	return relay
}

func (f *integrationFixture) startRelay(client clients.KgoClient, source, dest, uuid string, next int64) *mirrorRelay {
	poll, stop := context.WithCancel(f.work)
	r := &mirrorRelay{stop: stop, next: next}
	r.worker = f.run("relay "+source+" to "+dest, func() error {
		defer client.Close()
		defer stop()
		for poll.Err() == nil {
			batch := client.PollFetches(poll)
			for _, failure := range batch.Errors() {
				if poll.Err() != nil && errors.Is(failure.Err, poll.Err()) {
					continue
				}
				return fmt.Errorf("poll %s[%d]: %w", failure.Topic, failure.Partition, failure.Err)
			}
			for _, record := range batch.Records() {
				if poll.Err() != nil {
					return nil
				}
				if record.Topic != source || record.Partition != 1 || record.Offset < r.next {
					return fmt.Errorf("expected %s[1] at or after %d, got %s[%d] offset %d", source, r.next, record.Topic, record.Partition, record.Offset)
				}
				if string(record.Key) != uuid {
					continue
				}
				// Stopping admission cancels only the poll. Settle the single
				// outstanding delivery before saving the restart position.
				if err := deliverMirrorCopy(f.work, client, dest, record); err != nil {
					return fmt.Errorf("copy source offset %d: %w", record.Offset, err)
				}
				r.next = record.Offset + 1
				r.copies++
			}
		}
		return nil
	})
	return r
}

func (r *mirrorRelay) stopAndJoin(parent context.Context) error {
	r.stop()
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	select {
	case <-r.worker.done:
		return r.worker.err
	case <-ctx.Done():
		return fmt.Errorf("joining %s: %w", r.worker.name, ctx.Err())
	}
}

func deliverMirrorCopy(parent context.Context, client clients.KgoClient, dest string, source *kgo.Record) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	record := &kgo.Record{Topic: dest, Partition: 2, Key: source.Key, Value: source.Value}
	_, err := deliverOne(ctx, client, record, nil)
	return err
}

// Capture the destination before Produce takes ownership of the record.
// A callback can arrive after the phase or its owner has finished.
func deliverOne(ctx context.Context, client clients.KgoClient, record *kgo.Record, ownerDone <-chan struct{}) (*kgo.Record, error) {
	topic, partition := record.Topic, record.Partition
	done := make(chan kgo.ProduceResult, 1)
	client.Produce(ctx, record, func(r *kgo.Record, err error) {
		done <- kgo.ProduceResult{Record: r, Err: err}
	})
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("unconfirmed delivery: %w", ctx.Err())
	case <-ownerDone:
		return nil, errors.New("owner returned before delivery")
	case result := <-done:
		if result.Err != nil {
			return nil, result.Err
		}
		ack := result.Record
		if ack == nil || ack.Topic != topic || ack.Partition != partition || ack.Offset < 0 {
			return nil, fmt.Errorf("unexpected destination acknowledgement: %+v", ack)
		}
		return ack, ctx.Err()
	}
}
