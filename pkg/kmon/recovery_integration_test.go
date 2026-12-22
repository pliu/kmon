//go:build integration

package kmon

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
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
	cfg := topic.config()
	require.Zero(t, cfg.TopicReconciliationFrequencyMin)
	require.Equal(t, 100, cfg.GetSampleFrequencyMs())
	require.Equal(t, 60, cfg.GetStatsWindowSeconds())
	k, err := NewKMonFromConfig(cfg, topic.f.work)
	require.NoError(t, err)
	if k.topicManager.reconciliationInterval != time.Hour {
		k.topicManager.admClient.Close()
	}
	require.Equal(t, time.Hour, k.topicManager.reconciliationInterval)
	topic.owned = true
	topic.f.startKMon(k)

	p := topic.phase("startup", 15*time.Second)
	defer p.cancel()
	start, err := p.waitGrowth(k, serviceTarget{})
	require.NoError(t, err)
	return topic, k, start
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

	// Wait for exactly one delivery. A request already in flight can outlive
	// its context, so bound the wait for its callback by the mutation phase.
	delivery := make(chan kgo.ProduceResult, 1)
	producer.Produce(p.ctx, record, func(r *kgo.Record, err error) {
		delivery <- kgo.ProduceResult{Record: r, Err: err}
	})
	select {
	case <-p.ctx.Done():
		return nil, p.failure(want, p.ctx.Err())
	case <-p.topic.f.returned:
		return nil, p.failure(want, p.active())
	case result := <-delivery:
		if result.Err != nil {
			p.lastErr = result.Err
			return nil, p.failure(want, result.Err)
		}
		r := result.Record
		if r.Topic != p.topic.name || r.Partition != 0 || r.Offset < 0 {
			return nil, p.failure(want, fmt.Errorf("unexpected acknowledgement: %+v", r))
		}
		if err := p.active(); err != nil {
			return nil, p.failure(want, err)
		}
		p.topic.f.logf("%s marker acknowledged at partition=%d offset=%d after %s on %s", r.Topic, r.Partition, r.Offset, time.Since(p.started), p.observed)
		return r, nil
	}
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
