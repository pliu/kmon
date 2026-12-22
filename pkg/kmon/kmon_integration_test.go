//go:build integration

package kmon

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
)

func TestKMonIntegration(t *testing.T) {
	t.Parallel()
	topic := newIntegrationFixture(t, "service").topics[0]
	input := topic.config()
	input.SampleFrequencyMs = 200
	input.TopicReconciliationFrequencyMin = 1
	data, err := json.Marshal(input)
	require.NoError(t, err)
	cfg, err := config.GetKMonConfigFromBytes(&data)
	require.NoError(t, err)

	kmon, err := NewKMonFromConfig(cfg, topic.f.work)
	require.NoError(t, err)
	kmon.topicManager.reconciliationInterval = 3 * time.Second
	topic.owned = true
	topic.f.startKMon(kmon)

	first := waitForRecovery(t, topic, kmon, "startup", true)
	baseline := managedPlacement(t, "startup", topic.last, first)

	deletion := topic.phase("explicit deletion", 8*time.Second)
	defer deletion.cancel()
	deletion.observed += fmt.Sprintf(" monitor=%p %s", first.monitor, first.stats)
	require.NoError(t, deletion.delete(false))
	t.Logf("%s deletion acknowledged after %s for %s", topic.name, time.Since(deletion.started), first)

	second := waitForRecovery(t, topic, kmon, "deletion recovery", false, first)
	recovered := managedPlacement(t, "deletion recovery", topic.last, second)
	require.Equal(t, baseline, recovered, "deletion recovery id=%s placement=%v", second.id, recovered)

	four := recreateWithFourPartitions(t, topic, kmon, first, second)
	final := waitForRecovery(t, topic, kmon, "size correction", true, first, second, four)
	corrected := managedPlacement(t, "size correction", topic.last, final)
	require.Equal(t, baseline, corrected, "size correction id=%s placement=%v", final.id, corrected)
}

func managedPlacement(t *testing.T, phase string, td kadm.TopicDetail, obs serviceObservation) [3]int32 {
	t.Helper()
	detail := phase + " " + describeTopic(td)
	require.NotZero(t, td.ID, detail)
	require.Equal(t, obs.id, td.ID, detail)

	var placement [3]int32
	require.Len(t, td.Partitions, len(placement), detail)
	for i := range placement {
		part, ok := td.Partitions[int32(i)]
		require.Truef(t, ok, "%s missing partition %d", detail, i)
		require.Len(t, part.Replicas, 1, detail)
		placement[i] = part.Replicas[0]
		require.GreaterOrEqual(t, placement[i], int32(0), detail)
		if i > 0 {
			require.Greater(t, placement[i], placement[i-1], detail)
		}
	}
	return placement
}

func waitForRecovery(t *testing.T, topic *fixtureTopic, kmon *KMon, phase string, samples bool, previous ...serviceObservation) serviceObservation {
	t.Helper()
	p := topic.phase(phase, 15*time.Second)
	defer p.cancel()
	result, err := p.waitService(kmon.currentMonitor, serviceTarget{samples: samples, previous: previous})
	require.NoError(t, err)
	t.Logf("%s %s after %s: %s", topic.name, phase, time.Since(p.started), p.observed)
	return result
}

func recreateWithFourPartitions(t *testing.T, topic *fixtureTopic, kmon *KMon, first, second serviceObservation) serviceObservation {
	t.Helper()
	p := topic.phase("four-partition fault", 8*time.Second)
	defer p.cancel()
	four := second
	err := p.withFaultGuard(&kmon.topicManager.reconcileMu, func() error {
		if err := p.waitTopic("3 ready partitions with ID "+second.id.String(), func(td kadm.TopicDetail) (bool, error) {
			return td.ID == second.id && topicReady(td, 3, 1), nil
		}); err != nil {
			return err
		}
		if m := kmon.currentMonitor(); m != second.monitor {
			return p.failure("unchanged monitor before deletion", fmt.Errorf("current monitor=%p", m))
		}
		if err := p.delete(false); err != nil {
			return err
		}
		if err := p.createFourPartitions(); err != nil {
			return err
		}
		if err := p.ready(4, 1, second.id); err != nil {
			return err
		}
		if m := kmon.currentMonitor(); m != second.monitor {
			return p.failure("unchanged monitor after recreation", fmt.Errorf("current monitor=%p", m))
		}
		four.id = topic.last.ID
		if four.id == first.id {
			return p.failure("distinct four-partition topic ID", fmt.Errorf("reused startup ID %s", first.id))
		}
		t.Logf("%s four-partition fault after %s: %s with monitor=%p %s", topic.name, time.Since(p.started), p.observed, second.monitor, second.stats)
		return nil
	})
	require.NoError(t, err, "expected monitor=%p %s", second.monitor, second.stats)
	return four
}
