//go:build integration

package kmon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

func TestKMonIntegration(t *testing.T) {
	t.Parallel()
	f := newIntegrationFixture(t, "service")
	input := f.config()
	input.SampleFrequencyMs = 200
	input.TopicReconciliationFrequencyMin = 1
	data, err := json.Marshal(input)
	require.NoError(t, err)
	cfg, err := config.GetKMonConfigFromBytes(&data)
	require.NoError(t, err)

	kmon, err := NewKMonFromConfig(cfg, f.work)
	require.NoError(t, err)
	kmon.topicManager.reconciliationInterval = 20 * time.Second
	f.owned = true
	f.start("KMon", kmon.Start, kmon.monitorWG.Wait)

	first := waitForManagedTopic(t, f, kmon, "startup", nil)
	f.sampleDelay(t, 15*time.Second)
	checkServiceSamples(t, kmon, first)

	deletion := f.phase(f.work, "explicit deletion", 8*time.Second)
	defer deletion.cancel()
	require.NoError(t, deletion.delete(false))
	second := waitForManagedTopic(t, f, kmon, "deletion recovery", first)
	recreateWithFourPartitions(t, f, kmon, second)

	f.sampleDelay(t, 25*time.Second)
	third := waitForManagedTopic(t, f, kmon, "size correction", second)
	checkServiceSamples(t, kmon, third)
}

func checkServiceSamples(t *testing.T, kmon *KMon, m *Monitor) {
	t.Helper()
	for partition := range 3 {
		require.Greater(t, m.e2eStats[partition].Len(), 0)
		require.Greater(t, m.b2cStats[partition].Len(), 0)
		require.Greater(t, m.p2bStats[partition].Len(), 0)
		require.Greater(t, m.producerAckStats[partition].Len(), 0)
	}
	require.Same(t, m, kmon.currentMonitor())
}

func waitForManagedTopic(t *testing.T, f *integrationFixture, kmon *KMon, phase string, previous *Monitor) *Monitor {
	t.Helper()
	// The running manager still reconciles every 20 seconds. Use the
	// remaining work deadline for automatic recovery.
	p := f.phase(f.work, phase, 60*time.Second)
	defer p.cancel()
	oldID := f.last.ID
	oldUUID := ""
	if previous != nil {
		oldUUID = previous.instanceUUID
	}
	var current *Monitor
	want := fmt.Sprintf("3 ready partitions, one replica, new ID after %s and monitor after %q", oldID, oldUUID)
	err := p.read(want, func(ctx context.Context) (bool, error) {
		current = kmon.currentMonitor()
		td, err := p.observeTopic(ctx)
		if err != nil {
			return false, err
		}
		if current == nil {
			p.observed += " monitor=nil"
			return false, nil
		}
		p.observed += " monitor=" + current.instanceUUID
		if current != kmon.currentMonitor() {
			p.observed += " changed during read"
			return false, nil
		}
		replaced := current != previous && current.instanceUUID != "" && current.instanceUUID != oldUUID
		return replaced && td.ID != oldID && topicReady(td, 3, 1), nil
	})
	require.NoError(t, err)
	t.Logf("%s %s: %s", f.topic, phase, p.observed)
	return current
}

func recreateWithFourPartitions(t *testing.T, f *integrationFixture, kmon *KMon, second *Monitor) {
	t.Helper()
	p := f.phase(f.work, "four-partition fault", 8*time.Second)
	defer p.cancel()
	mu := &kmon.topicManager.reconcileMu
	locked := false
	defer func() {
		if locked {
			mu.Unlock()
		}
	}()
	p.observed = "reconciliation busy"
	require.NoError(t, p.poll("reconciliation lock", func() (bool, error) {
		locked = mu.TryLock()
		return locked, nil
	}))
	require.Same(t, second, kmon.currentMonitor())
	oldID := f.last.ID
	require.NoError(t, p.waitTopic("restored topic "+oldID.String(), func(td kadm.TopicDetail) (bool, error) {
		return td.ID == oldID && topicReady(td, 3, 1), nil
	}))
	require.NoError(t, p.delete(false))
	configs := map[string]*string{"min.insync.replicas": kadm.StringPtr("1")}
	require.NoError(t, p.poll("create four partitions", func() (bool, error) {
		p.setWriteTimeout()
		_, err := f.admin.CreateTopic(p.ctx, 4, 1, configs, f.topic)
		p.lastErr = err
		if errors.Is(err, kerr.TopicAlreadyExists) {
			return false, nil
		}
		return err == nil, err
	}))
	require.NoError(t, p.ready(4, 1, oldID))
	require.Same(t, second, kmon.currentMonitor())
	t.Logf("%s four-partition fault: %s", f.topic, p.observed)
}
