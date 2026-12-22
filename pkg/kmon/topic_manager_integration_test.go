//go:build integration

package kmon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTopicManagerMaybeReconcileTopicNoTopic(t *testing.T) {
	t.Parallel()
	topic := newIntegrationFixture(t, "missing").topics[0]
	checkDirectReconciliation(t, topic)
}

func TestTopicManagerMaybeReconcileTopicIncorrectTopic(t *testing.T) {
	t.Parallel()
	topic := newIntegrationFixture(t, "incorrect").topics[0]
	require.NoError(t, topic.createInitial(1, 1))
	checkDirectReconciliation(t, topic)
}

func checkDirectReconciliation(t *testing.T, topic *fixtureTopic) {
	t.Helper()
	tm, err := NewTopicManagerFromConfig(topic.config())
	require.NoError(t, err)
	topic.f.onClose("direct manager admin", func() error {
		tm.admClient.Close()
		return nil
	})
	tm.changeDetectedCallback = func() {}
	tm.doneReconcilingCallback = func(int) {}

	before := topic.last
	p := topic.phase("direct reconciliation", 12*time.Second)
	defer p.cancel()
	t.Logf("%s before reconciliation: %s", topic.name, p.observed)
	topic.owned = true
	if err := tm.maybeReconcileTopic(p.ctx); err != nil {
		p.lastErr = err
		require.NoError(t, p.failure("successful reconciliation", err))
	}
	require.NoError(t, p.ready(3, 1, before.ID))
	layout := p.observed
	err = p.read("manager partition count 3", func(ctx context.Context) (bool, error) {
		count, err := tm.getTopicNumPartitions(ctx)
		if err != nil {
			return false, err
		}
		p.observed = fmt.Sprintf("%s manager count=%d", layout, count)
		return count == 3, nil
	})
	require.NoError(t, err)
	t.Logf("%s after reconciliation: %s", topic.name, p.observed)
}
