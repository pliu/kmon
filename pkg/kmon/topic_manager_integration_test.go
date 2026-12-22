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
	f := newIntegrationFixture(t, "missing")
	checkDirectReconciliation(t, f)
}

func TestTopicManagerMaybeReconcileTopicIncorrectTopic(t *testing.T) {
	t.Parallel()
	f := newIntegrationFixture(t, "incorrect")
	require.NoError(t, f.createInitial(1, 1))
	checkDirectReconciliation(t, f)
}

func checkDirectReconciliation(t *testing.T, f *integrationFixture) {
	t.Helper()
	tm, err := NewTopicManagerFromConfig(f.config())
	require.NoError(t, err)
	t.Cleanup(func() {
		f.cancel()
		tm.admClient.Close()
	})
	tm.changeDetectedCallback = func() {}
	tm.doneReconcilingCallback = func(int) {}

	before := f.last
	p := f.phase(f.work, "direct reconciliation", 12*time.Second)
	defer p.cancel()
	t.Logf("%s before reconciliation: %s", f.topic, p.observed)
	f.owned = true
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
	t.Logf("%s after reconciliation: %s", f.topic, p.observed)
}
