package kmon

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

const samplingPeriod = 100 * time.Millisecond

func TestSampleSchedule(t *testing.T) {
	t.Run("arithmetic", testScheduleArithmetic)
	t.Run("period", testSamplePeriod)
	t.Run("gap", testSamplingGap)
	t.Run("full partition", testSamplingFullPartition)
	t.Run("long warmup", testSamplingWarmup)
	t.Run("tick after cancellation", testTickAfterCancel)
	t.Run("cancelled during batch", testCancelDuringBatch)
	t.Run("replacement", testSamplingReplacement)
}

func testScheduleArithmetic(t *testing.T) {
	const ms = time.Millisecond
	steady := make([]time.Duration, 1000)
	jitter := make([]time.Duration, 1000)
	for i := range steady {
		steady[i] = time.Duration(i) * samplingPeriod
		jitter[i] = steady[i]
		if i > 0 {
			jitter[i] += []time.Duration{-40 * ms, 40 * ms}[i%2]
		}
	}
	longest := time.Duration(math.MaxInt64/int64(ms)) * ms
	third := time.Duration(math.MaxInt64 / 3)

	for _, tc := range []struct {
		name   string
		period time.Duration
		ticks  []time.Duration // Since the first tick.
		missed map[int]int64   // By tick index, zero when absent.
	}{
		{"steady", samplingPeriod, steady, nil},
		{"jitter", samplingPeriod, jitter, nil},
		{"gap", samplingPeriod, []time.Duration{0, 100 * ms, 2200 * ms, 2300 * ms}, map[int]int64{2: 20}},
		{"two late ticks", samplingPeriod, []time.Duration{0, 100 * ms, 350 * ms, 360 * ms, 500 * ms}, map[int]int64{2: 2}},
		{"stamped late", samplingPeriod, []time.Duration{0, 100 * ms, 260 * ms, 300 * ms, 400 * ms, 1000 * ms}, map[int]int64{2: 1, 5: 4}},
		{"earlier than predecessor", samplingPeriod, []time.Duration{0, 100 * ms, 90 * ms, 200 * ms, 300 * ms}, nil},
		{"earlier than origin", samplingPeriod, []time.Duration{0, -90 * ms, 100 * ms, 200 * ms}, nil},
		{"longest period", longest, []time.Duration{0, longest}, nil},
		{"end of duration range", third, []time.Duration{0, 3 * third}, map[int]int64{1: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origin := time.Now()
			schedule := sampleSchedule{period: tc.period}
			var covered int64
			for i, since := range tc.ticks {
				missed := schedule.observe(origin.Add(since))
				require.Equal(t, tc.missed[i], missed, "tick %d", i)
				covered += missed + 1
			}
			elapsed := tc.ticks[len(tc.ticks)-1]
			require.InDelta(t, float64(elapsed)/float64(tc.period)+1, covered, 1)
		})
	}
}

func testSamplePeriod(t *testing.T) {
	read := func() float64 {
		var metric dto.Metric
		require.NoError(t, samplePeriod.Write(&metric))
		return metric.GetGauge().GetValue()
	}
	cfg := config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
		ProducerMonitoringTopic: "probe",
	}
	for _, tc := range []struct {
		periodMs int
		want     float64
	}{{250, 0.25}, {0, 0.1}} {
		valid := cfg
		valid.SampleFrequencyMs = tc.periodMs
		k, err := NewKMonFromConfig(&valid, context.Background())
		require.NoError(t, err)
		t.Cleanup(k.topicManager.admin.Close)
		require.Equal(t, tc.want, read())

		// One fails before the topic manager is built, the other inside it.
		badWindow, badTopic := cfg, cfg
		badWindow.SampleFrequencyMs, badWindow.StatsWindowSeconds = 7, -1
		badTopic.SampleFrequencyMs, badTopic.ProducerMonitoringTopic = 7, "bad/name"
		for _, invalid := range []config.KMonConfig{badWindow, badTopic} {
			_, err := NewKMonFromConfig(&invalid, context.Background())
			require.Error(t, err)
			require.Equal(t, tc.want, read())
		}
	}
}

type batchCounts struct{ delivered, missed int }

func readBatches(t *testing.T) batchCounts {
	t.Helper()
	return batchCounts{readCounter(t, sampleBatches), readCounter(t, missedSampleBatches)}
}

func (before batchCounts) check(t *testing.T, delivered, missed int) {
	t.Helper()
	require.Equal(t, batchCounts{before.delivered + delivered, before.missed + missed}, readBatches(t))
}

// samplingRun drives the real Start. Probes succeed inline unless a test
// changes the client's mode. Tick times are unrelated to the monitor's clock.
type samplingRun struct {
	*monitorHarness
	ticker *controlledTicker
	last   time.Time
}

func newSamplingRun(t *testing.T) *samplingRun {
	t.Helper()
	h := newMonitorHarness(t, false)
	h.producer.mode = [3]submissionMode{}
	h.monitor.sampleFrequency = samplingPeriod
	useManualClock(h.monitor)
	controlAgeTicker(h.monitor)
	controlQuantileTicker(h.monitor)
	return &samplingRun{h, controlTicker(&h.monitor.clock.sampleTicker), time.Now()}
}

// warmUp takes the initial batch and returns once the sample loop is running.
func (r *samplingRun) warmUp(t *testing.T) {
	t.Helper()
	require.Equal(t, 3*time.Second, await(t, r.warming))
	r.producer.takeProbes(t, 3)
	r.timer.Reset(0)
	require.Equal(t, samplingPeriod, await(t, r.ticker.started))
}

// send returns once the loop has accepted the tick, before it is handled.
func (r *samplingRun) send(t *testing.T, after time.Duration) {
	t.Helper()
	r.last = r.last.Add(after)
	r.ticker.tick(t, r.last)
}

// deliver waits for the delivered count, the last effect of a tick.
func (r *samplingRun) deliver(t *testing.T, after time.Duration, missed int) {
	t.Helper()
	before := readBatches(t)
	r.send(t, after)
	require.Eventually(t, func() bool {
		return readCounter(t, sampleBatches) != before.delivered
	}, 2*time.Second, time.Millisecond)
	before.check(t, 1, missed)
}

func testSamplingGap(t *testing.T) {
	r := newSamplingRun(t)
	before, causes := readBatches(t), gatherFailureCauses(t)
	done := r.start(t)
	r.warmUp(t)
	for _, tick := range []struct {
		after  time.Duration
		missed int
	}{
		{samplingPeriod, 0}, {samplingPeriod, 0}, {2100 * time.Millisecond, 20}, {samplingPeriod, 0},
	} {
		r.deliver(t, tick.after, tick.missed)
		r.producer.takeProbes(t, 3)
	}
	r.cancel()
	await(t, done)
	await(t, r.ticker.stopped)
	// The initial batch and four ticks, with nothing replayed after the gap.
	r.producer.requireClosed(t, [3]int{5, 5, 5})
	before.check(t, 4, 20)
	causes.check(t, r.monitor, nil)
}

func testSamplingFullPartition(t *testing.T) {
	r := newSamplingRun(t)
	r.producer.mode[1] = holdCallback
	r.monitor.partitionLimit = 2
	causes := gatherFailureCauses(t)
	r.start(t)
	r.warmUp(t)
	r.deliver(t, samplingPeriod, 0)
	r.producer.takeProbes(t, 3)
	causes.check(t, r.monitor, nil)

	r.deliver(t, samplingPeriod, 0)
	r.producer.takeProbes(t, 2)
	causes.check(t, r.monitor, failureSnapshot{1: {rejections: 1}})
	// Only the attempt after the gap is rejected, not the 20 missed ones.
	r.deliver(t, 2100*time.Millisecond, 20)
	r.producer.takeProbes(t, 2)
	causes.check(t, r.monitor, failureSnapshot{1: {rejections: 2}})
}

func testSamplingWarmup(t *testing.T) {
	r := newSamplingRun(t)
	before := readBatches(t)
	r.start(t)
	r.warmUp(t)
	before.check(t, 0, 0)
	r.deliver(t, time.Hour, 0)
}

// cancelledContext can report cancellation before its Done channel closes, so
// the sample loop is certain to pick the tick.
type cancelledContext struct {
	context.Context
	cancelled atomic.Bool
}

func (c *cancelledContext) Err() error {
	if c.cancelled.Load() {
		return context.Canceled
	}
	return c.Context.Err()
}

func testTickAfterCancel(t *testing.T) {
	r := newSamplingRun(t)
	ctx := &cancelledContext{Context: r.ctx}
	r.ctx = ctx
	done := r.start(t)
	r.warmUp(t)
	r.deliver(t, samplingPeriod, 0)
	r.producer.takeProbes(t, 3)

	before := readBatches(t)
	ctx.cancelled.Store(true)
	r.send(t, time.Hour)
	r.send(t, time.Hour) // Accepted only after the first one is handled.
	r.cancel()
	await(t, done)
	before.check(t, 0, 0)
	r.producer.requireClosed(t, [3]int{2, 2, 2})
}

func testCancelDuringBatch(t *testing.T) {
	r := newSamplingRun(t)
	var armed atomic.Bool
	now := r.monitor.clock.now
	r.monitor.clock.now = func() time.Time {
		if armed.Load() {
			r.cancel()
		}
		return now()
	}
	done := r.start(t)
	r.warmUp(t)
	r.deliver(t, samplingPeriod, 0)
	r.producer.takeProbes(t, 3)

	// Nothing else reads the clock until partition 0 is admitted.
	before := readBatches(t)
	armed.Store(true)
	r.send(t, samplingPeriod)
	await(t, done)
	before.check(t, 0, 0)
}

func testSamplingReplacement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	k := &KMon{rootCtx: ctx, topicManager: &TopicManager{}}
	stop := sync.OnceFunc(func() {
		cancel()
		runPromptly(t, k.monitorWG.Wait)
	})
	t.Cleanup(stop)
	install := func() *samplingRun {
		r := newSamplingRun(t)
		k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return r.monitor, nil }
		k.doneReconcilingCallback(3)
		r.warmUp(t)
		return r
	}

	before := readBatches(t)
	first := install()
	first.deliver(t, samplingPeriod, 0)
	first.deliver(t, 2100*time.Millisecond, 20)
	k.changeDetectedCallback()
	await(t, first.ticker.stopped)

	next := install()
	next.last = first.last
	next.deliver(t, time.Hour, 0)
	next.deliver(t, 300*time.Millisecond, 2)
	stop()
	before.check(t, 4, 22)
}
