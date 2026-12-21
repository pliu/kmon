package kmon

import (
	"container/heap"
	"time"
)

const failedProbesPerPartition = 8192

// All correlation state belongs to one monitor UUID and is protected by Monitor.mu.
type probeMeasurements struct {
	minTimestamp int64
	active       map[int64]*probeAttempt
	failed       failedProbeHistory
}

func (s *probeMeasurements) register(attempt *probeAttempt, now time.Time) {
	attempt.sentAt = now
	attempt.timestamp = max(now.UnixNano(), s.minTimestamp)
	s.minTimestamp = attempt.timestamp + 1
	s.active[attempt.timestamp] = attempt
}

type fetchObservation struct {
	broker  time.Time
	consume time.Time
}

func (m *Monitor) recordObservation(partition int, timestamp int64, obs fetchObservation) {
	sentAt := time.Unix(0, timestamp)
	m.b2cStats[partition].Add(obs.consume.Sub(obs.broker).Milliseconds())
	m.e2eStats[partition].Add(obs.consume.Sub(sentAt).Milliseconds())
	m.p2bStats[partition].Add(obs.broker.Sub(sentAt).Milliseconds())
	ConsumeMessageCount.WithLabelValues(m.partitionLabel(partition)).Inc()
}

// Keep the newest submitted failures by send time, regardless of callback order.
// Once evicted, older identities (including very delayed successes) stay excluded.
type failedProbeHistory struct {
	limit     int
	members   map[int64]struct{}
	times     timestampHeap
	cutoff    int64
	hasCutoff bool
}

func (h *failedProbeHistory) excludes(timestamp int64) bool {
	_, failed := h.members[timestamp]
	return failed || (h.hasCutoff && timestamp <= h.cutoff)
}

func (h *failedProbeHistory) add(timestamp int64) {
	if h.excludes(timestamp) {
		return
	}
	if h.members == nil {
		h.members = make(map[int64]struct{})
	}
	h.members[timestamp] = struct{}{}
	heap.Push(&h.times, timestamp)
	if len(h.times) > h.limit {
		h.cutoff = heap.Pop(&h.times).(int64)
		h.hasCutoff = true
		delete(h.members, h.cutoff)
	}
}

type timestampHeap []int64

func (h timestampHeap) Len() int           { return len(h) }
func (h timestampHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h timestampHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *timestampHeap) Push(v any)        { *h = append(*h, v.(int64)) }
func (h *timestampHeap) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	*h = (*h)[:last]
	return v
}
