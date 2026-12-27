package kmon

import "time"

// sampleSchedule counts the batch intervals the local sampler skipped. Only
// the sampling goroutine uses it. Pass the time each tick carries rather than
// the time the loop woke up, or late ticks handled together look like a gap.
type sampleSchedule struct {
	period    time.Duration
	origin    time.Time // The first tick, zero until then.
	accounted int64     // Number of the last interval covered.
}

// observe returns the batches missed since the previous tick.
func (s *sampleSchedule) observe(tick time.Time) int64 {
	if s.origin.IsZero() {
		s.origin = tick
		return 0
	}
	elapsed := tick.Sub(s.origin)
	slot := int64(elapsed / s.period)
	// Adding half a period before dividing could overflow.
	if rest := elapsed % s.period; rest >= s.period-rest {
		slot++
	}
	missed := max(0, slot-s.accounted-1)
	// A tick stamped early or late still covers one interval of its own.
	s.accounted = max(slot, s.accounted+1)
	return missed
}
