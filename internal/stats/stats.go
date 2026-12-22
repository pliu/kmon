// Copied from github.com/pliu/go-utils/stats v1.1.0.
// kmon uses local collections, exact sums and averages, and floor ranks
// with validated percentiles. The unused window merge API is omitted.

package stats

import (
	"math"
	"math/big"
	"sync"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/pliu/kmon/internal/ring"
	"github.com/pliu/kmon/internal/sorted_list"
)

type timeSource interface {
	Now() time.Time
}

// Stats tracks numeric values in a sliding window and can produce summaries.
//
// Values are held twice: in insertion order by window, so the oldest can be
// expired, and in sorted order by values, so percentiles are a rank lookup
// rather than a sort.
type Stats struct {
	mu         sync.Mutex
	values     *sorted_list.SortedList
	window     ring.Ring[measurement]
	windowSize time.Duration
	clock      timeSource
	sum        big.Int // Exact even when several int64 samples exceed the range in aggregate.
}

func NewStats(windowSize time.Duration) *Stats {
	return NewStatsWithClock(windowSize, clock.New())
}

func NewStatsWithClock(windowSize time.Duration, clk timeSource) *Stats {
	return &Stats{
		values:     sorted_list.NewSortedList(),
		windowSize: windowSize,
		clock:      clk,
	}
}

type measurement struct {
	timestamp time.Time
	value     int64
}

func (s *Stats) Add(value int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()
	s.values.Insert(value)
	s.window.Push(measurement{timestamp: now, value: value})
	s.sum.Add(&s.sum, big.NewInt(value))
	s.cleanup(now)
}

func (s *Stats) Average() (float64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanup(s.clock.Now())

	count := s.values.Len()
	if count == 0 {
		return 0, false
	}
	mean, _ := new(big.Rat).SetFrac(&s.sum, big.NewInt(int64(count))).Float64()
	return mean, true
}

func (s *Stats) Percentile(percentiles []float64) ([]int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanup(s.clock.Now())
	if len(percentiles) == 0 {
		return nil, false
	}
	for _, p := range percentiles {
		if math.IsNaN(p) || p < 0 || p > 100 {
			return nil, false
		}
	}

	count := s.values.Len()
	if count == 0 {
		return nil, false
	}

	results := make([]int64, 0, len(percentiles))
	for _, p := range percentiles {
		index := percentileRank(count-1, p)
		key, ok := s.values.GetByIndex(index)
		if !ok {
			return nil, false
		}
		results = append(results, key)
	}
	return results, true
}

// Floor last*p/100 without rounding across an integer boundary.
func percentileRank(last int, p float64) int {
	if n := int(p); p == float64(n) {
		// Keep p50 and p99 allocation-free and avoid overflowing last*n.
		return last/100*n + (last%100)*n/100
	}
	rank := new(big.Rat).SetFloat64(p)
	rank.Mul(rank, big.NewRat(int64(last), 100))
	return int(new(big.Int).Quo(rank.Num(), rank.Denom()).Int64())
}

func (s *Stats) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanup(s.clock.Now())
	return s.values.Len()
}

func (s *Stats) Values() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanup(s.clock.Now())

	if s.values == nil || s.values.Len() == 0 {
		return []int64{}
	}
	return s.values.Keys()
}

// cleanup removes measurements that are older than the window size.
func (s *Stats) cleanup(now time.Time) {
	for {
		m, ok := s.window.Front()
		if !ok || now.Sub(m.timestamp) <= s.windowSize {
			// The window is ordered by time, so the first live measurement
			// means everything behind it is live too.
			return
		}
		s.values.Delete(m.value)
		s.sum.Sub(&s.sum, big.NewInt(m.value))
		s.window.Pop()
	}
}
