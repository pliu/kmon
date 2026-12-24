package stats

import (
	"math"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/stretchr/testify/require"
)

func TestPercentileFloor(t *testing.T) {
	s := NewStats(time.Minute)
	for i := range 101 {
		s.Add(int64(i))
	}
	got, ok := s.Percentile([]float64{0, 29, 50, 57, 58, 58.9, 99, 100})
	require.True(t, ok)
	require.Equal(t, []int64{0, 29, 50, 57, 58, 58, 99, 100}, got)
}

func TestFractionalPercentileBoundary(t *testing.T) {
	s := NewStats(time.Minute)
	for i := range 10 {
		s.Add(int64(i))
	}
	// Adjacent float64 values straddle the exact rank 7 at 700/9 percent.
	below := 77.77777777777777
	above := math.Nextafter(below, math.Inf(1))
	got, ok := s.Percentile([]float64{below, above, 50, 99})
	require.True(t, ok)
	require.Equal(t, []int64{6, 7, 4, 8}, got)
}

func TestInvalidPercentile(t *testing.T) {
	s := NewStats(time.Minute)
	s.Add(42)
	for _, p := range []float64{math.NaN(), math.Inf(-1), math.Inf(1), -1, 101} {
		got, ok := s.Percentile([]float64{50, p, 99})
		require.False(t, ok, "percentile %v", p)
		require.Nil(t, got)
	}
}

func TestAverageLargeValues(t *testing.T) {
	clk := clock.NewMock()
	window := NewStatsWithClock(time.Second, clk)
	check := func(expected float64) {
		t.Helper()
		avg, ok := window.Average()
		require.True(t, ok)
		require.Equal(t, expected, avg)
	}

	window.Add(math.MaxInt64)
	window.Add(math.MaxInt64)
	check(math.MaxInt64)
	clk.Add(time.Second)
	window.Add(math.MinInt64)
	window.Add(math.MinInt64)
	check(-0.5) // Samples exactly at the cutoff still count.

	clk.Add(time.Millisecond)
	check(math.MinInt64)
	window.Add(7)
	clk.Add(time.Second)
	check(7)
}

func TestPercentileAfterExpiry(t *testing.T) {
	clk := clock.NewMock()
	s := NewStatsWithClock(time.Second, clk)
	s.Add(2)
	clk.Add(time.Second)
	for _, value := range []int64{1, 4, 3, 3} {
		s.Add(value)
	}
	require.Equal(t, []int64{1, 2, 3, 3, 4}, s.Values())
	// Removing the root moves both occurrences of its successor.
	clk.Add(time.Millisecond)
	values, ok := s.Percentile([]float64{0, 34, 67, 100})
	require.True(t, ok)
	require.Equal(t, []int64{1, 3, 3, 4}, values)
}
