package kmon

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/pliu/kmon/internal/stats"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// MockKgoClient is a mock implementation of the KgoClient interface
type MockKgoClient struct {
	clients.KgoClient
}

func (m *MockKgoClient) Produce(context.Context, *kgo.Record, func(*kgo.Record, error)) {}

func (m *MockKgoClient) PollFetches(ctx context.Context) kgo.Fetches {
	return kgo.Fetches{}
}

func (m *MockKgoClient) Close() {}

func TestHandleConsumedRecord(t *testing.T) {
	// Create a Monitor instance with mock clients
	partitions := 3
	numMsgs := 400
	m := NewMonitorWithClients(&MockKgoClient{}, "", &MockKgoClient{}, "test-uuid", partitions, time.Duration(1), time.Duration(5)*time.Minute, false)

	// Create a stats object to record the latency of the handleConsumedRecord function
	handleConsumedRecordStats := stats.NewStatsWithClock(1*time.Second, clock.NewMock())

	// Handle multiple records for multiple partitions
	for p := range partitions {
		for range numMsgs {
			latency := time.Duration(rand.Intn(1000)) * time.Millisecond
			sentAt := time.Now().Add(-latency)
			record := &kgo.Record{
				Key:       []byte("test-uuid"),
				Value:     []byte(fmt.Sprintf("%d", sentAt.UnixNano())),
				Partition: int32(p),
			}
			start := time.Now()
			m.handleConsumedRecord(record, start)
			handleConsumedRecordStats.Add(time.Since(start).Nanoseconds())
		}
	}

	// Check if the E2E latency metric has been updated for each partition
	for partition := range partitions {
		require.Equal(t, m.e2eStats[partition].Len(), numMsgs)
		require.Equal(t, m.b2cStats[partition].Len(), numMsgs)
		require.Equal(t, m.p2bStats[partition].Len(), numMsgs)
	}

	// Print the stats of the handleConsumedRecord function
	avg, ok := handleConsumedRecordStats.Average()
	require.True(t, ok)
	percentiles, ok := handleConsumedRecordStats.Percentile([]float64{50, 99})
	require.True(t, ok)
	t.Logf("Average latency: %.2fns", avg)
	t.Logf("Median latency: %dns", percentiles[0])
	t.Logf("p99 latency: %dns", percentiles[1])

	unusedTime := time.Now()
	for p := range partitions {
		for range numMsgs {
			latency := time.Duration(rand.Intn(1000)) * time.Millisecond
			sentAt := time.Now().Add(-latency)
			record := &kgo.Record{
				Key:       []byte("test-uuid2"),
				Value:     []byte(fmt.Sprintf("%d", sentAt.UnixNano())),
				Partition: int32(p),
			}
			m.handleConsumedRecord(record, unusedTime)
		}
	}

	for partition := range partitions {
		require.Equal(t, m.e2eStats[partition].Len(), numMsgs)
		require.Equal(t, m.b2cStats[partition].Len(), numMsgs)
		require.Equal(t, m.p2bStats[partition].Len(), numMsgs)
	}
}

func TestHandleConsumedRecordMirrored(t *testing.T) {
	// Create a Monitor instance with mock clients
	partitions := 3
	numMsgs := 400
	m := NewMonitorWithClients(&MockKgoClient{}, "", &MockKgoClient{}, "test-uuid", partitions, time.Duration(1), time.Duration(5)*time.Minute, true)

	// Create a stats object to record the latency of the handleConsumedRecord function
	handleConsumedRecordStats := stats.NewStatsWithClock(1*time.Second, clock.NewMock())

	// Handle multiple records for multiple partitions
	for p := range partitions {
		for range numMsgs {
			latency := time.Duration(rand.Intn(1000)) * time.Millisecond
			sentAt := time.Now().Add(-latency)
			record := &kgo.Record{
				Key:       []byte("test-uuid"),
				Value:     []byte(fmt.Sprintf("%d", sentAt.UnixNano())),
				Partition: int32(p),
			}
			start := time.Now()
			m.handleConsumedRecord(record, start)
			handleConsumedRecordStats.Add(time.Since(start).Nanoseconds())
		}
	}

	// Check if the E2E latency metric has been updated for each partition
	require.Equal(t, len(m.e2eStats), 1)
	require.Equal(t, len(m.b2cStats), 1)
	require.Equal(t, len(m.p2bStats), 1)
	require.Equal(t, m.e2eStats[0].Len(), partitions*numMsgs)
	require.Equal(t, m.b2cStats[0].Len(), partitions*numMsgs)
	require.Equal(t, m.p2bStats[0].Len(), partitions*numMsgs)

	// Print the stats of the handleConsumedRecord function
	avg, ok := handleConsumedRecordStats.Average()
	require.True(t, ok)
	percentiles, ok := handleConsumedRecordStats.Percentile([]float64{50, 99})
	require.True(t, ok)
	t.Logf("Average latency: %.2fns", avg)
	t.Logf("Median latency: %dns", percentiles[0])
	t.Logf("p99 latency: %dns", percentiles[1])

	unusedTime := time.Now()
	for p := range partitions {
		for range numMsgs {
			latency := time.Duration(rand.Intn(1000)) * time.Millisecond
			sentAt := time.Now().Add(-latency)
			record := &kgo.Record{
				Key:       []byte("test-uuid2"),
				Value:     []byte(fmt.Sprintf("%d", sentAt.UnixNano())),
				Partition: int32(p),
			}
			m.handleConsumedRecord(record, unusedTime)
		}
	}

	require.Equal(t, m.e2eStats[0].Len(), partitions*numMsgs)
	require.Equal(t, m.b2cStats[0].Len(), partitions*numMsgs)
	require.Equal(t, m.p2bStats[0].Len(), partitions*numMsgs)
}

func TestPublishProbeBatch(t *testing.T) {
	testHealthyBatches(t, false)
}

func TestPublishProbeBatchMirrored(t *testing.T) {
	testHealthyBatches(t, true)
}

func testHealthyBatches(t *testing.T, mirror bool) {
	client := newProbeClient()
	m := NewMonitorWithClients(client, "test-topic", client, "test-uuid", 3, time.Second, 5*time.Minute, mirror)
	before := readProduceCounts(t)
	ctx, stop := startTestPublisher(t, m)

	for round := 1; round <= 3; round++ {
		m.publishProbeBatch(ctx)
		records := client.takeProbes(t, 3)
		for p := range 3 {
			require.Contains(t, records, p)
			record := records[p].record
			require.Equal(t, "test-topic", record.Topic)
			require.Equal(t, int32(p), record.Partition)
			require.Equal(t, "test-uuid", string(record.Key))
			timestamp, err := strconv.ParseInt(string(record.Value), 10, 64)
			require.NoError(t, err)
			require.InDelta(t, time.Now().UnixNano(), timestamp, float64(time.Second))
		}
		requireProduceDeltas(t, m, before, [3]int{round, round, round}, [3]int{})
	}
	stop()
	client.requireClosed(t, [3]int{3, 3, 3})
}
