package kmon

import (
	"context"
	"strconv"
	"testing"
	"time"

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
	testHandleConsumedRecord(t, false)
}

func TestHandleConsumedRecordMirrored(t *testing.T) {
	testHandleConsumedRecord(t, true)
}

func testHandleConsumedRecord(t *testing.T, mirror bool) {
	t.Helper()
	const partitions, messages = 3, 400
	m := NewMonitorWithClients(&MockKgoClient{}, "", &MockKgoClient{}, "test-uuid", partitions, time.Second, 5*time.Minute, mirror)
	require.Equal(t, mirror, m.isMirror)
	before := readMeasurementCounts(t)

	sent := time.Unix(1_700_000_000, 0)
	for _, key := range []string{m.instanceUUID, "foreign-uuid"} {
		for p := range partitions {
			for range messages {
				record := &kgo.Record{
					Key:       []byte(key),
					Value:     strconv.AppendInt(nil, sent.UnixNano(), 10),
					Partition: int32(p),
					Timestamp: sent.Add(time.Millisecond),
				}
				m.handleConsumedRecord(record, sent.Add(3*time.Millisecond))
				sent = sent.Add(10 * time.Millisecond)
			}
		}

		before.check(t, m, [3]int{}, [3]int{}, [3]int{messages, messages, messages})
	}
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
