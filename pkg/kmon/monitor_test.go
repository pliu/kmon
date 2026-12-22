package kmon

import (
	"context"

	"github.com/pliu/kmon/pkg/clients"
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
