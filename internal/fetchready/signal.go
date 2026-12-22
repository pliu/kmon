// Package fetchready interrupts a consumer's error backoff when Kafka buffers data.
package fetchready

import (
	"context"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Signal tracks records without retaining them or polling the client. Only the
// consumer loop arms a wait, but several brokers can buffer data concurrently.
type Signal struct {
	mu       sync.Mutex
	buffered int
	wake     context.CancelFunc
}

type contextKey struct{}

// Context associates this hook with the lifetime of one subscribed client.
func (s *Signal) Context() context.Context {
	return context.WithValue(context.Background(), contextKey{}, s)
}

func FromClient(client any) *Signal {
	if c, ok := client.(interface{ Context() context.Context }); ok {
		s, _ := c.Context().Value(contextKey{}).(*Signal)
		return s
	}
	return nil
}

func (s *Signal) OnFetchRecordBuffered(*kgo.Record) {
	s.mu.Lock()
	s.buffered++
	wake := s.wake
	s.wake = nil
	s.mu.Unlock()
	if wake != nil {
		wake()
	}
}

func (s *Signal) OnFetchRecordUnbuffered(*kgo.Record, bool) {
	s.mu.Lock()
	s.buffered--
	s.mu.Unlock()
}

// UntilRecord cancels the delay if data arrived between PollFetches returning
// and arming the timer, or if it arrives while waiting.
func (s *Signal) UntilRecord(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	s.mu.Lock()
	if s.buffered > 0 {
		cancel()
	} else {
		s.wake = cancel
	}
	s.mu.Unlock()
	return ctx, func() {
		s.mu.Lock()
		s.wake = nil
		s.mu.Unlock()
		cancel()
	}
}
