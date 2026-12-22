package clients

import (
	"context"
	"time"

	"github.com/pliu/kmon/internal/fetchready"
	"github.com/pliu/kmon/pkg/config"
	"github.com/twmb/franz-go/pkg/kgo"
)

type KgoClient interface {
	Close()
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
	PollFetches(context.Context) kgo.Fetches
}

func GetFranzGoClient(cfg *config.KafkaConfig, consumeTopics ...string) (*kgo.Client, error) {
	return kgo.NewClient(clientOptions(cfg, consumeTopics)...)
}

func GetProbeClient(cfg *config.KafkaConfig, capacity int, budget time.Duration, consumeTopics ...string) (*kgo.Client, error) {
	opts := append(clientOptions(cfg, consumeTopics),
		kgo.MaxBufferedRecords(capacity),
		kgo.RecordDeliveryTimeout(budget),
		kgo.ProduceRequestTimeout(budget),
	)
	return kgo.NewClient(opts...)
}

func clientOptions(cfg *config.KafkaConfig, consumeTopics []string) []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.SeedBrokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	}

	if len(consumeTopics) > 0 {
		// Send the topic ID even when offsets are unchanged. Otherwise an
		// incremental fetch can omit it. Let the monitor see the first
		// UNKNOWN_TOPIC_ID instead of filtering transient broker errors.
		ready := new(fetchready.Signal)
		opts = append(opts, kgo.ConsumeTopics(consumeTopics...),
			kgo.WithContext(ready.Context()), kgo.WithHooks(ready),
			kgo.DisableFetchSessions(), kgo.KeepRetryableFetchErrors())
	}

	return opts
}
