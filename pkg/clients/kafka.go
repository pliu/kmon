package clients

import (
	"context"
	"time"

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
		opts = append(opts, kgo.ConsumeTopics(consumeTopics...))
	}

	return opts
}
