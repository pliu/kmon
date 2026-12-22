package kmon

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/internal/set"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// TODO: Figure out how topic manager manages topics across clusters for cross-cluster measurement
type TopicManager struct {
	reconcileMu             sync.Mutex
	client                  *kgo.Client
	admClient               *kadm.Client
	writes                  kmsg.Requestor
	deleteByName            func(context.Context, string) (kadm.DeleteTopicResponse, error)
	listTopics              func(context.Context, ...string) (kadm.TopicDetails, error)
	listBrokers             func(context.Context) (kadm.BrokerDetails, error)
	metadataDelay           func(context.Context, time.Duration) error
	topicName               string
	reconciliationInterval  time.Duration
	previousBrokerSet       *set.Set[int32]
	changeDetectedCallback  func()
	doneReconcilingCallback func(int)

	// Only the serialized pass owns these fields. An accepted create can
	// advance previousBrokerSet before the new monitor is installed.
	applied         topicObservation
	appliedBrokers  *set.Set[int32]
	seenTopicID     bool
	reconciling     bool
	intendedBrokers *set.Set[int32]
	removalID       kadm.TopicID
}

func NewTopicManagerFromConfig(cfg *config.KMonConfig) (*TopicManager, error) {
	client, err := clients.GetFranzGoClient(cfg.ProducerKafkaConfig)
	if err != nil {
		return nil, err
	}

	admin := kadm.NewClient(client)
	return &TopicManager{
		client:                 client,
		admClient:              admin,
		writes:                 client,
		deleteByName:           admin.DeleteTopic,
		listTopics:             admin.ListTopics,
		listBrokers:            admin.ListBrokers,
		metadataDelay:          waitForDelay,
		topicName:              cfg.ProducerMonitoringTopic,
		reconciliationInterval: time.Duration(cfg.GetTopicReconciliationFrequencyMin()) * time.Minute,
	}, nil
}

func (tm *TopicManager) Start(ctx context.Context) {
	defer tm.admClient.Close()

	ticker := time.NewTicker(tm.reconciliationInterval)
	defer ticker.Stop()
	tm.run(ctx, ticker.C)
}

func (tm *TopicManager) run(ctx context.Context, ticks <-chan time.Time) {
	for ctx.Err() == nil {
		if err := tm.maybeReconcileTopic(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error().Err(err).Msg("failed to reconcile topic - retrying in 5s")
			if err := waitForDelay(ctx, 5*time.Second); err != nil {
				return
			}
			continue
		}
		select {
		case <-ctx.Done():
			log.Info().Msg("Stopping TopicManager instance")
			return
		case <-ticks:
		}
	}
}

func waitForDelay(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	return ctx.Err()
}

func (tm *TopicManager) maybeReconcileTopic(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tm.reconcileMu.Lock()
	defer tm.reconcileMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	log.Info().Msg("Checking whether to reconcile topic")

	timeoutCtx, timeoutCancel := context.WithTimeout(ctx, 1*time.Minute)
	defer timeoutCancel()

	if err := tm.reconcileTopic(timeoutCtx); err != nil {
		if ctxErr := timeoutCtx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
			err = fmt.Errorf("%w: %w", err, ctxErr)
		}
		return fmt.Errorf("reconcile topic %q: %w", tm.topicName, err)
	}
	return timeoutCtx.Err()
}

func (tm *TopicManager) createTopic(ctx context.Context, brokerIDs *set.Set[int32]) error {
	log.Info().Msg("Creating topic")

	createTopicsRequest := kmsg.NewCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic = tm.topicName
	topic.NumPartitions = -1
	topic.ReplicationFactor = -1
	topic.Configs = tm.generateTopicConfigs()
	topic.ReplicaAssignment = tm.generatePartitionAssignment(brokerIDs)
	createTopicsRequest.Topics = append(createTopicsRequest.Topics, topic)

	if err := ctx.Err(); err != nil {
		return err
	}
	resp, err := createTopicsRequest.RequestWith(ctx, tm.writes)
	if err := tm.handleCreateResponse(resp, err, brokerIDs); err != nil {
		return fmt.Errorf("create: %w", err)
	}
	if resp.Topics[0].TopicID != (kadm.TopicID{}) {
		tm.seenTopicID = true
	}
	return ctx.Err()
}

func (tm *TopicManager) handleCreateResponse(resp *kmsg.CreateTopicsResponse, err error, brokerIDs *set.Set[int32]) error {
	if err != nil {
		return err
	}
	if resp == nil {
		return errors.New("missing create topics response")
	}
	if len(resp.Topics) != 1 {
		return fmt.Errorf("unexpected number of topics in response: %d", len(resp.Topics))
	}
	topic := resp.Topics[0]
	if topic.ErrorCode != 0 && topic.ErrorCode != kerr.TopicAlreadyExists.Code {
		err := fmt.Errorf("failed to create topic (code %d): %w", topic.ErrorCode, kerr.ErrorForCode(topic.ErrorCode))
		if topic.ErrorMessage != nil {
			return fmt.Errorf("%w: %s", err, *topic.ErrorMessage)
		}
		return err
	}

	tm.previousBrokerSet = brokerIDs

	return nil
}

func (tm *TopicManager) generateTopicConfigs() []kmsg.CreateTopicsRequestTopicConfig {
	topicConfigs := []kmsg.CreateTopicsRequestTopicConfig{}
	configs := map[string]string{
		"message.timestamp.type": "LogAppendTime",
		"min.insync.replicas":    "1",
		"retention.ms":           "1800000",
	}
	for k, v := range configs {
		topicConfig := kmsg.NewCreateTopicsRequestTopicConfig()
		topicConfig.Name = k
		topicConfig.Value = &v
		topicConfigs = append(topicConfigs, topicConfig)
	}
	return topicConfigs
}

// Partitions are given only 1 replica to avoid the leader automatically moving if the desired primary broker is down
// (this allows us to test individual brokers)
// TODO: Use more replicas for cross-cluster testing?
func (tm *TopicManager) generatePartitionAssignment(brokerIDs *set.Set[int32]) []kmsg.CreateTopicsRequestTopicReplicaAssignment {
	replicaAssignments := []kmsg.CreateTopicsRequestTopicReplicaAssignment{}
	for i, brokerID := range brokerIDs.Items() {
		replicaAssignment := kmsg.NewCreateTopicsRequestTopicReplicaAssignment()
		replicaAssignment.Partition = int32(i)
		replicaAssignment.Replicas = []int32{brokerID}
		replicaAssignments = append(replicaAssignments, replicaAssignment)
	}
	return replicaAssignments
}

func (tm *TopicManager) deleteTopic(ctx context.Context, id kadm.TopicID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == (kadm.TopicID{}) {
		if tm.seenTopicID {
			return errors.New("refusing name deletion after seeing a topic ID")
		}
		result, err := tm.deleteByName(ctx, tm.topicName)
		if err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
			return err
		}
		if result.Err != nil && !errors.Is(result.Err, kerr.UnknownTopicOrPartition) {
			return result.Err
		}
		if result.Topic != tm.topicName {
			return fmt.Errorf("unexpected deleted topic %q", result.Topic)
		}
		return ctx.Err()
	}

	req := kmsg.NewDeleteTopicsRequest()
	req.Version = 6
	req.Topics = []kmsg.DeleteTopicsRequestTopic{{TopicID: id}}
	resp, err := req.RequestWith(ctx, tm.writes)
	if err != nil {
		return err
	}
	if resp == nil {
		return errors.New("missing delete topics response")
	}
	if resp.Version != 6 || len(resp.Topics) != 1 {
		return fmt.Errorf("unexpected delete response version %d with %d results", resp.Version, len(resp.Topics))
	}
	result := resp.Topics[0]
	if result.TopicID != id || (result.Topic != nil && *result.Topic != tm.topicName) {
		return fmt.Errorf("unexpected delete response for ID %s", kadm.TopicID(result.TopicID))
	}
	switch result.ErrorCode {
	case 0, kerr.UnknownTopicID.Code, kerr.UnknownTopicOrPartition.Code:
		// Even an unknown ID says nothing about the current owner of the name.
		return ctx.Err()
	default:
		return fmt.Errorf("delete (code %d): %w", result.ErrorCode, kerr.ErrorForCode(result.ErrorCode))
	}
}
