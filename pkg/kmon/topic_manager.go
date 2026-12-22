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
	topicName               string
	reconciliationInterval  time.Duration
	previousBrokerSet       *set.Set[int32]
	changeDetectedCallback  func()
	doneReconcilingCallback func(int)
	reconciling             bool
}

func NewTopicManagerFromConfig(cfg *config.KMonConfig) (*TopicManager, error) {
	client, err := clients.GetFranzGoClient(cfg.ProducerKafkaConfig)
	if err != nil {
		return nil, err
	}

	return &TopicManager{
		client:                 client,
		admClient:              kadm.NewClient(client),
		topicName:              cfg.ProducerMonitoringTopic,
		reconciliationInterval: time.Duration(cfg.GetTopicReconciliationFrequencyMin()) * time.Minute,
		reconciling:            false,
	}, nil
}

func (tm *TopicManager) Start(ctx context.Context) {
	defer tm.admClient.Close()

	ticker := time.NewTicker(tm.reconciliationInterval)
	defer ticker.Stop()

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
		case <-ticker.C:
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

	numPartitions, err := tm.getTopicNumPartitions(timeoutCtx)
	if err != nil {
		return err
	}

	brokerIDs, err := tm.getAllBrokers(timeoutCtx)
	if err != nil {
		return err
	}

	if tm.reconciling || numPartitions != brokerIDs.Len() || !brokerIDs.Equals(tm.previousBrokerSet) {
		tm.reconciling = true
		tm.changeDetectedCallback()
		if err = tm.reconcileTopic(timeoutCtx, brokerIDs); err != nil {
			return err
		}
		tm.doneReconcilingCallback(brokerIDs.Len())
		tm.reconciling = false
	}

	return nil
}

func (tm *TopicManager) getTopicNumPartitions(ctx context.Context) (int, error) {
	topicDetails, err := tm.admClient.ListTopics(ctx, tm.topicName)
	if err != nil {
		return 0, err
	}

	if td, exists := topicDetails[tm.topicName]; exists {
		if td.Err == nil {
			return len(td.Partitions.Numbers()), nil
		}
		if errors.Is(td.Err, kerr.UnknownTopicOrPartition) {
			return 0, nil
		}
		return 0, td.Err
	}

	return 0, nil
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

	resp, err := createTopicsRequest.RequestWith(ctx, tm.client)
	return tm.handleCreateResponse(resp, err, brokerIDs)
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

func (tm *TopicManager) waitUntilTopicExists(ctx context.Context) error {
	return tm.waitForTopicState(ctx, true)
}

func (tm *TopicManager) waitUntilTopicNoLongerExists(ctx context.Context) error {
	return tm.waitForTopicState(ctx, false)
}

// Metadata comes from a random broker. Allow time for writes to propagate
// and require five observations of the requested state.
func (tm *TopicManager) waitForTopicState(ctx context.Context, wantExists bool) error {
	for sightings := 0; sightings < 5; {
		if err := ctx.Err(); err != nil {
			return err
		}
		numPartitions, err := tm.getTopicNumPartitions(ctx)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if err == nil && (numPartitions > 0) == wantExists {
			sightings++
		}
		if err := waitForDelay(ctx, 200*time.Millisecond); err != nil {
			return err
		}
	}
	return nil
}

func (tm *TopicManager) reconcileTopic(ctx context.Context, brokerIDs *set.Set[int32]) error {
	log.Info().Msg("Reconciling topic")

	if _, err := tm.admClient.DeleteTopic(ctx, tm.topicName); err != nil {
		if !errors.Is(err, kerr.UnknownTopicOrPartition) {
			return err
		}
	}
	if err := tm.waitUntilTopicNoLongerExists(ctx); err != nil {
		return err
	}
	if err := tm.createTopic(ctx, brokerIDs); err != nil {
		return err
	}
	return tm.waitUntilTopicExists(ctx)
}

// GetAllBrokers gets all unique broker IDs from both the admin client's list of brokers
// and from the replicas of all topic partitions to get a stable list as the client's list
// of brokers is only currently healthy brokers
func (tm *TopicManager) getAllBrokers(ctx context.Context) (*set.Set[int32], error) {
	brokerIDs := set.NewSet[int32]()

	brokerDetails, err := tm.admClient.ListBrokers(ctx)
	if err != nil {
		return nil, err
	}
	for _, bd := range brokerDetails {
		brokerIDs.Add(int32(bd.NodeID))
	}

	topicDetails, err := tm.admClient.ListTopics(ctx)
	if err != nil {
		return nil, err
	}
	for _, td := range topicDetails {
		for _, p := range td.Partitions {
			for _, r := range p.Replicas {
				brokerIDs.Add(r)
			}
		}
	}

	return brokerIDs, nil
}
