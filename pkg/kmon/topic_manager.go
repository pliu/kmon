package kmon

import (
	"context"
	"errors"
	"fmt"
	"slices"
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

type topicAdmin interface {
	kmsg.Requestor
	ListTopics(context.Context, ...string) (kadm.TopicDetails, error)
	ListBrokers(context.Context) (kadm.BrokerDetails, error)
	DeleteTopic(context.Context, string) (kadm.DeleteTopicResponse, error)
	Close()
}

// Metadata and ID-fenced writes share the client closed by kadm.
type kafkaTopicAdmin struct {
	*kadm.Client
	kmsg.Requestor
	legacyDeleteOpts []kgo.Opt
}

// A lost reply can mean the name already belongs to a replacement. Give
// this one request its own retry policy and let reconciliation rediscover
// the topic before deciding whether to issue another delete.
func (a kafkaTopicAdmin) DeleteTopic(ctx context.Context, name string) (kadm.DeleteTopicResponse, error) {
	client, err := kadm.NewOptClient(a.legacyDeleteOpts...)
	if err != nil {
		return kadm.DeleteTopicResponse{}, err
	}
	defer client.Close()
	return client.DeleteTopic(ctx, name)
}

type pendingRepair struct {
	brokers   *set.Set[int32]
	removalID *kadm.TopicID // A pending legacy name deletion has a non-nil zero ID.
}

// TODO: Figure out how topic manager manages topics across clusters for cross-cluster measurement
type TopicManager struct {
	reconcileMu             sync.Mutex
	admin                   topicAdmin
	metadataDelay           func(context.Context, time.Duration) error
	topicName               string
	reconciliationInterval  time.Duration
	previousBrokerSet       *set.Set[int32]
	changeDetectedCallback  func()
	doneReconcilingCallback func(int)
	activeIncident          func() *staleIncident
	wake                    chan struct{}
	newRetryTimer           func(time.Duration) (<-chan time.Time, func())
	failureDelay            func(context.Context, time.Duration) error

	ids topicIDs

	// Only the serialized pass owns these fields. An accepted create can
	// advance previousBrokerSet before the new monitor is installed.
	applied        topicObservation
	appliedBrokers *set.Set[int32]
	pending        *pendingRepair
}

func NewTopicManagerFromConfig(cfg *config.KMonConfig) (*TopicManager, error) {
	interval, err := checkedDuration("topicReconciliationFrequencyMin", cfg.GetTopicReconciliationFrequencyMin(), time.Minute)
	if err != nil {
		return nil, err
	}
	if err := validateProducerConfig(cfg.ProducerKafkaConfig); err != nil {
		return nil, err
	}
	client, err := clients.GetFranzGoClient(cfg.ProducerKafkaConfig)
	if err != nil {
		return nil, fmt.Errorf("producerKafkaConfig: %w", err)
	}

	admin := kafkaTopicAdmin{
		Client:           kadm.NewClient(client),
		Requestor:        client,
		legacyDeleteOpts: append(slices.Clip(client.Opts()), kgo.RequestRetries(0)),
	}
	return newTopicManager(admin, cfg.ProducerMonitoringTopic, interval), nil
}

func newTopicManager(admin topicAdmin, name string, interval time.Duration) *TopicManager {
	return &TopicManager{
		admin:                  admin,
		topicName:              name,
		reconciliationInterval: interval,
		metadataDelay:          waitForDelay,
		failureDelay:           waitForDelay,
		wake:                   make(chan struct{}, 1),
		newRetryTimer: func(delay time.Duration) (<-chan time.Time, func()) {
			timer := time.NewTimer(delay)
			return timer.C, func() { timer.Stop() }
		},
		changeDetectedCallback:  func() {},
		doneReconcilingCallback: func(int) {},
		activeIncident:          func() *staleIncident { return nil },
	}
}

func (tm *TopicManager) Start(ctx context.Context) {
	defer tm.admin.Close()

	ticker := time.NewTicker(tm.reconciliationInterval)
	defer ticker.Stop()
	tm.run(ctx, ticker.C)
}

// A wake carries no identity. Even a retiring monitor can leave a signal
// for the loop to check the latest published incident.
func (tm *TopicManager) signalIncident() {
	select {
	case tm.wake <- struct{}{}:
	default:
	}
}

type incidentRetry struct {
	incident *staleIncident
	delay    time.Duration
	ready    <-chan time.Time
	stop     func()
}

func (r *incidentRetry) cancel() {
	if r.stop != nil {
		r.stop()
	}
	*r = incidentRetry{}
}

type passReason int

const (
	scheduledPass passReason = iota
	incidentWake
	incidentTimeout
)

func (tm *TopicManager) run(ctx context.Context, ticks <-chan time.Time) {
	var retry incidentRetry
	defer retry.cancel()
	reason := scheduledPass
	for ctx.Err() == nil {
		if err := tm.checkTopic(ctx, reason, ticks, &retry); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error().Err(err).Msg("failed to reconcile topic - retrying in 5s")
			if err := tm.failureDelay(ctx, 5*time.Second); err != nil {
				return
			}
			reason = scheduledPass
			continue
		}
		select {
		case <-ctx.Done():
			log.Info().Msg("Stopping TopicManager instance")
			return
		case <-ticks:
			reason = scheduledPass
		case <-tm.wake:
			reason = incidentWake
		case <-retry.ready:
			reason = incidentTimeout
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

// A successful lock transfers responsibility for unlocking to the caller.
func (tm *TopicManager) lockReconciliation(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tm.reconcileMu.Lock()
	if err := ctx.Err(); err != nil {
		tm.reconcileMu.Unlock()
		return err
	}
	return nil
}

func (tm *TopicManager) maybeReconcileTopic(ctx context.Context) error {
	if err := tm.lockReconciliation(ctx); err != nil {
		return err
	}
	defer tm.reconcileMu.Unlock()
	return tm.reconcileLocked(ctx, false)
}

func (tm *TopicManager) checkTopic(ctx context.Context, reason passReason, ticks <-chan time.Time, retry *incidentRetry) error {
	if err := tm.lockReconciliation(ctx); err != nil {
		return err
	}
	defer tm.reconcileMu.Unlock()

	// Merge signals that became ready together or while waiting for
	// reconcileMu. Drain before sampling so a later incident can't be lost.
	woke := reason == incidentWake
	select {
	case <-tm.wake:
		woke = true
	default:
	}
	select {
	case <-ticks:
		reason = scheduledPass
	default:
	}

	// The retry holds the original descriptor alive. A wake can instead
	// cover a new incident, even if it came from a retiring monitor.
	incident := tm.activeIncident()
	pending := incident != nil && incident == retry.incident
	retryDue := reason == incidentTimeout && pending
	newIncident := woke && incident != nil && !pending
	if reason != scheduledPass && !retryDue && !newIncident {
		if !pending {
			retry.cancel()
		}
		return nil
	}
	delay := time.Second
	if pending {
		delay = min(2*retry.delay, time.Minute)
	}
	retry.cancel()

	if err := tm.reconcileLocked(ctx, reason != scheduledPass); err != nil {
		return err
	}
	if incident != nil && incident == tm.activeIncident() {
		retry.incident, retry.delay = incident, delay
		retry.ready, retry.stop = tm.newRetryTimer(delay)
	}
	return nil
}

func (tm *TopicManager) reconcileLocked(ctx context.Context, early bool) error {
	log.Info().Msg("Checking whether to reconcile topic")
	timeoutCtx, timeoutCancel := context.WithTimeout(ctx, 1*time.Minute)
	defer timeoutCancel()

	if err := tm.reconcileTopic(timeoutCtx, early); err != nil {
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
	resp, err := createTopicsRequest.RequestWith(ctx, tm.admin)
	if err := tm.handleCreateResponse(resp, err, brokerIDs); err != nil {
		return fmt.Errorf("create: %w", err)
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
	if topic.Topic != tm.topicName {
		return fmt.Errorf("unexpected create result for topic %q, expected %q", topic.Topic, tm.topicName)
	}
	if topic.ErrorCode != 0 && topic.ErrorCode != kerr.TopicAlreadyExists.Code {
		err := fmt.Errorf("failed to create topic (code %d): %w", topic.ErrorCode, kerr.ErrorForCode(topic.ErrorCode))
		if topic.ErrorMessage != nil {
			return fmt.Errorf("%w: %s", err, *topic.ErrorMessage)
		}
		return err
	}

	tm.previousBrokerSet = brokerIDs
	tm.ids.noteSupport(topic.TopicID)
	if topic.ErrorCode == 0 {
		tm.ids.retirePredecessors(topic.TopicID)
	}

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
	ids := brokerIDs.Items()
	slices.Sort(ids)
	replicaAssignments := []kmsg.CreateTopicsRequestTopicReplicaAssignment{}
	for i, brokerID := range ids {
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
		if tm.ids.unexpectedZero(id) {
			return errors.New("refusing name deletion after seeing a topic ID")
		}
		result, err := tm.admin.DeleteTopic(ctx, tm.topicName)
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
	resp, err := req.RequestWith(ctx, tm.admin)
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
		// An unknown target rules out that ID alone. Only an actual
		// deletion proves that earlier owners of the name are gone too.
		if result.ErrorCode == 0 {
			tm.ids.retirePredecessors(kadm.TopicID{})
		}
		tm.ids.retire(id)
		return ctx.Err()
	default:
		return fmt.Errorf("delete (code %d): %w", result.ErrorCode, kerr.ErrorForCode(result.ErrorCode))
	}
}
