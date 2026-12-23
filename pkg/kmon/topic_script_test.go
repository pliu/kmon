package kmon

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const identityTopic = "producer"

type configReply struct {
	resources kadm.ResourceConfigs
	err       error
}

func settingsReply(timestamp, minimum, retention string) configReply {
	return configReply{resources: kadm.ResourceConfigs{{Name: identityTopic, Configs: []kadm.Config{
		{Key: "message.timestamp.type", Value: &timestamp},
		{Key: "min.insync.replicas", Value: &minimum},
		{Key: "retention.ms", Value: &retention},
	}}}}
}

func matchingSettings() configReply {
	return settingsReply("LogAppendTime", "1", "1800000")
}

type metadataRead struct {
	topics kadm.TopicDetails
	err    error
}

func visibleTopic(id kadm.TopicID, count int) kadm.TopicDetail {
	td := kadm.TopicDetail{Topic: identityTopic, ID: id, Partitions: make(kadm.PartitionDetails)}
	for i := int32(0); i < int32(count); i++ {
		td.Partitions[i] = kadm.PartitionDetail{
			Topic: identityTopic, Partition: i, Leader: i, Replicas: []int32{i},
		}
	}
	return td
}

func cloneTopics(topics kadm.TopicDetails) kadm.TopicDetails {
	cloned := maps.Clone(topics)
	for name, td := range cloned {
		td.AuthorizedOperations = slices.Clone(td.AuthorizedOperations)
		td.Partitions = maps.Clone(td.Partitions)
		for i, p := range td.Partitions {
			p.Replicas = slices.Clone(p.Replicas)
			p.OfflineReplicas = slices.Clone(p.OfflineReplicas)
			p.ISR = slices.Clone(p.ISR)
			td.Partitions[i] = p
		}
		cloned[name] = td
	}
	return cloned
}

func namedRead(td kadm.TopicDetail) metadataRead {
	return metadataRead{topics: kadm.TopicDetails{identityTopic: td}}
}

// Inconclusive metadata must never reach withdrawal or installation.
func metadataManager(t *testing.T, read metadataRead) *topicScript {
	t.Helper()
	s := newTopicScript()
	s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
		require.NoError(t, ctx.Err())
		require.Equal(t, []string{identityTopic}, names)
		return cloneTopics(read.topics), read.err
	}
	s.tm.changeDetectedCallback = func() { require.FailNow(t, "unexpected withdrawal") }
	s.tm.doneReconcilingCallback = func(int) { require.FailNow(t, "unexpected installation") }
	return s
}

// The manager alone consumes the script. The scheduled test inspects it
// under reconcileMu, after the last named read of each pass.
type topicScript struct {
	tm              *TopicManager
	reads           []metadataRead
	configReplies   []configReply
	configContexts  []context.Context
	readLog         []string
	lastReadContext context.Context
	onConfig        func(context.Context)
	unexpectedRead  error
	last            kadm.TopicDetails
	brokers         kadm.BrokerDetails
	discoveries     int
	delays          []time.Duration
	events          []string
	requests        []kmsg.Request
	reply           func(kmsg.Request) (kmsg.Response, error)
	brokerErr       error
	read            func(context.Context, ...string) (kadm.TopicDetails, error)
	deleteErr       error
	listings        map[int]kadm.TopicDetails
	closeAdmin      func()
	closes          int
}

func newTopicScript() *topicScript {
	tm := newTopicManager(nil, identityTopic, time.Hour)
	s := scriptTopicManager(tm)
	tm.changeDetectedCallback = func() { s.events = append(s.events, "withdraw") }
	tm.doneReconcilingCallback = func(n int) { s.events = append(s.events, fmt.Sprintf("install %d", n)) }
	return s
}

// Replace all Kafka operations together, retaining ownership of any real client.
func scriptTopicManager(tm *TopicManager) *topicScript {
	s := &topicScript{tm: tm, brokers: kadm.BrokerDetails{{NodeID: 0}, {NodeID: 1}}, listings: make(map[int]kadm.TopicDetails)}
	if tm.admin != nil {
		s.closeAdmin = tm.admin.Close
	}
	tm.admin = s
	tm.metadataDelay = func(ctx context.Context, d time.Duration) error {
		s.delays = append(s.delays, d)
		return ctx.Err()
	}
	return s
}

func (s *topicScript) Close() {
	s.closes++
	if s.closeAdmin != nil {
		s.closeAdmin()
	}
}

func (s *topicScript) DescribeTopicConfigs(ctx context.Context, names ...string) (kadm.ResourceConfigs, error) {
	s.readLog = append(s.readLog, "configs")
	s.configContexts = append(s.configContexts, ctx)
	if !slices.Equal(names, []string{identityTopic}) || len(s.configReplies) == 0 ||
		ctx != s.lastReadContext || ctx.Err() != nil {
		s.unexpectedRead = fmt.Errorf("unexpected config read %v", names)
		return nil, s.unexpectedRead
	}
	if s.onConfig != nil {
		s.onConfig(ctx)
	}
	reply := s.configReplies[0]
	s.configReplies = s.configReplies[1:]
	return reply.resources, reply.err
}

func (s *topicScript) ListBrokers(context.Context) (kadm.BrokerDetails, error) {
	s.readLog = append(s.readLog, "brokers")
	s.discoveries++
	return s.brokers, s.brokerErr
}

func (s *topicScript) DeleteTopic(_ context.Context, name string) (kadm.DeleteTopicResponse, error) {
	if s.deleteErr != nil {
		s.events = append(s.events, "failed delete "+name)
		if s.deleteErr == context.DeadlineExceeded {
			return kadm.DeleteTopicResponse{}, s.deleteErr
		}
		return kadm.DeleteTopicResponse{Topic: name, Err: s.deleteErr}, s.deleteErr
	}
	s.events = append(s.events, "delete "+name)
	return kadm.DeleteTopicResponse{Topic: name}, nil
}

// Number discoveries from one in the upcoming pass, independently of named reads.
func (s *topicScript) listAt(discovery int, topics kadm.TopicDetails) {
	s.listings[s.discoveries+discovery] = cloneTopics(topics)
}

func (s *topicScript) ListTopics(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
	s.lastReadContext = ctx
	if len(names) > 0 {
		s.readLog = append(s.readLog, "named")
	} else {
		s.readLog = append(s.readLog, "listing")
		if topics, ok := s.listings[s.discoveries]; ok {
			delete(s.listings, s.discoveries)
			return topics, nil
		}
	}
	if s.read != nil {
		return s.read(ctx, names...)
	}
	return s.defaultTopics(ctx, names...)
}

func (s *topicScript) see(read metadataRead, n int) {
	for range n {
		s.reads = append(s.reads, metadataRead{topics: cloneTopics(read.topics), err: read.err})
	}
}

func (s *topicScript) defaultTopics(_ context.Context, names ...string) (kadm.TopicDetails, error) {
	if len(names) == 0 {
		if s.last[identityTopic].Err != nil {
			return kadm.TopicDetails{}, nil
		}
		return cloneTopics(s.last), nil
	}
	if len(names) != 1 || names[0] != identityTopic || len(s.reads) == 0 {
		s.unexpectedRead = fmt.Errorf("unexpected named read %v", names)
		return nil, s.unexpectedRead
	}
	read := s.reads[0]
	s.reads = s.reads[1:]
	s.last = read.topics
	return cloneTopics(read.topics), read.err
}

func (s *topicScript) Request(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
	s.requests = append(s.requests, req)
	switch req.(type) {
	case *kmsg.CreateTopicsRequest:
		s.events = append(s.events, "create")
	case *kmsg.DeleteTopicsRequest:
		s.events = append(s.events, "delete")
	default:
		return nil, fmt.Errorf("unexpected request %T", req)
	}
	if s.reply != nil {
		return s.reply(req)
	}
	if del, ok := req.(*kmsg.DeleteTopicsRequest); ok {
		return deleteReply(del.Topics[0].TopicID, 0), nil
	}
	return createReply(0), nil
}

func deleteReply(id kadm.TopicID, code int16) *kmsg.DeleteTopicsResponse {
	return &kmsg.DeleteTopicsResponse{Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: id, ErrorCode: code}}}
}

func createReply(code int16) *kmsg.CreateTopicsResponse {
	return &kmsg.CreateTopicsResponse{Topics: []kmsg.CreateTopicsResponseTopic{{Topic: identityTopic, ErrorCode: code}}}
}

func (s *topicScript) pass(t *testing.T, ctx context.Context) error {
	t.Helper()
	err := s.tm.maybeReconcileTopic(ctx)
	require.True(t, s.tm.reconcileMu.TryLock())
	s.tm.reconcileMu.Unlock()
	s.checkReads(t)
	return err
}

func (s *topicScript) checkReads(t *testing.T) {
	t.Helper()
	require.NoError(t, s.unexpectedRead)
	require.Empty(t, s.listings, "unused discovery override")
	require.Empty(t, s.reads)
	require.Empty(t, s.configReplies)
	for _, d := range s.delays {
		require.Equal(t, 200*time.Millisecond, d)
	}
}

func (s *topicScript) confirm(t *testing.T, ctx context.Context, reads ...metadataRead) (topicObservation, error) {
	t.Helper()
	for _, read := range reads {
		s.see(read, 1)
	}
	read := s.read
	if read == nil {
		read = s.defaultTopics
	}
	s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
		require.NoError(t, ctx.Err())
		require.Equal(t, len(reads)-len(s.reads), len(s.delays), "one delay between each pair of reads")
		return read(ctx, names...)
	}
	pass := s.tm.newPass()
	initial, err := pass.nextTopicObservation(ctx, false)
	require.NoError(t, err)
	next, err := pass.confirmTopicState(ctx, initial, nil)
	s.checkReads(t)
	require.Len(t, s.delays, len(reads)-1)
	return next.topicObservation, err
}

func (s *topicScript) start(t *testing.T, ticks <-chan time.Time) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.tm.run(ctx, ticks)
	}()
	stop := func() {
		cancel()
		await(t, done)
	}
	t.Cleanup(stop)
	return stop
}

func requireDeleteID(t *testing.T, req kmsg.Request, id kadm.TopicID) {
	t.Helper()
	del := req.(*kmsg.DeleteTopicsRequest)
	require.Equal(t, int16(6), del.Version)
	require.Nil(t, del.TopicNames)
	require.Equal(t, []kmsg.DeleteTopicsRequestTopic{{TopicID: id}}, del.Topics)
}

func requireManagedCreate(t *testing.T, req kmsg.Request, brokers ...int32) {
	t.Helper()
	create := req.(*kmsg.CreateTopicsRequest)
	require.Len(t, create.Topics, 1)
	topic := create.Topics[0]
	require.Equal(t, identityTopic, topic.Topic)
	require.Equal(t, int32(-1), topic.NumPartitions)
	require.Equal(t, int16(-1), topic.ReplicationFactor)
	var assigned []int32
	for i, p := range topic.ReplicaAssignment {
		require.Equal(t, int32(i), p.Partition)
		require.Len(t, p.Replicas, 1)
		assigned = append(assigned, p.Replicas[0])
	}
	require.Equal(t, brokers, assigned)
	settings := make(map[string]string)
	require.Len(t, topic.Configs, 3)
	for _, setting := range topic.Configs {
		require.NotNil(t, setting.Value)
		settings[setting.Name] = *setting.Value
	}
	require.Equal(t, map[string]string{"message.timestamp.type": "LogAppendTime", "min.insync.replicas": "1", "retention.ms": "1800000"}, settings)
}
