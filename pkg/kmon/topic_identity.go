package kmon

import (
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Standalone reads can establish cluster support. Only serialized passes
// track managed candidates and permanently retired Kafka IDs.
type topicIDs struct {
	supported  atomic.Bool
	candidates map[kadm.TopicID]candidate
	retired    map[kadm.TopicID]bool
}

// An earlier sighting can be stale, but metadata cannot prove ID ordering.
type candidate struct {
	predatesInstall bool
}

func (ids *topicIDs) noteSupport(id kadm.TopicID) {
	if id != (kadm.TopicID{}) {
		ids.supported.Store(true)
	}
}

func (ids *topicIDs) unexpectedZero(id kadm.TopicID) bool {
	return id == (kadm.TopicID{}) && ids.supported.Load()
}

func (ids *topicIDs) isRetired(id kadm.TopicID) bool {
	return ids.retired[id]
}

func (ids *topicIDs) rememberCandidate(id kadm.TopicID) {
	if id == (kadm.TopicID{}) || ids.isRetired(id) {
		return
	}
	if ids.candidates == nil {
		ids.candidates = make(map[kadm.TopicID]candidate)
	}
	if _, seen := ids.candidates[id]; !seen {
		ids.candidates[id] = candidate{}
	}
}

func (ids *topicIDs) installed(current kadm.TopicID) {
	for id := range ids.candidates {
		ids.candidates[id] = candidate{predatesInstall: id != current}
	}
}

// Only a successful controller write proves that every earlier incarnation
// is gone, including a log seen too briefly to finish confirmation.
func (ids *topicIDs) retirePredecessors(current kadm.TopicID) {
	for id := range ids.candidates {
		if id != current {
			ids.retire(id)
		}
	}
	clear(ids.candidates)
	ids.rememberCandidate(current)
}

func (ids *topicIDs) retire(id kadm.TopicID) {
	if id == (kadm.TopicID{}) {
		return
	}
	if ids.retired == nil {
		ids.retired = make(map[kadm.TopicID]bool)
	}
	ids.retired[id] = true
	delete(ids.candidates, id)
}
