package kmon

import (
	"context"
	"errors"
	"fmt"

	"github.com/pliu/kmon/internal/set"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// A new pass starts under reconcileMu. A change of candidate invalidates
// discovery, but cannot erase evidence that a correction would be unsafe.
type topicPass struct {
	*TopicManager
	degradation  error // first reason a destructive correction is unsafe
	targetSize   int   // established before confirmation or by a healthy correction
	largest      int   // also includes unconfirmed sightings for the outage veto
	deleted      topicObservation
	seenReplicas map[int32]struct{}
}

func (tm *TopicManager) newPass() *topicPass {
	size := tm.applied.partitions
	for _, brokers := range []*set.Set[int32]{tm.appliedBrokers, tm.previousBrokerSet} {
		if brokers != nil {
			size = max(size, brokers.Len())
		}
	}
	if tm.pending != nil {
		size = max(size, tm.pending.brokers.Len())
	}
	return &topicPass{
		TopicManager: tm,
		targetSize:   size,
		largest:      size,
		seenReplicas: make(map[int32]struct{}),
	}
}

// Lagging brokers can report a retired ID or the unchanged layout after a
// legacy name delete. Neither determines the size of the replacement.
func (pass *topicPass) superseded(id kadm.TopicID, partitions int) bool {
	return pass.ids.isRetired(id) ||
		(pass.deleted.present && pass.deleted.id == id && pass.deleted.partitions == partitions)
}

func availabilityError(err error) bool {
	return errors.Is(err, kerr.LeaderNotAvailable) || errors.Is(err, kerr.ReplicaNotAvailable) ||
		errors.Is(err, kerr.BrokerNotAvailable)
}

// Even failed or superseded observations can veto a correction. Their
// replica IDs are never used to size a different candidate's assignment.
func (pass *topicPass) recordManaged(source string, td kadm.TopicDetail, requestErr error) {
	if !pass.superseded(td.ID, len(td.Partitions)) {
		pass.largest = max(pass.largest, len(td.Partitions))
	}
	// A retryable failure may carry no topic or partition details.
	for _, err := range []error{requestErr, td.Err} {
		if pass.degradation == nil && availabilityError(err) {
			pass.degradation = fmt.Errorf("%s: %w", source, err)
		}
	}
	for i, p := range td.Partitions {
		for _, id := range p.Replicas {
			if id >= 0 {
				pass.seenReplicas[id] = struct{}{}
			}
		}
		if pass.degradation != nil {
			continue
		}
		switch {
		case availabilityError(p.Err):
			pass.degradation = fmt.Errorf("%s partition %d: %w", source, i, p.Err)
		case p.Leader == -1:
			pass.degradation = fmt.Errorf("%s partition %d: %w", source, i, kerr.LeaderNotAvailable)
		case len(p.OfflineReplicas) > 0:
			pass.degradation = fmt.Errorf("%s partition %d: offline replica %d", source, i, p.OfflineReplicas[0])
		}
	}
}

func (pass *topicPass) recordDiscovery(d *brokerDiscovery) {
	pass.largest = max(pass.largest, d.ids.Len())
	if pass.degradation != nil {
		return
	}
	for id := range pass.seenReplicas {
		if !d.live.Contains(id) {
			pass.degradation = fmt.Errorf("assigned broker %d missing from live broker list", id)
			return
		}
	}
	pass.degradation = d.offline(d.ids)
	if pass.degradation == nil && pass.pending != nil {
		// A failed create can leave no replicas identifying a missing broker.
		pass.degradation = d.offline(pass.pending.brokers)
	}
}

// Start each pass from fresh metadata, including after an ambiguous write.
func (tm *TopicManager) reconcileTopic(ctx context.Context, early bool) error {
	pass := tm.newPass()
	obs, err := pass.observeTopic(ctx)
	if err != nil {
		return err
	}
	var writtenTarget *set.Set[int32]
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if obs.present && tm.ids.unexpectedZero(obs.id) {
			return errors.New("missing ID on an identified topic")
		}

		// Ignore retired IDs, and the unchanged layout after a legacy
		// name delete. A create starts a fresh confirmation even if every
		// subsequent read reports absence.
		if pass.superseded(obs.id, obs.partitions) {
			obs, err = pass.nextTopicObservation(ctx, true)
			if err != nil {
				return fmt.Errorf("wait after write: %w", err)
			}
			continue
		}
		if early && tm.pending == nil && obs.present && obs.topicObservation == tm.applied {
			return nil
		}
		early = false
		brokers, err := pass.getAllBrokers(ctx, obs)
		if err != nil {
			return err
		}
		if writtenTarget != nil && !brokers.ids.Equals(writtenTarget) {
			return errors.New("broker set changed after write")
		}
		if tm.isCurrent(obs.topicObservation, brokers.ids) {
			if brokers.presenceConflict {
				// Keep the running monitor and use the normal failure retry.
				return errors.New("conflicting named and listed topic presence")
			}
			// Learning an ID on a legacy layout doesn't imply replacement.
			tm.applied.id = obs.id
			tm.placementConfirmed(obs)
			return nil
		}

		startup := obs.present && !tm.applied.present && (tm.pending == nil ||
			(tm.pending.removing(obs.id) && tm.pending.removal.startup))
		if startup && brokers.presenceConflict {
			// A name-based config read needs a corroborated starting point.
			obs, err = pass.nextTopicObservation(ctx, true)
			if err != nil {
				return err
			}
			continue
		}
		change, err := tm.planChange(ctx, obs, brokers.ids, startup)
		if err != nil {
			return err
		}
		next, confirmed, err := pass.confirmChange(ctx, obs, brokers, change)
		if err != nil {
			return fmt.Errorf("confirm change: %w", err)
		}
		if !confirmed {
			// Count the new observation as the first sighting.
			obs = next
			continue
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		// Include even the last predecessor or legacy recheck in the veto.
		// Confirmed absence can still be filled at the full target size.
		if pass.degradation != nil && (change.remove || brokers.ids.Len() < pass.largest ||
			(tm.pending != nil && !brokers.ids.Equals(tm.pending.brokers))) {
			return fmt.Errorf("cannot correct topic: %w", pass.degradation)
		}
		if startup && !change.remove {
			tm.installTopic(next, brokers.ids)
			return ctx.Err()
		}
		if tm.pending == nil {
			tm.pending = &pendingRepair{}
			tm.changeDetectedCallback()
		}
		tm.pending.brokers = brokers.ids
		tm.pending.removal = change.target
		if err := ctx.Err(); err != nil {
			return err
		}

		switch {
		case change.remove:
			if err := tm.deleteTopic(ctx, obs.id); err != nil {
				// An ambiguous name delete may have succeeded. The same
				// name could now refer to a compatible replacement.
				if obs.id == (kadm.TopicID{}) && !deleteRejected(err) {
					tm.pending.removal = nil
				}
				return fmt.Errorf("delete ID %s: %w", obs.id, err)
			}
			// The reduction was confirmed while healthy. The intended
			// replacement is now full size even if a broker goes offline.
			pass.deleted = obs.topicObservation
			pass.targetSize = brokers.ids.Len()
			pass.largest = pass.targetSize
			tm.pending.removal = nil
		case !obs.present:
			if err := tm.createTopic(ctx, tm.pending.brokers); err != nil {
				return err
			}
			pass.deleted = topicObservation{}
		default:
			tm.installTopic(next, tm.pending.brokers)
			return ctx.Err()
		}
		writtenTarget = brokers.ids
		obs, err = pass.nextTopicObservation(ctx, false)
		if err != nil {
			return fmt.Errorf("observe after write: %w", err)
		}
	}
}

func (repair *pendingRepair) removing(id kadm.TopicID) bool {
	return repair.removal != nil && repair.removal.id == id
}

func deleteRejected(err error) bool {
	return errors.Is(err, kerr.TopicAuthorizationFailed) || errors.Is(err, kerr.ClusterAuthorizationFailed) ||
		errors.Is(err, kerr.NotController) || errors.Is(err, kerr.TopicDeletionDisabled) ||
		errors.Is(err, kerr.InvalidRequest) || errors.Is(err, kerr.InvalidTopicException) ||
		errors.Is(err, kerr.PolicyViolation) || errors.Is(err, kerr.ThrottlingQuotaExceeded)
}

func (tm *TopicManager) isCurrent(obs topicObservation, brokers *set.Set[int32]) bool {
	return tm.pending == nil && tm.applied.present && brokers.Equals(tm.appliedBrokers) &&
		obs.partitions == tm.applied.partitions && (obs.id == tm.applied.id || tm.applied.id == (kadm.TopicID{}))
}

type topicChange struct {
	remove   bool
	target   *removalTarget
	mismatch *topicSettings
}

// Only an installed baseline can establish a membership change. A pending
// correction keeps its original policy only while targeting the same log.
func (tm *TopicManager) planChange(ctx context.Context, obs topicSnapshot, brokers *set.Set[int32], startup bool) (topicChange, error) {
	if !obs.present {
		return topicChange{}, nil
	}
	wrongCount := obs.partitions != brokers.Len()
	if !startup {
		membershipChanged := tm.applied.present && (tm.pending == nil || tm.pending.removing(obs.id)) &&
			!brokers.Equals(tm.appliedBrokers)
		if membershipChanged {
			return topicChange{remove: true, target: &removalTarget{id: obs.id}}, nil
		}
		return topicChange{remove: wrongCount}, nil
	}

	correction := topicChange{remove: true, target: &removalTarget{id: obs.id, startup: true}}
	if wrongCount || !obs.coversBrokers(brokers) {
		return correction, nil
	}
	settings, err := tm.readTopicSettings(ctx)
	if err != nil {
		return topicChange{}, err
	}
	if settings != managedSettings() {
		correction.mismatch = &settings
		return correction, nil
	}
	return topicChange{}, nil
}

// With equal counts, single replicas covering the full set give exactly
// one physical partition per broker, independent of assignment order.
func (obs topicSnapshot) coversBrokers(brokers *set.Set[int32]) bool {
	assigned := set.NewSet[int32]()
	for _, p := range obs.layout {
		if len(p.replicas) != 1 {
			return false
		}
		assigned.Add(p.replicas[0])
	}
	return assigned.Equals(brokers)
}

func (pass *topicPass) confirmChange(ctx context.Context, obs topicSnapshot, brokers *brokerDiscovery, change topicChange) (topicSnapshot, bool, error) {
	next, err := pass.confirmTopicState(ctx, obs, brokers)
	if err != nil || !next.sameAssignment(obs) {
		return next, false, err
	}
	// Bracket both name-based reads with corroborated metadata. Never
	// combine a mismatch on one incarnation with evidence from another.
	if change.mismatch != nil {
		settings, err := pass.readTopicSettings(ctx)
		if err != nil {
			return topicSnapshot{}, false, err
		}
		if settings != *change.mismatch {
			return topicSnapshot{}, false, errors.New("topic settings changed during confirmation")
		}
	}
	// A new topic may have been missing from one of the initial reads.
	// Require two complete matching discoveries before deleting it.
	checks := 1
	if change.remove && brokers.incomplete {
		checks++
	}
	for range checks {
		current, err := pass.getAllBrokers(ctx, next)
		if err != nil {
			return topicSnapshot{}, false, err
		}
		if current.presenceConflict {
			// The listing invalidates this sequence but cannot substitute
			// for an exact named observation. Start the count over.
			next, err := pass.nextTopicObservation(ctx, true)
			return next, false, err
		}
		if change.remove && current.incomplete {
			return topicSnapshot{}, false, errors.New("cannot delete with incomplete broker discovery")
		}
		if !current.ids.Equals(brokers.ids) {
			return topicSnapshot{}, false, errors.New("broker set changed during confirmation")
		}
		brokers = current
	}
	switch {
	case pass.ids.candidates[obs.id].predatesInstall:
		// An entire confirmation can replay a short-lived predecessor.
		next, err = pass.nextTopicObservation(ctx, true)
	case change.remove && obs.id == (kadm.TopicID{}):
		// Kafka cannot fence a legacy name deletion. Recheck the exact name.
		next, err = pass.observeTopic(ctx)
	default:
		return next, true, nil
	}
	if err != nil || !next.sameAssignment(obs) {
		return next, false, err
	}
	// A retry during the extra read may also have exposed an offline
	// target. There is no subsequent listing to check it against.
	pass.recordDiscovery(brokers)
	if err := brokers.corroborate(pass.topicName, next); err != nil {
		return topicSnapshot{}, false, err
	}
	return next, true, nil
}

func (tm *TopicManager) installTopic(obs topicSnapshot, brokers *set.Set[int32]) {
	tm.doneReconcilingCallback(obs.partitions)
	// Broker reads can arrive out of order. Only controller responses
	// retire IDs permanently, even for a previously installed monitor.
	tm.ids.installed(obs.id)
	tm.applied, tm.appliedBrokers = obs.topicObservation, brokers
	tm.previousBrokerSet = brokers
	tm.pending = nil
	tm.placementConfirmed(obs)
}
