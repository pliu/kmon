package kmon

import (
	"context"
	"errors"
	"fmt"

	"github.com/pliu/kmon/internal/set"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Start each pass from fresh metadata, including after an ambiguous write.
func (tm *TopicManager) reconcileTopic(ctx context.Context, early bool) error {
	obs, err := tm.observeTopic(ctx)
	if err != nil {
		return err
	}
	var brokers *brokerDiscovery
	var deleted topicObservation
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
		if tm.ids.isRetired(obs.id) || (deleted.present && obs == deleted) {
			obs, err = tm.nextTopicObservation(ctx, true)
			if err != nil {
				return fmt.Errorf("wait after write: %w", err)
			}
			continue
		}
		if brokers == nil {
			if early && tm.pending == nil && obs.present && obs == tm.applied {
				return nil
			}
			brokers, err = tm.getAllBrokers(ctx, obs)
			if err != nil {
				return err
			}
		}
		if tm.isCurrent(obs, brokers.ids) {
			if brokers.presenceConflict {
				// Keep the running monitor and use the normal failure retry.
				return errors.New("conflicting named and listed topic presence")
			}
			// Learning an ID on a legacy layout doesn't imply replacement.
			tm.applied.id = obs.id
			return nil
		}

		// Retry provisioning or a membership change only on its original
		// log. A size mismatch must still exist, even on the same ID.
		membershipChanged := (tm.pending == nil || tm.pending.removing(obs.id)) && !brokers.ids.Equals(tm.appliedBrokers)
		remove := obs.present && (obs.partitions != brokers.ids.Len() || membershipChanged)
		next, confirmed, err := tm.confirmChange(ctx, obs, brokers, remove)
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
		if tm.pending == nil {
			tm.pending = &pendingRepair{}
			tm.changeDetectedCallback()
		}
		tm.pending.brokers = brokers.ids
		if remove && membershipChanged {
			id := obs.id
			tm.pending.removalID = &id
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		switch {
		case remove:
			if err := tm.deleteTopic(ctx, obs.id); err != nil {
				// An ambiguous name delete may have succeeded. The same
				// name could now refer to a compatible replacement.
				if obs.id == (kadm.TopicID{}) && !deleteRejected(err) {
					tm.pending.removalID = nil
				}
				return fmt.Errorf("delete ID %s: %w", obs.id, err)
			}
			deleted = obs
			tm.pending.removalID = nil
		case !obs.present:
			tm.pending.removalID = nil
			if err := tm.createTopic(ctx, tm.pending.brokers); err != nil {
				return err
			}
			deleted = topicObservation{}
		default:
			tm.installTopic(obs, tm.pending.brokers)
			return ctx.Err()
		}
		obs, err = tm.nextTopicObservation(ctx, false)
		if err != nil {
			return fmt.Errorf("observe after write: %w", err)
		}
	}
}

func (repair *pendingRepair) removing(id kadm.TopicID) bool {
	return repair.removalID != nil && *repair.removalID == id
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

func (tm *TopicManager) confirmChange(ctx context.Context, obs topicObservation, brokers *brokerDiscovery, remove bool) (topicObservation, bool, error) {
	next, err := tm.confirmTopicState(ctx, obs)
	if err != nil || next != obs {
		return next, false, err
	}
	// A new topic may have been missing from one of the initial reads.
	// Require two complete matching discoveries before deleting it.
	checks := 1
	if remove && brokers.incomplete {
		checks++
	}
	for range checks {
		current, err := tm.getAllBrokers(ctx, obs)
		if err != nil {
			return topicObservation{}, false, err
		}
		if current.presenceConflict {
			// The listing invalidates this sequence but cannot substitute
			// for an exact named observation. Start the count over.
			next, err := tm.nextTopicObservation(ctx, true)
			return next, false, err
		}
		if remove && (brokers.offline || current.offline) {
			return topicObservation{}, false, errors.New("cannot delete while a target broker is offline")
		}
		if remove && current.incomplete {
			return topicObservation{}, false, errors.New("cannot delete with incomplete broker discovery")
		}
		if !current.ids.Equals(brokers.ids) {
			return topicObservation{}, false, errors.New("broker set changed during confirmation")
		}
	}
	// An entire confirmation can replay a short-lived predecessor.
	// Recheck it after the final listing before withdrawing the monitor.
	if tm.ids.candidates[obs.id].predatesInstall {
		next, err := tm.nextTopicObservation(ctx, true)
		return next, next == obs, err
	}
	if remove && obs.id == (kadm.TopicID{}) {
		// Kafka cannot fence a legacy name deletion. Recheck the exact
		// name after broker discovery, before withdrawing.
		next, err := tm.observeTopic(ctx)
		return next, next == obs, err
	}
	return obs, true, nil
}

func (tm *TopicManager) installTopic(obs topicObservation, brokers *set.Set[int32]) {
	tm.doneReconcilingCallback(obs.partitions)
	// Broker reads can arrive out of order. Only controller responses
	// retire IDs permanently, even for a previously installed monitor.
	tm.ids.installed(obs.id)
	tm.applied, tm.appliedBrokers = obs, brokers
	tm.previousBrokerSet = brokers
	tm.pending = nil
}
