package kmon

import (
	"context"
	"errors"
	"fmt"

	"github.com/pliu/kmon/internal/set"
	"github.com/twmb/franz-go/pkg/kadm"
)

// Start each pass from fresh metadata, including after an ambiguous write.
func (tm *TopicManager) reconcileTopic(ctx context.Context, early bool) error {
	obs, err := tm.observeTopic(ctx)
	if err != nil {
		return err
	}
	if early && !tm.reconciling && obs.present && obs == tm.applied {
		return nil
	}
	brokers, err := tm.getAllBrokers(ctx, obs)
	if err != nil {
		return err
	}

	var wrote bool
	var beforeWrite topicObservation
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if obs.id != (kadm.TopicID{}) {
			tm.seenTopicID = true
		} else if obs.present && tm.seenTopicID {
			return errors.New("missing ID on an identified topic")
		}

		if tm.isCurrent(obs, brokers) {
			// Learning an ID on a legacy layout doesn't imply replacement.
			tm.applied.id = obs.id
			return nil
		}

		// Wait through propagation of our last write. After create, this
		// excludes both absence and stale sightings of the removed ID.
		target := obs.id != (kadm.TopicID{}) && obs.id == tm.removalID
		if wrote && (obs == beforeWrite || target) {
			obs, err = tm.nextTopicObservation(ctx, true)
			if err != nil {
				return fmt.Errorf("wait after write: %w", err)
			}
			continue
		}

		// Once withdrawn, evaluate successors against fresh discovery.
		// A change since the previous attempt cannot justify deleting one.
		membershipChanged := !tm.reconciling && !brokers.Equals(tm.appliedBrokers)
		remove := obs.present && (target || obs.partitions != brokers.Len() || membershipChanged)
		next, err := tm.confirmChange(ctx, obs, brokers, remove)
		if err != nil {
			return fmt.Errorf("confirm change: %w", err)
		}
		if next != obs {
			// Count the changed observation as the first sighting.
			obs = next
			continue
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		tm.intendedBrokers = brokers
		if remove {
			tm.removalID = obs.id
		}
		if !tm.reconciling {
			tm.reconciling = true
			if tm.changeDetectedCallback != nil {
				tm.changeDetectedCallback()
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		switch {
		case remove:
			if err := tm.deleteTopic(ctx, obs.id); err != nil {
				return fmt.Errorf("delete ID %s: %w", obs.id, err)
			}
		case !obs.present:
			if err := tm.createTopic(ctx, tm.intendedBrokers); err != nil {
				return err
			}
		default:
			tm.installTopic(obs, tm.intendedBrokers)
			return ctx.Err()
		}
		wrote, beforeWrite = true, obs
		obs, err = tm.nextTopicObservation(ctx, false)
		if err != nil {
			return fmt.Errorf("observe after write: %w", err)
		}
	}
}

func (tm *TopicManager) isCurrent(obs topicObservation, brokers *set.Set[int32]) bool {
	return !tm.reconciling && tm.applied.present && brokers.Equals(tm.appliedBrokers) &&
		obs.partitions == tm.applied.partitions && (obs.id == tm.applied.id || tm.applied.id == (kadm.TopicID{}))
}

func (tm *TopicManager) confirmChange(ctx context.Context, obs topicObservation, brokers *set.Set[int32], remove bool) (topicObservation, error) {
	next, err := tm.confirmTopicState(ctx, obs)
	if err != nil || next != obs {
		return next, err
	}
	current, err := tm.getAllBrokers(ctx, obs)
	if err != nil {
		return topicObservation{}, err
	}
	if !current.Equals(brokers) {
		return topicObservation{}, errors.New("broker set changed during confirmation")
	}
	if remove && obs.id == (kadm.TopicID{}) {
		// Kafka cannot fence a legacy name deletion. Recheck the exact
		// name after broker discovery, before withdrawing.
		return tm.observeTopic(ctx)
	}
	return obs, nil
}

func (tm *TopicManager) installTopic(obs topicObservation, brokers *set.Set[int32]) {
	if tm.doneReconcilingCallback != nil {
		tm.doneReconcilingCallback(obs.partitions)
	}
	tm.applied, tm.appliedBrokers = obs, brokers
	tm.previousBrokerSet = brokers
	tm.reconciling = false
	tm.intendedBrokers = nil
	tm.removalID = kadm.TopicID{}
}
