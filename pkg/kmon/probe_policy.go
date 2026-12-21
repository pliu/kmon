package kmon

import "time"

const probeDeliveryBudget = 5 * time.Second

type probePolicy struct {
	capacity       int
	partitionLimit int
}

func defaultProbeCapacity(partitions int) int {
	return max(10_000, partitions+1)
}

func newProbePolicy(partitions, capacity int) probePolicy {
	// franz-go decrements its buffered count after the serialized callback
	// returns, so leave one spare slot for a reservation reused during that gap.
	if capacity <= partitions {
		panic("probe capacity must allow one slot per partition and one spare")
	}
	policy := probePolicy{capacity: capacity}
	if partitions > 0 {
		policy.partitionLimit = min(64, (capacity-1)/partitions)
	}
	return policy
}
