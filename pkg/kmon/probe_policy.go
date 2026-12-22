package kmon

import "time"

const probeDeliveryBudget = 5 * time.Second

func defaultProbeCapacity(partitions int) int {
	return max(10_000, partitions+1)
}

func probePartitionLimit(partitions, capacity int) int {
	// franz-go decrements its buffered count after the serialized callback
	// returns, so leave one spare slot for a reservation reused during that gap.
	if capacity <= partitions {
		panic("probe capacity must allow one slot per partition and one spare")
	}
	if partitions <= 0 {
		return 0
	}
	return min(64, (capacity-1)/partitions)
}
