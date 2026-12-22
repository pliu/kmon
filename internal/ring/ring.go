// Copied from github.com/pliu/go-utils/ring v1.1.0.

// Package ring provides a growable FIFO queue backed by a ring buffer.
//
// A Ring holds its elements by value in a single slice and wraps around it,
// so pushing and popping never allocate once the buffer has reached the
// working set: vacated slots are reused as the queue advances. That is the
// difference from a linked list, which allocates a node per push and leaves
// it for the collector on every pop — the cost that matters when a queue is
// churning continuously, such as a sliding window.
//
// This is not container/ring, which is a circular doubly-linked list with no
// queue semantics.
//
// A Ring is not safe for concurrent use.
package ring

// minCapacity is the smallest backing array allocated. Capacities are always
// powers of two so that wrapping an index is a mask rather than a division.
const minCapacity = 8

// Ring is a growable FIFO queue. Its zero value is ready to use.
// Pop retains storage for subsequent pushes.
type Ring[T any] struct {
	buf  []T
	head int // index of the oldest element
	n    int // number of elements held
}

// Front returns the oldest element without removing it, reporting false if
// the Ring is empty.
func (r *Ring[T]) Front() (T, bool) {
	if r.n == 0 {
		var zero T
		return zero, false
	}
	return r.buf[r.head], true
}

// Push appends v as the newest element, growing the backing array if it is
// full.
func (r *Ring[T]) Push(v T) {
	if r.n == len(r.buf) {
		r.grow()
	}
	r.buf[(r.head+r.n)&(len(r.buf)-1)] = v
	r.n++
}

// Pop removes and returns the oldest element, reporting false if the Ring is
// empty. The vacated slot is zeroed, so a popped element holding pointers
// does not keep them reachable.
func (r *Ring[T]) Pop() (T, bool) {
	if r.n == 0 {
		var zero T
		return zero, false
	}
	v := r.buf[r.head]
	var zero T
	r.buf[r.head] = zero
	r.head = (r.head + 1) & (len(r.buf) - 1)
	r.n--
	return v, true
}

// grow doubles the capacity and unwraps the contents so the oldest element
// sits at index 0. Doubling is what keeps Push amortized O(1).
func (r *Ring[T]) grow() {
	capacity := 2 * len(r.buf)
	if capacity < minCapacity {
		capacity = minCapacity
	}
	buf := make([]T, capacity)
	if r.n > 0 {
		// The contents may straddle the end of the old array, so this takes
		// the tail first and then the wrapped head.
		copied := copy(buf, r.buf[r.head:])
		copy(buf[copied:], r.buf[:r.head])
	}
	r.buf = buf
	r.head = 0
}
