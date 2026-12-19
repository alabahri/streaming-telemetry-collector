package buffer

import "sync"

// RingBuffer is a bounded, thread-safe FIFO ring buffer that sheds incoming
// items cleanly under backpressure and tracks high-watermark & drop telemetry.
type RingBuffer[T any] struct {
	mu            sync.Mutex
	items         []T
	head          int
	tail          int
	count         int
	capacity      int
	droppedTotal  uint64
	highWatermark int
}

// New creates a RingBuffer with fixed capacity.
func New[T any](capacity int) *RingBuffer[T] {
	if capacity < 1 {
		capacity = 1024
	}
	return &RingBuffer[T]{
		items:    make([]T, capacity),
		capacity: capacity,
	}
}

// Push enqueues item, returning false and incrementing DroppedTotal if full.
func (r *RingBuffer[T]) Push(item T) bool {
	r.mu.Lock()
	if r.count == r.capacity {
		r.droppedTotal++
		r.mu.Unlock()
		return false
	}
	r.items[r.tail] = item
	r.tail = (r.tail + 1) % r.capacity
	r.count++
	if r.count > r.highWatermark {
		r.highWatermark = r.count
	}
	r.mu.Unlock()
	return true
}

// PopBatch drains up to max items in FIFO order.
func (r *RingBuffer[T]) PopBatch(max int) []T {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.count == 0 || max <= 0 {
		return nil
	}
	n := r.count
	if max < n {
		n = max
	}
	out := make([]T, n)
	var zero T
	for i := 0; i < n; i++ {
		out[i] = r.items[r.head]
		r.items[r.head] = zero
		r.head = (r.head + 1) % r.capacity
	}
	r.count -= n
	return out
}

// Len returns current queued item count.
func (r *RingBuffer[T]) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.count
}

// Stats returns (droppedTotal, highWatermark, currentLen).
func (r *RingBuffer[T]) Stats() (uint64, int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.droppedTotal, r.highWatermark, r.count
}
