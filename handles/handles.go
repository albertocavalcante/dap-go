// Package handles implements a generic, thread-safe opaque handle registry for
// Debug Adapter Protocol (DAP) variable, scope, stack frame, and source
// references, modeled on Delve's handlesMap.
package handles

import "sync"

// DefaultStartHandle is the starting ID used by New. Starting above zero
// avoids colliding with DAP's sentinel 0 ("no children / no reference").
const DefaultStartHandle = 1000

// Map maps arbitrary values of type T to sequential opaque integer handles.
type Map[T any] struct {
	mu          sync.RWMutex
	startHandle int
	nextHandle  int
	items       map[int]T
}

// New creates a Map starting at DefaultStartHandle.
func New[T any]() *Map[T] {
	return NewFrom[T](DefaultStartHandle)
}

// NewFrom creates a Map starting at start. If start <= 0, DefaultStartHandle is used.
func NewFrom[T any](start int) *Map[T] {
	if start <= 0 {
		start = DefaultStartHandle
	}
	return &Map[T]{
		startHandle: start,
		nextHandle:  start,
		items:       make(map[int]T),
	}
}

// Create stores value and returns its newly allocated handle.
func (m *Map[T]) Create(value T) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	id := m.nextHandle
	m.nextHandle++
	m.items[id] = value
	return id
}

// Get retrieves the value associated with id.
func (m *Map[T]) Get(id int) (T, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	v, ok := m.items[id]
	return v, ok
}

// Delete removes id from the map if present.
func (m *Map[T]) Delete(id int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.items, id)
}

// Len returns the number of currently stored handles.
func (m *Map[T]) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.items)
}

// Reset clears all stored handles and resets the allocator to the start ID.
// Debuggers typically call Reset when execution resumes so stale frame/variable
// references cannot be reused across stops.
func (m *Map[T]) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.nextHandle = m.startHandle
	m.items = make(map[int]T)
}

// Page computes a safe [lo, hi) slice window for DAP indexed/named variable
// paging requests given total elements, start offset, and requested count.
// Per the DAP spec, count <= 0 returns all remaining elements from start.
func Page(total, start, count int) (lo, hi int) {
	if total <= 0 {
		return 0, 0
	}
	if start < 0 {
		start = 0
	}
	if start >= total {
		return total, total
	}
	if count <= 0 || count > total-start {
		return start, total
	}
	return start, start + count
}
