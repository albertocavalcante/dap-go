// Package handles implements a generic, thread-safe opaque handle registry for
// Debug Adapter Protocol (DAP) variable, scope, stack frame, and source
// references, modeled on Delve's handlesMap.
package handles

import "sync"

// DefaultStartHandle is the starting ID used by New. Starting above zero
// avoids colliding with DAP's sentinel 0 ("no children / no reference").
const DefaultStartHandle = 1000

// Map maps arbitrary values of type T to monotonically increasing opaque
// integer handles.
type Map[T any] struct {
	mu         sync.RWMutex
	nextHandle int
	items      map[int]T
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
		nextHandle: start,
		items:      make(map[int]T),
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

// Reset clears all stored handles while keeping the ID allocator monotonic so
// stale handle IDs retained from a previous stop can never alias newly
// allocated values.
func (m *Map[T]) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.items = make(map[int]T)
}

type scopedEntry[K comparable, T any] struct {
	scope K
	value T
}

// ScopedMap maps arbitrary values of type T to globally unique, monotonically
// increasing opaque integer handles partitioned by an owner scope K (such as
// a DAP thread ID).
//
// Unlike Map, which clears every handle on Reset, ScopedMap lets multi-threaded
// debuggers invalidate only one resumed thread's stop-scoped handles via
// ResetScope while preserving handles held by other paused threads. Because all
// scopes share a single monotonic allocator, DAP handle IDs never collide across
// threads and stale IDs never alias newly allocated values.
type ScopedMap[K comparable, T any] struct {
	mu         sync.RWMutex
	nextHandle int
	items      map[int]scopedEntry[K, T]
	byScope    map[K]map[int]struct{}
}

// NewScoped creates a ScopedMap starting at DefaultStartHandle.
func NewScoped[K comparable, T any]() *ScopedMap[K, T] {
	return NewScopedFrom[K, T](DefaultStartHandle)
}

// NewScopedFrom creates a ScopedMap starting at start. If start <= 0,
// DefaultStartHandle is used.
func NewScopedFrom[K comparable, T any](start int) *ScopedMap[K, T] {
	if start <= 0 {
		start = DefaultStartHandle
	}
	return &ScopedMap[K, T]{
		nextHandle: start,
		items:      make(map[int]scopedEntry[K, T]),
		byScope:    make(map[K]map[int]struct{}),
	}
}

// Create stores value under scope and returns its newly allocated global handle.
func (m *ScopedMap[K, T]) Create(scope K, value T) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	id := m.nextHandle
	m.nextHandle++
	m.items[id] = scopedEntry[K, T]{scope: scope, value: value}
	ids := m.byScope[scope]
	if ids == nil {
		ids = make(map[int]struct{})
		m.byScope[scope] = ids
	}
	ids[id] = struct{}{}
	return id
}

// Get retrieves the value associated with id regardless of scope.
func (m *ScopedMap[K, T]) Get(id int) (T, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.items[id]
	return entry.value, ok
}

// GetWithScope retrieves the owning scope and value associated with id.
func (m *ScopedMap[K, T]) GetWithScope(id int) (K, T, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.items[id]
	return entry.scope, entry.value, ok
}

// Delete removes id from the map and its owning scope if present.
func (m *ScopedMap[K, T]) Delete(id int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.items[id]
	if !ok {
		return
	}
	delete(m.items, id)
	if ids := m.byScope[entry.scope]; ids != nil {
		delete(ids, id)
		if len(ids) == 0 {
			delete(m.byScope, entry.scope)
		}
	}
}

// Len returns the total number of currently stored handles across all scopes.
func (m *ScopedMap[K, T]) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.items)
}

// ScopeLen returns the number of currently stored handles owned by scope.
func (m *ScopedMap[K, T]) ScopeLen(scope K) int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return len(m.byScope[scope])
}

// ResetScope clears all handles owned by scope while leaving other scopes
// intact and keeping the global ID allocator monotonic.
func (m *ScopedMap[K, T]) ResetScope(scope K) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for id := range m.byScope[scope] {
		delete(m.items, id)
	}
	delete(m.byScope, scope)
}

// ResetAll clears all handles across every scope while keeping the global ID
// allocator monotonic.
func (m *ScopedMap[K, T]) ResetAll() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.items = make(map[int]scopedEntry[K, T])
	m.byScope = make(map[K]map[int]struct{})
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
