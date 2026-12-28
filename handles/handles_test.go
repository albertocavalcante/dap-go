package handles_test

import (
	"sync"
	"testing"

	"github.com/albertocavalcante/dap-go/handles"
)

func TestMapLifecycle(t *testing.T) {
	m := handles.New[string]()

	id1 := m.Create("locals")
	id2 := m.Create("globals")
	if id1 != handles.DefaultStartHandle || id2 != handles.DefaultStartHandle+1 {
		t.Fatalf("unexpected handle IDs: got (%d, %d)", id1, id2)
	}
	if m.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", m.Len())
	}

	got, ok := m.Get(id1)
	if !ok || got != "locals" {
		t.Fatalf("Get(%d) = (%q, %v), want (%q, true)", id1, got, ok, "locals")
	}

	m.Delete(id1)
	if _, ok := m.Get(id1); ok {
		t.Fatalf("expected handle %d to be deleted", id1)
	}

	m.Reset()
	if m.Len() != 0 {
		t.Fatalf("Len() after Reset = %d, want 0", m.Len())
	}
	// Monotonic allocator: stale IDs from before Reset must never alias new entries.
	id3 := m.Create("fresh")
	if id3 <= id2 {
		t.Fatalf("ID after Reset = %d, want > %d", id3, id2)
	}
	if _, ok := m.Get(id1); ok {
		t.Fatalf("stale handle %d resolved after Reset", id1)
	}
	if _, ok := m.Get(id2); ok {
		t.Fatalf("stale handle %d resolved after Reset", id2)
	}
}

func TestMapConcurrent(t *testing.T) {
	m := handles.New[int]()
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			id := m.Create(v)
			if got, ok := m.Get(id); !ok || got != v {
				t.Errorf("Get(%d) = (%d, %v), want (%d, true)", id, got, ok, v)
			}
		}(i)
	}
	wg.Wait()
	if m.Len() != 32 {
		t.Fatalf("Len() = %d, want 32", m.Len())
	}
}

func TestScopedMapLifecycle(t *testing.T) {
	m := handles.NewScoped[int, string]()

	const (
		threadA = 1
		threadB = 2
	)

	a1 := m.Create(threadA, "a-locals")
	b1 := m.Create(threadB, "b-locals")
	a2 := m.Create(threadA, "a-globals")
	b2 := m.Create(threadB, "b-globals")

	if a1 != handles.DefaultStartHandle || b1 != a1+1 || a2 != b1+1 || b2 != a2+1 {
		t.Fatalf("expected globally monotonic IDs, got (%d, %d, %d, %d)", a1, b1, a2, b2)
	}
	if m.Len() != 4 || m.ScopeLen(threadA) != 2 || m.ScopeLen(threadB) != 2 {
		t.Fatalf("unexpected counts: Len=%d A=%d B=%d", m.Len(), m.ScopeLen(threadA), m.ScopeLen(threadB))
	}

	if scope, val, ok := m.GetWithScope(b1); !ok || scope != threadB || val != "b-locals" {
		t.Fatalf("GetWithScope(%d) = (%d, %q, %v), want (%d, %q, true)", b1, scope, val, ok, threadB, "b-locals")
	}

	// Resuming Thread A invalidates only Thread A's handles; Thread B stays intact.
	m.ResetScope(threadA)
	if m.ScopeLen(threadA) != 0 || m.ScopeLen(threadB) != 2 || m.Len() != 2 {
		t.Fatalf("counts after ResetScope(A): Len=%d A=%d B=%d", m.Len(), m.ScopeLen(threadA), m.ScopeLen(threadB))
	}
	if _, ok := m.Get(a1); ok {
		t.Fatalf("stale Thread A handle %d resolved after ResetScope", a1)
	}
	if _, ok := m.Get(a2); ok {
		t.Fatalf("stale Thread A handle %d resolved after ResetScope", a2)
	}
	if got, ok := m.Get(b1); !ok || got != "b-locals" {
		t.Fatalf("Thread B handle %d lost after ResetScope(A): (%q, %v)", b1, got, ok)
	}
	if got, ok := m.Get(b2); !ok || got != "b-globals" {
		t.Fatalf("Thread B handle %d lost after ResetScope(A): (%q, %v)", b2, got, ok)
	}

	// New Thread A handles must stay monotonically above all prior IDs across scopes.
	a3 := m.Create(threadA, "a-next-stop")
	if a3 <= b2 {
		t.Fatalf("ID after ResetScope = %d, want > %d", a3, b2)
	}

	// Delete removes a single handle and cleans up empty scopes.
	m.Delete(a3)
	m.Delete(a3) // idempotent on missing handle
	if m.ScopeLen(threadA) != 0 || m.Len() != 2 {
		t.Fatalf("counts after Delete(a3): Len=%d A=%d", m.Len(), m.ScopeLen(threadA))
	}
	if _, ok := m.Get(a3); ok {
		t.Fatalf("deleted handle %d still resolved", a3)
	}

	// ResetScope on an unknown scope is a safe no-op.
	m.ResetScope(999)
	if m.Len() != 2 {
		t.Fatalf("ResetScope(unknown) changed Len to %d, want 2", m.Len())
	}

	// ResetAll clears all scopes while keeping IDs monotonic.
	m.ResetAll()
	if m.Len() != 0 || m.ScopeLen(threadB) != 0 {
		t.Fatalf("counts after ResetAll: Len=%d B=%d", m.Len(), m.ScopeLen(threadB))
	}
	b3 := m.Create(threadB, "b-after-reset-all")
	if b3 <= a3 {
		t.Fatalf("ID after ResetAll = %d, want > %d", b3, a3)
	}
}

func TestScopedMapNewFromFallback(t *testing.T) {
	m := handles.NewScopedFrom[string, int](0)
	if id := m.Create("s", 1); id != handles.DefaultStartHandle {
		t.Fatalf("NewScopedFrom(0) first ID = %d, want %d", id, handles.DefaultStartHandle)
	}
	m2 := handles.NewScopedFrom[string, int](42)
	if id := m2.Create("s", 1); id != 42 {
		t.Fatalf("NewScopedFrom(42) first ID = %d, want 42", id)
	}
}

func TestScopedMapConcurrent(t *testing.T) {
	m := handles.NewScoped[int, int]()
	var wg sync.WaitGroup
	for scope := range 8 {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			for i := range 32 {
				id := m.Create(s, s*100+i)
				gotScope, gotVal, ok := m.GetWithScope(id)
				if !ok || gotScope != s || gotVal != s*100+i {
					t.Errorf("GetWithScope(%d) = (%d, %d, %v), want (%d, %d, true)", id, gotScope, gotVal, ok, s, s*100+i)
				}
			}
			if s%2 == 0 {
				m.ResetScope(s)
			}
		}(scope)
	}
	wg.Wait()

	for scope := range 8 {
		want := 32
		if scope%2 == 0 {
			want = 0
		}
		if got := m.ScopeLen(scope); got != want {
			t.Errorf("ScopeLen(%d) = %d, want %d", scope, got, want)
		}
	}
	if m.Len() != 4*32 {
		t.Fatalf("Len() = %d, want %d", m.Len(), 4*32)
	}
}

func TestPage(t *testing.T) {
	tests := []struct {
		name              string
		total, start, cnt int
		wantLo, wantHi    int
	}{
		{"empty", 0, 0, 10, 0, 0},
		{"all with zero count", 5, 0, 0, 0, 5},
		{"middle slice", 10, 2, 3, 2, 5},
		{"clamped count", 10, 8, 5, 8, 10},
		{"start past end", 5, 10, 2, 5, 5},
		{"negative start", 5, -2, 2, 0, 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lo, hi := handles.Page(tc.total, tc.start, tc.cnt)
			if lo != tc.wantLo || hi != tc.wantHi {
				t.Errorf("Page(%d, %d, %d) = (%d, %d), want (%d, %d)",
					tc.total, tc.start, tc.cnt, lo, hi, tc.wantLo, tc.wantHi)
			}
		})
	}
}
