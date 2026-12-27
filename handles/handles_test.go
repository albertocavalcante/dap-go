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
