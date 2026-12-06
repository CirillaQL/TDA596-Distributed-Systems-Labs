package storage

import (
	"fmt"
	"math/big"
	"sync"
	"testing"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
)

func TestMemoryStore_BasicCRUDAndDefensiveCopy(t *testing.T) {
	st := NewMemoryStore()

	if _, err := st.Put("", "data"); err != ErrEmptyName {
		t.Fatalf("expected ErrEmptyName, got %v", err)
	}

	e1, err := st.Put("Hello.txt", "world")
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if e1.Version != 1 {
		t.Fatalf("expected Version=1, got %d", e1.Version)
	}
	wantKey := ring.HashString("Hello.txt")
	if e1.Key.Cmp(wantKey) != 0 {
		t.Fatalf("unexpected key: got %x, want %x", e1.Key, wantKey)
	}

	// Mutating returned Key must NOT affect stored Key.
	e1.Key.SetInt64(0)
	got, ok := st.Get("Hello.txt")
	if !ok {
		t.Fatalf("expected Hello.txt to exist")
	}
	if got.Key.Cmp(wantKey) != 0 {
		t.Fatalf("stored Key was mutated by caller: got %x, want %x", got.Key, wantKey)
	}
	if got.Content != "world" {
		t.Fatalf("unexpected content: got %q, want %q", got.Content, "world")
	}

	// Updating bumps version.
	e2, err := st.Put("Hello.txt", "world-v2")
	if err != nil {
		t.Fatalf("second Put failed: %v", err)
	}
	if e2.Version != 2 {
		t.Fatalf("expected Version=2, got %d", e2.Version)
	}

	// Delete removes entry.
	if !st.Delete("Hello.txt") {
		t.Fatalf("expected Delete to return true")
	}
	if st.Delete("Hello.txt") {
		t.Fatalf("expected second Delete to return false")
	}
	if st.Has("Hello.txt") || st.Len() != 0 {
		t.Fatalf("expected empty store after Delete")
	}
}

func TestMemoryStore_VersionedReplicationAndBatch(t *testing.T) {
	st := NewMemoryStore()

	applied, err := st.PutEntry(Entry{
		Name:      "doc.txt",
		Content:   "v2",
		Version:   2,
		UpdatedAt: 200,
	})
	if err != nil || !applied {
		t.Fatalf("expected v2 PutEntry to apply: applied=%v err=%v", applied, err)
	}

	// Stale version must be ignored.
	applied, err = st.PutEntry(Entry{
		Name:      "doc.txt",
		Content:   "v1-stale",
		Version:   1,
		UpdatedAt: 999,
	})
	if err != nil || applied {
		t.Fatalf("expected stale v1 PutEntry to be ignored: applied=%v err=%v", applied, err)
	}

	// Same version with older timestamp must be ignored.
	applied, err = st.PutEntry(Entry{
		Name:      "doc.txt",
		Content:   "v2-older",
		Version:   2,
		UpdatedAt: 100,
	})
	if err != nil || applied {
		t.Fatalf("expected older same-version PutEntry to be ignored: applied=%v err=%v", applied, err)
	}

	// Newer version must overwrite.
	applied, err = st.PutEntry(Entry{
		Name:      "doc.txt",
		Content:   "v3",
		Version:   3,
		UpdatedAt: 150,
	})
	if err != nil || !applied {
		t.Fatalf("expected v3 PutEntry to apply: applied=%v err=%v", applied, err)
	}

	got, ok := st.Get("doc.txt")
	if !ok || got.Content != "v3" || got.Version != 3 {
		t.Fatalf("unexpected entry after versioned upserts: %+v ok=%v", got, ok)
	}

	// Batch validation is atomic: invalid entry rejects whole batch.
	count, err := st.PutBatch([]Entry{
		{Name: "a.txt", Content: "aaa", Version: 1},
		{Name: "", Content: "bad", Version: 1},
	})
	if err != ErrEmptyName || count != 0 {
		t.Fatalf("expected atomic ErrEmptyName rejection, got count=%d err=%v", count, err)
	}
	if st.Has("a.txt") {
		t.Fatalf("invalid PutBatch must not partially apply entries")
	}

	// Valid batch applies newer entries and skips stale ones.
	count, err = st.PutBatch([]Entry{
		{Name: "a.txt", Content: "aaa", Version: 1},
		{Name: "b.txt", Content: "bbb", Version: 1},
		{Name: "doc.txt", Content: "v1-stale", Version: 1},
	})
	if err != nil || count != 2 {
		t.Fatalf("expected 2 applied entries, got count=%d err=%v", count, err)
	}
	if st.Stats().Count != 3 || st.Stats().TotalBytes != len("v3")+len("aaa")+len("bbb") {
		t.Fatalf("unexpected stats: %+v", st.Stats())
	}
}

func TestMemoryStore_RangeQueriesExtractAndPrune(t *testing.T) {
	st := NewMemoryStore()
	names := []string{"file-0.txt", "file-1.txt", "file-2.txt", "file-3.txt", "file-4.txt", "file-5.txt"}
	for _, name := range names {
		if _, err := st.Put(name, "payload-"+name); err != nil {
			t.Fatalf("Put(%s) failed: %v", name, err)
		}
	}

	// Pick a wrap-around split point in the 160-bit space:
	// start = 3 * 2^158, end = 1 * 2^158 -> wraps around 0.
	quarter := new(big.Int).Exp(big.NewInt(2), big.NewInt(158), nil)
	start := new(big.Int).Mul(quarter, big.NewInt(3))
	end := new(big.Int).Set(quarter)

	inRange := st.ListInRange(start, end, true)
	outRange := st.ListOutsideRange(start, end, true)

	if len(inRange)+len(outRange) != len(names) {
		t.Fatalf("partition mismatch: in=%d out=%d total=%d", len(inRange), len(outRange), len(names))
	}
	for _, e := range inRange {
		if !ring.Between(e.Key, start, end, true) {
			t.Fatalf("entry %s should be in range", e.Name)
		}
	}
	for _, e := range outRange {
		if ring.Between(e.Key, start, end, true) {
			t.Fatalf("entry %s should be outside range", e.Name)
		}
	}

	extracted := st.ExtractOutsideRange(start, end, true)
	if len(extracted) != len(outRange) {
		t.Fatalf("ExtractOutsideRange returned %d entries, want %d", len(extracted), len(outRange))
	}
	if st.Len() != len(inRange) {
		t.Fatalf("remaining Len=%d, want %d", st.Len(), len(inRange))
	}

	// Re-insert extracted and test PruneOutsideRange.
	if _, err := st.PutBatch(extracted); err != nil {
		t.Fatalf("PutBatch failed: %v", err)
	}
	pruned := st.PruneOutsideRange(start, end, true)
	if pruned != len(outRange) || st.Len() != len(inRange) {
		t.Fatalf("PruneOutsideRange pruned=%d len=%d, want pruned=%d len=%d",
			pruned, st.Len(), len(outRange), len(inRange))
	}
}

func TestMemoryStore_ConcurrentAccessRaceFree(t *testing.T) {
	st := NewMemoryStore()
	const (
		workers    = 16
		iterations = 200
	)

	start := big.NewInt(0)
	end := new(big.Int).Exp(big.NewInt(2), big.NewInt(159), nil)

	var wg sync.WaitGroup
	wg.Add(workers)

	for w := 0; w < workers; w++ {
		workerID := w
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				name := fmt.Sprintf("key-%d.txt", (workerID*7+i)%32)
				switch (workerID + i) % 8 {
				case 0:
					e, err := st.Put(name, fmt.Sprintf("w%d-i%d", workerID, i))
					if err != nil {
						t.Errorf("Put error: %v", err)
					}
					// Deliberately mutate returned Key to ensure no shared pointer races.
					e.Key.SetInt64(int64(i))
				case 1:
					_, err := st.PutEntry(Entry{
						Name:      name,
						Content:   fmt.Sprintf("rep-%d", i),
						Version:   uint64(i + 1),
						UpdatedAt: int64(i + 1),
					})
					if err != nil {
						t.Errorf("PutEntry error: %v", err)
					}
				case 2:
					_, err := st.PutBatch([]Entry{
						{Name: name, Content: "batch-1", Version: uint64(i + 1)},
						{Name: fmt.Sprintf("batch-%d.txt", i%16), Content: "batch-2", Version: uint64(i + 1)},
					})
					if err != nil {
						t.Errorf("PutBatch error: %v", err)
					}
				case 3:
					if e, ok := st.Get(name); ok {
						e.Key.SetInt64(42)
					}
				case 4:
					_ = st.List()
					_ = st.Stats()
				case 5:
					_ = st.ListInRange(start, end, true)
					_ = st.ListOutsideRange(start, end, true)
				case 6:
					_ = st.Delete(name)
				case 7:
					if i%20 == 0 {
						_ = st.PruneOutsideRange(start, end, true)
					} else {
						_ = st.Len()
					}
				}
			}
		}()
	}

	wg.Wait()
}
