package storage

import (
	"errors"
	"math/big"
	"sort"
	"sync"
	"time"

	"github.com/CirillaQL/TDA596-Distributed-Systems-Labs/lab3/internal/ring"
)

var ErrEmptyName = errors.New("storage: file name must not be empty")

// Entry represents a versioned hashed file record on a Chord node.
type Entry struct {
	Name      string
	Key       *big.Int
	Content   string
	Version   uint64
	UpdatedAt int64
}

func (e Entry) Clone() Entry {
	return Entry{
		Name:      e.Name,
		Key:       ring.CloneID(e.Key),
		Content:   e.Content,
		Version:   e.Version,
		UpdatedAt: e.UpdatedAt,
	}
}

type Stats struct {
	Count      int
	TotalBytes int
}

// Store defines the concurrency-safe hash data storage interface.
type Store interface {
	Put(name, content string) (Entry, error)
	PutEntry(entry Entry) (applied bool, err error)
	PutBatch(entries []Entry) (applied int, err error)
	Get(name string) (Entry, bool)
	Has(name string) bool
	Delete(name string) bool
	DeleteBatch(names []string) int
	List() []Entry
	ListInRange(start, end *big.Int, inclusive bool) []Entry
	ListOutsideRange(start, end *big.Int, inclusive bool) []Entry
	ExtractOutsideRange(start, end *big.Int, inclusive bool) []Entry
	PruneOutsideRange(start, end *big.Int, inclusive bool) int
	Len() int
	Stats() Stats
}

// MemoryStore is an RWMutex-backed in-memory implementation of Store.
type MemoryStore struct {
	mu      sync.RWMutex
	entries map[string]Entry
}

var _ Store = (*MemoryStore)(nil)

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		entries: make(map[string]Entry),
	}
}

func (s *MemoryStore) Put(name, content string) (Entry, error) {
	if name == "" {
		return Entry{}, ErrEmptyName
	}

	key := ring.HashString(name)
	now := time.Now().UnixNano()

	s.mu.Lock()
	defer s.mu.Unlock()

	var nextVersion uint64 = 1
	if existing, ok := s.entries[name]; ok {
		nextVersion = existing.Version + 1
	}

	stored := Entry{
		Name:      name,
		Key:       key,
		Content:   content,
		Version:   nextVersion,
		UpdatedAt: now,
	}
	s.entries[name] = stored
	return stored.Clone(), nil
}

func (s *MemoryStore) PutEntry(entry Entry) (bool, error) {
	if entry.Name == "" {
		return false, ErrEmptyName
	}

	normalized := normalizeEntry(entry)

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.upsertLocked(normalized), nil
}

func (s *MemoryStore) PutBatch(entries []Entry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}

	normalized := make([]Entry, len(entries))
	for i, e := range entries {
		if e.Name == "" {
			return 0, ErrEmptyName
		}
		normalized[i] = normalizeEntry(e)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	applied := 0
	for _, e := range normalized {
		if s.upsertLocked(e) {
			applied++
		}
	}
	return applied, nil
}

func (s *MemoryStore) Get(name string) (Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	e, ok := s.entries[name]
	if !ok {
		return Entry{}, false
	}
	return e.Clone(), true
}

func (s *MemoryStore) Has(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	_, ok := s.entries[name]
	return ok
}

func (s *MemoryStore) Delete(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.entries[name]; !ok {
		return false
	}
	delete(s.entries, name)
	return true
}

func (s *MemoryStore) DeleteBatch(names []string) int {
	if len(names) == 0 {
		return 0
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	removed := 0
	for _, name := range names {
		if _, ok := s.entries[name]; ok {
			delete(s.entries, name)
			removed++
		}
	}
	return removed
}

func (s *MemoryStore) List() []Entry {
	s.mu.RLock()
	result := make([]Entry, 0, len(s.entries))
	for _, e := range s.entries {
		result = append(result, e.Clone())
	}
	s.mu.RUnlock()

	sortEntriesByName(result)
	return result
}

func (s *MemoryStore) ListInRange(start, end *big.Int, inclusive bool) []Entry {
	if start == nil || end == nil {
		return nil
	}
	startCopy := ring.CloneID(start)
	endCopy := ring.CloneID(end)

	s.mu.RLock()
	result := make([]Entry, 0)
	for _, e := range s.entries {
		if ring.Between(e.Key, startCopy, endCopy, inclusive) {
			result = append(result, e.Clone())
		}
	}
	s.mu.RUnlock()

	sortEntriesByName(result)
	return result
}

func (s *MemoryStore) ListOutsideRange(start, end *big.Int, inclusive bool) []Entry {
	if start == nil || end == nil {
		return nil
	}
	startCopy := ring.CloneID(start)
	endCopy := ring.CloneID(end)

	s.mu.RLock()
	result := make([]Entry, 0)
	for _, e := range s.entries {
		if !ring.Between(e.Key, startCopy, endCopy, inclusive) {
			result = append(result, e.Clone())
		}
	}
	s.mu.RUnlock()

	sortEntriesByName(result)
	return result
}

func (s *MemoryStore) ExtractOutsideRange(start, end *big.Int, inclusive bool) []Entry {
	if start == nil || end == nil {
		return nil
	}
	startCopy := ring.CloneID(start)
	endCopy := ring.CloneID(end)

	s.mu.Lock()
	result := make([]Entry, 0)
	for name, e := range s.entries {
		if !ring.Between(e.Key, startCopy, endCopy, inclusive) {
			result = append(result, e.Clone())
			delete(s.entries, name)
		}
	}
	s.mu.Unlock()

	sortEntriesByName(result)
	return result
}

func (s *MemoryStore) PruneOutsideRange(start, end *big.Int, inclusive bool) int {
	if start == nil || end == nil {
		return 0
	}
	startCopy := ring.CloneID(start)
	endCopy := ring.CloneID(end)

	s.mu.Lock()
	defer s.mu.Unlock()

	removed := 0
	for name, e := range s.entries {
		if !ring.Between(e.Key, startCopy, endCopy, inclusive) {
			delete(s.entries, name)
			removed++
		}
	}
	return removed
}

func (s *MemoryStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.entries)
}

func (s *MemoryStore) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	totalBytes := 0
	for _, e := range s.entries {
		totalBytes += len(e.Content)
	}
	return Stats{
		Count:      len(s.entries),
		TotalBytes: totalBytes,
	}
}

// upsertLocked applies entry under s.mu.Lock() using higher-Version / newer-UpdatedAt wins.
func (s *MemoryStore) upsertLocked(entry Entry) bool {
	if existing, ok := s.entries[entry.Name]; ok {
		if entry.Version < existing.Version {
			return false
		}
		if entry.Version == existing.Version && entry.UpdatedAt < existing.UpdatedAt {
			return false
		}
	}
	s.entries[entry.Name] = entry
	return true
}

func normalizeEntry(e Entry) Entry {
	key := ring.HashString(e.Name)
	version := e.Version
	if version == 0 {
		version = 1
	}
	updatedAt := e.UpdatedAt
	if updatedAt == 0 {
		updatedAt = time.Now().UnixNano()
	}
	return Entry{
		Name:      e.Name,
		Key:       key,
		Content:   e.Content,
		Version:   version,
		UpdatedAt: updatedAt,
	}
}

func sortEntriesByName(entries []Entry) {
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name < entries[j].Name
	})
}
