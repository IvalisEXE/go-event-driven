package outbox

import (
	"context"
	"sync"
	"time"

	"github.com/IvalisEXE/go-event-driven/event"
	"github.com/google/uuid"
)

// MemoryStore implementasi in-memory buat demo/testing. Di production
// ganti pakai tabel DB beneran (lihat komentar di store.go), karena
// outbox HARUS persistent & ikut transaksi DB.
type MemoryStore struct {
	mu      sync.Mutex
	records map[string]*Record
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{records: make(map[string]*Record)}
}

// SaveTx di versi in-memory ini ga beneran transactional (cuma demo).
// Di production, txHandle harus dipakai buat INSERT dalam transaksi
// yang sama dengan data bisnis lo.
func (s *MemoryStore) SaveTx(ctx context.Context, txHandle interface{}, topic string, evt event.Envelope) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := uuid.NewString()
	s.records[id] = &Record{
		ID:        id,
		Topic:     topic,
		Envelope:  evt,
		CreatedAt: time.Now(),
	}
	return nil
}

func (s *MemoryStore) FetchUnpublished(ctx context.Context, limit int) ([]Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []Record
	for _, r := range s.records {
		if r.PublishedAt == nil {
			out = append(out, *r)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *MemoryStore) MarkPublished(ctx context.Context, recordID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.records[recordID]; ok {
		now := time.Now()
		r.PublishedAt = &now
	}
	return nil
}
