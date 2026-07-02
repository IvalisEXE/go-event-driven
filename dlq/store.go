// Package dlq (Dead Letter Queue) adalah "tempat sampah terhormat" buat
// event yang GAGAL TERUS setelah dicoba berkali-kali. Tujuannya:
//  1. Consumer utama ga stuck nge-retry event yang emang selalu gagal
//     (misal payload-nya corrupt / bug di handler) — biar event lain
//     di belakangnya tetep bisa diproses.
//  2. Event yang gagal ga hilang gitu aja — bisa di-inspect manual,
//     di-fix, terus di-replay ulang ke topic asal.
package dlq

import (
	"context"
	"sync"
	"time"

	"github.com/IvalisEXE/go-event-driven/event"
)

// FailedEvent adalah record event yang udah nyerah di-retry.
type FailedEvent struct {
	Envelope   event.Envelope
	Topic      string
	LastError  string
	FailedAt   time.Time
	RetryCount int
}

// Store interface-nya. Di production biasanya tabel DB (dead_letter_events)
// atau topic khusus "orders.DLQ" di Kafka/RabbitMQ, supaya tim ops bisa
// query & replay dari situ.
type Store interface {
	Push(ctx context.Context, f FailedEvent) error
	List(ctx context.Context) ([]FailedEvent, error)
}

// MemoryStore implementasi in-memory buat demo.
type MemoryStore struct {
	mu    sync.Mutex
	items []FailedEvent
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

func (s *MemoryStore) Push(ctx context.Context, f FailedEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = append(s.items, f)
	return nil
}

func (s *MemoryStore) List(ctx context.Context) ([]FailedEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]FailedEvent, len(s.items))
	copy(out, s.items)
	return out, nil
}
