// Package idempotency nyimpen "sudah pernah diproses" per event ID.
// Kenapa penting: broker (Kafka/RabbitMQ/SQS) itu at-least-once delivery,
// artinya event BISA dikirim lebih dari sekali (misal consumer crash abis
// proses tapi sebelum ack). Tanpa idempotency, handler bisa jalan 2x —
// bahaya banget kalau itu misal "charge customer" atau "kirim email".
package idempotency

import (
	"context"
	"sync"
)

// Store adalah interface-nya. Di production biasanya diimplement pakai
// Redis (SETNX dengan TTL) atau tabel DB unique constraint di event_id,
// BUKAN in-memory kayak contoh ini (karena harus survive restart & sharing antar pod).
type Store interface {
	// IsProcessed cek apakah event ID ini udah pernah sukses diproses.
	IsProcessed(ctx context.Context, eventID string) (bool, error)
	// MarkProcessed nandain event ID udah selesai diproses (dipanggil SETELAH handler sukses).
	MarkProcessed(ctx context.Context, eventID string) error
}

// MemoryStore implementasi in-memory buat demo/testing.
type MemoryStore struct {
	mu   sync.RWMutex
	seen map[string]bool
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{seen: make(map[string]bool)}
}

func (s *MemoryStore) IsProcessed(ctx context.Context, eventID string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.seen[eventID], nil
}

func (s *MemoryStore) MarkProcessed(ctx context.Context, eventID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen[eventID] = true
	return nil
}
