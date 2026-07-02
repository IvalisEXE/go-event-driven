package broker

import (
	"context"
	"sync"

	"github.com/IvalisEXE/go-event-driven/event"
)

// MemoryBroker adalah broker in-memory pakai Go channel. Cocok buat
// dev/testing/belajar konsep. Di production ganti ke Kafka/RabbitMQ,
// tapi behavior yang dipelajari di sini (retry, DLQ, idempotency) SAMA PERSIS.
type MemoryBroker struct {
	mu     sync.RWMutex
	queues map[string]chan queuedMsg // key: topic+"|"+group -> tiap group punya queue sendiri (mirip consumer group)
}

type queuedMsg struct {
	evt event.Envelope
}

func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{queues: make(map[string]chan queuedMsg)}
}

func (b *MemoryBroker) key(topic, group string) string {
	return topic + "|" + group
}

func (b *MemoryBroker) Publish(ctx context.Context, topic string, evt event.Envelope) error {
	b.mu.RLock()
	defer b.mu.RUnlock()

	// broadcast ke semua consumer group yang subscribe topic ini,
	// biar mirip kayak Kafka: tiap consumer group dapet copy event yang sama.
	for k, ch := range b.queues {
		if hasPrefixTopic(k, topic) {
			select {
			case ch <- queuedMsg{evt: evt}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func (b *MemoryBroker) Subscribe(ctx context.Context, topic, group string, handler Handler) error {
	b.mu.Lock()
	k := b.key(topic, group)
	ch, exists := b.queues[k]
	if !exists {
		ch = make(chan queuedMsg, 100) // buffered, simulasi queue
		b.queues[k] = ch
	}
	b.mu.Unlock()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-ch:
				_ = handler(ctx, msg.evt) // error handling & retry di-handle consumer.Wrapper, bukan di sini
			}
		}
	}()
	return nil
}

func hasPrefixTopic(key, topic string) bool {
	return len(key) > len(topic) && key[:len(topic)] == topic && key[len(topic)] == '|'
}
