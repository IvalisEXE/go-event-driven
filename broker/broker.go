// Package broker adalah abstraksi transport. Business logic cuma kenal
// interface ini — implementasinya bisa in-memory (buat dev/testing),
// atau Kafka/RabbitMQ/SQS di production. Ganti implementasi = ganti satu
// baris di main.go, ga perlu ubah consumer/publisher code.
package broker

import (
	"context"

	"github.com/IvalisEXE/go-event-driven/event"
)

// Publisher: siapapun yang mau nerbitin event (biasanya dipanggil dari outbox.Relay,
// BUKAN langsung dari service layer — lihat kenapa di package outbox).
type Publisher interface {
	Publish(ctx context.Context, topic string, evt event.Envelope) error
}

// Handler adalah fungsi yang ngerjain business logic buat satu event.
// Return error → event dianggap gagal diproses → masuk alur retry.
type Handler func(ctx context.Context, evt event.Envelope) error

// Subscriber: consumer yang listen ke topic tertentu.
type Subscriber interface {
	// Subscribe daftarin handler buat topic. groupName dipakai biar
	// broker tau consumer ini "siapa" (penting di Kafka consumer group / RabbitMQ queue name).
	Subscribe(ctx context.Context, topic, groupName string, handler Handler) error
}

// Broker gabungan keduanya, biar gampang di-inject.
type Broker interface {
	Publisher
	Subscriber
}
