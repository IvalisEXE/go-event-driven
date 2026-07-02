// Package event nyediain "amplop" standar (envelope) buat semua event
// yang lewat di sistem. Ini penting: consumer JANGAN pernah baca raw
// payload tanpa envelope, karena kita butuh metadata ini buat tracing,
// retry, dan idempotency.
package event

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Envelope adalah bentuk event yang dikirim lewat broker apapun
// (in-memory, Kafka, RabbitMQ, SQS — semua sama bentuknya).
type Envelope struct {
	ID          string          `json:"id"`           // unique id per event, dipakai buat idempotency & DLQ tracking
	Type        string          `json:"type"`         // contoh: "order.created", "payment.failed"
	AggregateID string          `json:"aggregate_id"` // id entity terkait, contoh: order_id
	Payload     json.RawMessage `json:"payload"`       // data asli, di-defer parse-nya biar broker ga perlu tau struct-nya
	OccurredAt  time.Time       `json:"occurred_at"`
	RequestID   string          `json:"request_id,omitempty"` // buat nyambungin ke trace HTTP asal
	RetryCount  int             `json:"retry_count"`          // berapa kali udah dicoba ulang
}

// New bikin envelope baru dari payload struct apapun.
func New(eventType, aggregateID string, payload interface{}, requestID string) (Envelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{
		ID:          uuid.NewString(),
		Type:        eventType,
		AggregateID: aggregateID,
		Payload:     raw,
		OccurredAt:  time.Now(),
		RequestID:   requestID,
	}, nil
}

// Decode ngeparse payload ke struct tujuan.
func (e Envelope) Decode(dest interface{}) error {
	return json.Unmarshal(e.Payload, dest)
}
