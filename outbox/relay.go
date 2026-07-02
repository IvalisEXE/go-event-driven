package outbox

import (
	"context"
	"time"

	"github.com/IvalisEXE/go-event-driven/broker"
)

// Relay adalah proses background yang polling tabel outbox tiap interval
// tertentu, publish record yang belum ke-publish ke broker, terus tandain
// published. Jalanin sebagai goroutine terpisah (atau worker/cronjob
// terpisah di production untuk skala lebih besar).
type Relay struct {
	store    Store
	pub      broker.Publisher
	interval time.Duration
	batch    int
	onLog    func(ctx context.Context, msg string, fields map[string]interface{})
}

func NewRelay(store Store, pub broker.Publisher, interval time.Duration, batch int) *Relay {
	if interval == 0 {
		interval = 1 * time.Second
	}
	if batch == 0 {
		batch = 50
	}
	return &Relay{
		store:    store,
		pub:      pub,
		interval: interval,
		batch:    batch,
		onLog:    func(ctx context.Context, msg string, fields map[string]interface{}) {},
	}
}

// OnLog pasang hook logging (isi pakai corelogger dari main.go).
func (r *Relay) OnLog(fn func(ctx context.Context, msg string, fields map[string]interface{})) *Relay {
	r.onLog = fn
	return r
}

// Start jalanin polling loop. Blocking — panggil `go relay.Start(ctx)`.
func (r *Relay) Start(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.tick(ctx)
		}
	}
}

func (r *Relay) tick(ctx context.Context) {
	records, err := r.store.FetchUnpublished(ctx, r.batch)
	if err != nil {
		r.onLog(ctx, "outbox fetch failed", map[string]interface{}{"error": err.Error()})
		return
	}

	for _, rec := range records {
		if err := r.pub.Publish(ctx, rec.Topic, rec.Envelope); err != nil {
			// sengaja GA di-mark published kalau gagal, biar dicoba lagi tick berikutnya.
			r.onLog(ctx, "outbox publish failed, will retry next tick", map[string]interface{}{
				"event_id": rec.Envelope.ID, "topic": rec.Topic, "error": err.Error(),
			})
			continue
		}
		if err := r.store.MarkPublished(ctx, rec.ID); err != nil {
			r.onLog(ctx, "outbox mark published failed", map[string]interface{}{
				"record_id": rec.ID, "error": err.Error(),
			})
			continue
		}
		r.onLog(ctx, "outbox event published", map[string]interface{}{
			"event_id": rec.Envelope.ID, "topic": rec.Topic, "type": rec.Envelope.Type,
		})
	}
}
