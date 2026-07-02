// Package consumer nyediain Wrap(): bungkus handler biasa jadi handler
// yang punya retry+backoff, idempotency check, dan otomatis lempar ke DLQ
// kalau udah nyerah. Ini yang bikin "semua ilmu"-nya kepake bareng.
package consumer

import (
	"context"
	"math"
	"time"

	"github.com/IvalisEXE/go-event-driven/broker"
	"github.com/IvalisEXE/go-event-driven/dlq"
	"github.com/IvalisEXE/go-event-driven/event"
	"github.com/IvalisEXE/go-event-driven/idempotency"
)

// Options buat konfigurasi retry policy.
type Options struct {
	MaxRetries  int           // default 3
	BaseBackoff time.Duration // default 200ms, dipakai buat exponential backoff
	Topic       string        // dipakai buat pencatatan di DLQ
	Idempotency idempotency.Store
	DLQ         dlq.Store
	OnEventLog  func(ctx context.Context, msg string, fields map[string]interface{}) // hook opsional buat logging (isi pake corelogger)
}

func defaultOptions(o Options) Options {
	if o.MaxRetries == 0 {
		o.MaxRetries = 3
	}
	if o.BaseBackoff == 0 {
		o.BaseBackoff = 200 * time.Millisecond
	}
	if o.OnEventLog == nil {
		o.OnEventLog = func(ctx context.Context, msg string, fields map[string]interface{}) {}
	}
	return o
}

// Wrap bungkus handler asli. Pasang hasil Wrap() ini ke broker.Subscribe(),
// BUKAN handler mentah.
//
// Alur:
//  1. Cek idempotency — kalau event ID ini udah pernah SUKSES diproses, skip (ga di-handle lagi).
//  2. Jalanin handler asli.
//  3. Kalau sukses → mark processed (idempotency), selesai.
//  4. Kalau gagal → retry dengan exponential backoff (200ms, 400ms, 800ms, ...).
//  5. Kalau udah retry sampe MaxRetries dan masih gagal → push ke DLQ, STOP
//     (ga infinite loop, event lain di belakang tetep jalan).
func Wrap(opts Options, handler broker.Handler) broker.Handler {
	opts = defaultOptions(opts)

	return func(ctx context.Context, evt event.Envelope) error {
		if opts.Idempotency != nil {
			done, err := opts.Idempotency.IsProcessed(ctx, evt.ID)
			if err == nil && done {
				opts.OnEventLog(ctx, "event skipped (already processed)", map[string]interface{}{
					"event_id": evt.ID, "type": evt.Type,
				})
				return nil
			}
		}

		var lastErr error
		for attempt := 0; attempt <= opts.MaxRetries; attempt++ {
			evt.RetryCount = attempt

			if attempt > 0 {
				backoff := time.Duration(float64(opts.BaseBackoff) * math.Pow(2, float64(attempt-1)))
				opts.OnEventLog(ctx, "retrying event", map[string]interface{}{
					"event_id": evt.ID, "type": evt.Type, "attempt": attempt, "backoff": backoff.String(),
				})
				select {
				case <-time.After(backoff):
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			err := handler(ctx, evt)
			if err == nil {
				if opts.Idempotency != nil {
					_ = opts.Idempotency.MarkProcessed(ctx, evt.ID)
				}
				opts.OnEventLog(ctx, "event processed", map[string]interface{}{
					"event_id": evt.ID, "type": evt.Type, "attempt": attempt,
				})
				return nil
			}
			lastErr = err

			opts.OnEventLog(ctx, "event handler failed", map[string]interface{}{
				"event_id": evt.ID, "type": evt.Type, "attempt": attempt, "error": err.Error(),
			})
		}

		// udah nyerah -> DLQ
		if opts.DLQ != nil {
			_ = opts.DLQ.Push(ctx, dlq.FailedEvent{
				Envelope:   evt,
				Topic:      opts.Topic,
				LastError:  lastErr.Error(),
				FailedAt:   time.Now(),
				RetryCount: evt.RetryCount,
			})
			opts.OnEventLog(ctx, "event moved to DLQ", map[string]interface{}{
				"event_id": evt.ID, "type": evt.Type, "error": lastErr.Error(),
			})
		}

		return nil // sengaja return nil: event ini "selesai" (dibuang ke DLQ), bukan ngeblokir queue
	}
}
