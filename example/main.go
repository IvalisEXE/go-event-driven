package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/IvalisEXE/go-event-driven/broker"
	"github.com/IvalisEXE/go-event-driven/consumer"
	"github.com/IvalisEXE/go-event-driven/dlq"
	"github.com/IvalisEXE/go-event-driven/event"
	"github.com/IvalisEXE/go-event-driven/idempotency"
	"github.com/IvalisEXE/go-event-driven/outbox"
)

// simple logger hook buat demo (di real project, ganti pakai corelogger)
func logHook(ctx context.Context, msg string, fields map[string]interface{}) {
	fmt.Printf("[LOG] %s %v\n", msg, fields)
}

type OrderCreated struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()

	// --- setup semua komponen ---
	b := broker.NewMemoryBroker()
	outboxStore := outbox.NewMemoryStore()
	idemStore := idempotency.NewMemoryStore()
	dlqStore := dlq.NewMemoryStore()

	relay := outbox.NewRelay(outboxStore, b, 300*time.Millisecond, 50).OnLog(logHook)
	go relay.Start(ctx)

	// --- consumer 1: "email-service", handler SELALU GAGAL -> demo retry + DLQ ---
	failingHandler := func(ctx context.Context, evt event.Envelope) error {
		return errors.New("smtp connection refused") // simulasi selalu gagal
	}
	wrappedFailing := consumer.Wrap(consumer.Options{
		MaxRetries:  3,
		BaseBackoff: 200 * time.Millisecond,
		Topic:       "order.created",
		Idempotency: idemStore,
		DLQ:         dlqStore,
		OnEventLog:  logHook,
	}, failingHandler)
	b.Subscribe(ctx, "order.created", "email-service", wrappedFailing)

	// --- consumer 2: "inventory-service", handler SUKSES -> demo happy path ---
	successHandler := func(ctx context.Context, evt event.Envelope) error {
		var payload OrderCreated
		_ = evt.Decode(&payload)
		fmt.Printf(">> inventory-service: reserving stock for order %s (amount=%d)\n", payload.OrderID, payload.Amount)
		return nil
	}
	wrappedSuccess := consumer.Wrap(consumer.Options{
		MaxRetries:  3,
		Topic:       "order.created",
		Idempotency: idemStore,
		DLQ:         dlqStore,
		OnEventLog:  logHook,
	}, successHandler)
	b.Subscribe(ctx, "order.created", "inventory-service", wrappedSuccess)

	// --- simulasi: service layer bikin order ---
	// di real project ini di dalam DB transaction yang sama dengan
	// `INSERT INTO orders`, lihat komentar di outbox/store.go
	order := OrderCreated{OrderID: "ORD-001", Amount: 150000}
	evt, _ := event.New("order.created", order.OrderID, order, "req-abc-123")
	_ = outboxStore.SaveTx(ctx, nil, "order.created", evt)
	fmt.Println("order saved + event queued to outbox")

	// tunggu semua proses jalan (relay publish, consumer retry sampe DLQ, dst)
	<-ctx.Done()

	// --- cek isi DLQ di akhir ---
	failed, _ := dlqStore.List(context.Background())
	fmt.Println("\n=== DLQ CONTENTS ===")
	for _, f := range failed {
		fmt.Printf("event_id=%s type=%s last_error=%q retry_count=%d\n", f.Envelope.ID, f.Envelope.Type, f.LastError, f.RetryCount)
	}
}
