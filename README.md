# eventbus — Event-Driven, Simple Version

Contoh implementasi event-driven architecture di Go yang nyakup konsep-konsep
inti yang wajib dipahami sebelum pindah ke Kafka/RabbitMQ beneran. Broker
di sini in-memory (biar langsung bisa `go run` tanpa infra), tapi
interface-nya (`broker.Broker`) didesain supaya swap ke Kafka/RabbitMQ
cuma ganti 1 baris — business logic (consumer, outbox, DLQ) ga berubah.

## Konsep yang ke-cover

### 1. Event Envelope (`event/`)
Setiap event dibungkus format standar: `id`, `type`, `aggregate_id`, `payload`,
`occurred_at`, `retry_count`. Konsumer ga pernah baca raw JSON tanpa amplop ini.

### 2. Outbox Pattern (`outbox/`)
Masalah klasik: nyimpen data ke DB + publish event adalah 2 operasi terpisah.
Kalau publish gagal setelah DB commit sukses → event ilang selamanya.

**Solusi**: simpan event ke tabel `outbox` DALAM TRANSAKSI DB YANG SAMA
dengan data bisnis. Proses terpisah (`Relay`) polling tabel itu, publish
ke broker, baru tandain published. Kalau Relay crash di tengah, event
masih ada di tabel, bakal ke-publish lagi pas nyala ulang.

```
tx.Begin()
tx.Create(&order)
outboxStore.SaveTx(ctx, tx, "order.created", evt)   // event, TX SAMA
tx.Commit()                                          // atomic
```

### 3. At-Least-Once + Idempotency (`idempotency/`)
Broker (Kafka/RabbitMQ/SQS) itu **at-least-once delivery** — event BISA
terkirim dobel (consumer crash abis proses tapi sebelum ack, dsb).
Makanya consumer WAJIB idempotent: cek dulu `event_id` udah pernah
diproses apa belum, sebelum jalanin handler.

### 4. Retry + Exponential Backoff (`consumer/`)
Handler gagal → jangan langsung nyerah, tapi jangan langsung retry
rapid-fire juga (bisa DDoS diri sendiri / downstream service). Delay-nya
naik tiap percobaan: 200ms → 400ms → 800ms → ...

### 5. Dead Letter Queue (`dlq/`)
Setelah `MaxRetries` tercapai dan masih gagal, event dipindahin ke DLQ,
BUKAN di-retry selamanya. Kenapa penting:
- Event lain di belakangnya ga ikut ketahan (head-of-line blocking).
- Event yang gagal ga hilang — bisa di-inspect manual & di-replay ulang
  setelah bug-nya di-fix.

## Cara jalanin demo

```bash
cd example
go run main.go
```

Yang bakal kejadian:
1. Order dibuat → event `order.created` masuk ke outbox.
2. `Relay` polling tiap 300ms, nemu event belum published, publish ke broker.
3. Ada 2 consumer group listen topic yang sama (mirip Kafka consumer group):
   - `inventory-service` → handler sukses, event langsung "processed".
   - `email-service` → handler SENGAJA selalu gagal → retry 3x dengan
     backoff naik → abis MaxRetries, masuk DLQ.
4. Di akhir program, isi DLQ di-print.

## Cara ganti ke broker beneran

Cukup implement interface `broker.Broker` (`Publish` + `Subscribe`) pakai
`segmentio/kafka-go` atau `rabbitmq/amqp091-go`. Semua kode di `outbox/`,
`consumer/`, `idempotency/`, `dlq/` ga perlu diubah sama sekali karena
mereka cuma gantung ke interface, bukan implementasi konkret.

Idempotency & Outbox store juga sama — ganti `MemoryStore` jadi implementasi
Postgres/Redis, interface-nya tetep.

## Yang belum di-cover (next level kalau udah kepake)

- Consumer group rebalancing (khusus Kafka)
- Message ordering guarantee per partition/key
- Poison message detection lebih canggih (bukan cuma "selalu gagal",
  tapi juga "gagal beda-beda tiap kali" / non-deterministic error)
- Schema registry / event versioning (`order.created.v2`)
- Saga pattern buat distributed transaction lintas beberapa service
