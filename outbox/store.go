// Package outbox implement Transactional Outbox Pattern.
//
// MASALAH yang diselesaikan:
//
//	Kalau kita nyimpen data ("order created") ke DB terus langsung publish
//	event ke broker sebagai 2 operasi terpisah, ada celah:
//	  - DB commit sukses, tapi publish ke broker gagal (network down dll)
//	    -> event ILANG, sistem lain ga pernah tau order ini dibuat.
//	  - Publish sukses duluan, tapi DB commit gagal/rollback
//	    -> event "hantu", ngasih tau ada order yang sebenernya ga pernah ke-save.
//
// SOLUSI: jangan publish langsung. Simpan event ke tabel "outbox" DALAM
// TRANSAKSI DB YANG SAMA dengan data bisnisnya (jadi 1 atomic commit).
// Proses terpisah (Relay) polling tabel outbox, publish ke broker,
// baru tandain "published". Kalau Relay crash di tengah jalan, event
// tetep ada di tabel & bakal ke-publish lagi pas Relay nyala ulang
// (makanya consumer WAJIB idempotent — connect ke package idempotency).
package outbox

import (
	"context"
	"time"

	"github.com/IvalisEXE/go-event-driven/event"
)

// Record adalah baris di tabel outbox.
type Record struct {
	ID          string
	Topic       string
	Envelope    event.Envelope
	CreatedAt   time.Time
	PublishedAt *time.Time // nil = belum ke-publish
}

// Store adalah interface ke tabel outbox. Di production ini implementasinya
// pakai GORM/sql, dengan Save() dipanggil di DALAM transaksi yang sama
// dengan `INSERT INTO orders ...`. Lihat contoh SQL di bawah.
//
// Contoh pemakaian di service layer (pseudo-code):
//
//	tx := db.Begin()
//	tx.Create(&order)                                  // data bisnis
//	env, _ := event.New("order.created", order.ID, order, requestID)
//	outboxStore.SaveTx(ctx, tx, "orders", env)          // event, TX SAMA
//	tx.Commit()                                          // atomic: dua-duanya sukses/gagal bareng
type Store interface {
	// SaveTx nyimpen event ke outbox. txHandle adalah handle transaksi DB
	// (misal *gorm.DB yang lagi dalam Begin()) — dibikin `interface{}` di sini
	// biar package ini ga perlu depend ke GORM/sql library tertentu.
	SaveTx(ctx context.Context, txHandle interface{}, topic string, evt event.Envelope) error

	// FetchUnpublished diambil oleh Relay secara berkala.
	FetchUnpublished(ctx context.Context, limit int) ([]Record, error)

	// MarkPublished dipanggil Relay setelah sukses publish ke broker.
	MarkPublished(ctx context.Context, recordID string) error
}
