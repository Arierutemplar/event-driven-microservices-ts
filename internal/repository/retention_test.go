package repository

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestPostgresRetentionRespectsWatermarkAndBatch(t *testing.T) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN no definido")
	}
	ctx := context.Background()
	r, err := NewPostgresRepository(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	var existing int
	if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&existing); err != nil {
		t.Fatal(err)
	}
	if existing != 0 {
		t.Skip("retention test requires an isolated empty database")
	}
	var oldLast int64
	var oldPending *int64
	if err := r.pool.QueryRow(ctx, `SELECT last_id, pending_to FROM export_state WHERE name='parquet'`).Scan(&oldLast, &oldPending); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = r.pool.Exec(ctx, `DELETE FROM events WHERE tenant_id='retention-test'`)
		_, _ = r.pool.Exec(ctx, `UPDATE export_state SET last_id=$1, pending_to=$2 WHERE name='parquet'`, oldLast, oldPending)
	})
	var ids [4]int64
	for i := range ids {
		if err := r.pool.QueryRow(ctx, `INSERT INTO events (tenant_id, event_id, ingested_at)
			VALUES ('retention-test', $1, now() - interval '2 days') RETURNING id`, string(rune('a'+i))).Scan(&ids[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.pool.Exec(ctx, `UPDATE events SET ingested_at=now() WHERE id=$1`, ids[2]); err != nil {
		t.Fatal(err)
	}
	if _, err := r.pool.Exec(ctx, `UPDATE export_state SET last_id=$1, pending_to=$2 WHERE name='parquet'`, ids[2], ids[3]); err != nil {
		t.Fatal(err)
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT id FROM events WHERE id=$1 FOR UPDATE`, ids[0]); err != nil {
		t.Fatal(err)
	}
	n, err := r.PurgeExported(ctx, 24*time.Hour, 1)
	if err != nil || n != 1 {
		t.Fatalf("locked-row purge=%d err=%v", n, err)
	}
	var lockedExists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM events WHERE id=$1)`, ids[0]).Scan(&lockedExists); err != nil || !lockedExists {
		t.Fatalf("locked row exists=%v err=%v", lockedExists, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int64{1, 0} {
		n, err := r.PurgeExported(ctx, 24*time.Hour, 1)
		if err != nil || n != want {
			t.Fatalf("purged=%d want=%d err=%v", n, want, err)
		}
	}
	var remaining int
	if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE id IN ($1, $2)`, ids[2], ids[3]).Scan(&remaining); err != nil || remaining != 2 {
		t.Fatalf("pending event count=%d err=%v", remaining, err)
	}
}
