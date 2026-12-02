package repository

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
)

func TestTenantExportSnapshotAndIsolation(t *testing.T) {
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
	tenant := fmt.Sprintf("tenant-export-%d", time.Now().UnixNano())
	other := tenant + "-other"
	t.Cleanup(func() {
		_, _ = r.pool.Exec(ctx, `DELETE FROM events WHERE tenant_id=$1 OR tenant_id=$2`, tenant, other)
	})
	for _, row := range []struct{ tenant, event string }{
		{tenant, "one"}, {tenant, "two"}, {other, "other"},
	} {
		if _, err := r.pool.Exec(ctx, `INSERT INTO events (tenant_id, event_id) VALUES ($1,$2)`, row.tenant, row.event); err != nil {
			t.Fatal(err)
		}
	}
	var records []domain.ExportRecord
	err = r.ExportTenant(ctx, tenant, func(record domain.ExportRecord) error {
		records = append(records, record)
		if len(records) == 1 {
			if _, err := r.pool.Exec(ctx, `INSERT INTO events (tenant_id,event_id) VALUES ($1,'new')`, tenant); err != nil {
				return err
			}
			if _, err := r.pool.Exec(ctx, `DELETE FROM events WHERE tenant_id=$1 AND event_id='two'`, tenant); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil || len(records) != 2 || records[0].EventID != "one" || records[1].EventID != "two" {
		t.Fatalf("snapshot: records=%+v err=%v", records, err)
	}
}
