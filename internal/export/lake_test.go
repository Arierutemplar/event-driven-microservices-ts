package export

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
)

func TestLakeReadsEncodedParquetByTenantAndType(t *testing.T) {
	when := time.Date(2026, 11, 2, 10, 15, 0, 0, time.UTC)
	rows := []domain.ExportRecord{
		{ID: 1, EventID: "a", TenantID: "acme", EventType: "click", UserID: "u", CreatedAt: when, Payload: `{"n":1}`},
		{ID: 2, EventID: "b", TenantID: "acme", EventType: "purchase", UserID: "u", CreatedAt: when.Add(time.Minute)},
		{ID: 3, EventID: "c", TenantID: "globex", EventType: "click", UserID: "u", CreatedAt: when},
	}
	blob, err := Encode(rows[:2])
	if err != nil {
		t.Fatal(err)
	}
	other, err := Encode(rows[2:])
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	for key, data := range map[string][]byte{
		"year=2026/month=11/day=02/tenant=acme/events-1-2.parquet":   blob,
		"year=2026/month=11/day=02/tenant=globex/events-3-3.parquet": other,
	} {
		path := filepath.Join(root, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	store, err := NewDirStore(root)
	if err != nil {
		t.Fatal(err)
	}
	got, err := NewLake(store, "").Read(context.Background(), domain.LakeFilter{
		TenantID: "acme", From: when.Add(-time.Hour), To: when.Add(2 * time.Hour), EventType: "click",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].EventID != "a" || got[0].TenantID != "acme" || got[0].Payload != `{"n":1}` {
		t.Fatalf("filas = %+v", got)
	}
}
