package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/export"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/usecase"
)

func TestLakeEndpointReadsOnlyAuthenticatedTenant(t *testing.T) {
	when := time.Date(2026, 11, 2, 10, 0, 0, 0, time.UTC)
	blob, err := export.Encode([]domain.ExportRecord{
		{ID: 1, EventID: "keep", TenantID: "acme", EventType: "click", CreatedAt: when},
		{ID: 2, EventID: "drop", TenantID: "globex", EventType: "click", CreatedAt: when},
	})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	path := filepath.Join(root, "year=2026", "month=11", "day=02", "tenant=acme", "events-1-2.parquet")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, blob, 0o644); err != nil {
		t.Fatal(err)
	}
	store, err := export.NewDirStore(root)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := middleware.NewTenantAuth("", map[string]string{"key-a": "acme"})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Read(NewLakeHandler(usecase.NewLakeService(export.NewLake(store, ""))).Handle)
	req := httptest.NewRequest(http.MethodGet, "/api/analytics/lake?from=2026-11-02T00:00:00Z&to=2026-11-03T00:00:00Z&type=click", nil)
	req.Header.Set("X-API-Key", "key-a")
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Events []domain.LakeEvent `json:"events"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Events) != 1 || body.Events[0].EventID != "keep" {
		t.Fatalf("events = %+v", body.Events)
	}
}
