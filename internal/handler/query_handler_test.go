package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/repository"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/usecase"
)

func TestQueryEndpointUsesAuthenticatedTenant(t *testing.T) {
	repo, err := repository.NewMemoryRepository(10, "")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 2, 15, 10, 0, 0, time.UTC)
	for _, e := range []*domain.Event{
		{ID: "1", TenantID: "acme", EventType: "click", Timestamp: base},
		{ID: "2", TenantID: "globex", EventType: "click", Timestamp: base},
	} {
		if err := repo.Save(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
	svc := usecase.NewAnalyticsService(1, repo)
	auth, err := middleware.NewTenantAuth("", map[string]string{"key-a": "acme"})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Read(NewAnalyticsHandler(svc).HandleQuery)
	req := httptest.NewRequest(http.MethodGet, "/api/analytics/query?from=2026-12-02T15:00:00Z&to=2026-12-02T16:00:00Z&interval=hour&type=click", nil)
	req.Header.Set("X-API-Key", "key-a")
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		TenantID string                   `json:"tenant_id"`
		Buckets  []domain.AnalyticsBucket `json:"buckets"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.TenantID != "acme" || len(body.Buckets) != 1 || body.Buckets[0].Count != 1 {
		t.Fatalf("respuesta = %+v", body)
	}
}
