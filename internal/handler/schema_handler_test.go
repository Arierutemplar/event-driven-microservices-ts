package handler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/usecase"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestInvalidSchemaReturns422(t *testing.T) {
	repo := &captureRepo{got: make(chan *domain.Event, 1)}
	svc := usecase.NewAnalyticsService(4, repo)
	auth, err := middleware.NewTenantAuth("", map[string]string{"key-a": "acme"})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Ingest(NewAnalyticsHandler(svc).HandleIngest)
	req := httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader(
		`{"id":"p1","event_type":"purchase","payload":{"amount":"doce"}}`))
	req.Header.Set("X-API-Key", "key-a")
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	select {
	case <-repo.got:
		t.Fatal("el evento inválido no debe persistirse")
	case <-time.After(50 * time.Millisecond):
	}

	metrics := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(metrics.Body.String(), `analytics_schema_rejected_total{event_type="purchase",reason="invalid_payload",schema_version="v1"}`) {
		t.Fatalf("métrica ausente:\n%s", metrics.Body.String())
	}
}
