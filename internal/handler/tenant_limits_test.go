package handler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/usecase"
)

func TestTenantPayloadLimitUsesAuthenticatedTenant(t *testing.T) {
	repo := &captureRepo{got: make(chan *domain.Event, 4)}
	svc := usecase.NewAnalyticsService(10, repo)
	auth, err := middleware.NewTenantAuth("", map[string]string{"key-a": "tenant-a", "key-b": "tenant-b"})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Ingest(NewAnalyticsHandler(svc).WithPayloadLimits(map[string]int{"tenant-a": 3}).HandleIngest)
	for _, tc := range []struct {
		key, body string
		want      int
	}{
		{"key-a", `{"event_type":"click","tenant_id":"tenant-b","payload":"a"}`, http.StatusAccepted},
		{"key-a", `{"event_type":"click","tenant_id":"tenant-b","payload":"ab"}`, http.StatusRequestEntityTooLarge},
		{"key-b", `{"event_type":"click","payload":"ab"}`, http.StatusAccepted},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader(tc.body))
		req.Header.Set("X-API-Key", tc.key)
		rec := httptest.NewRecorder()
		h(rec, req)
		if rec.Code != tc.want {
			t.Errorf("key=%s status=%d want=%d: %s", tc.key, rec.Code, tc.want, rec.Body)
		}
	}
}
