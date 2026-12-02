package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/observability"
)

func TestRedriveWriteDeadlineThroughMiddleware(t *testing.T) {
	var audit bytes.Buffer
	admin, err := middleware.NewAdminAuth(context.Background(), middleware.AdminConfig{
		LegacyAPIKey: "test-key", AllowLegacyKey: true,
	}, &audit)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := admin.Audit("dlq.redrive", "/api/dlq/redrive", admin.Authorize(middleware.RoleOperator,
		adminLongWriteDeadline(func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(150 * time.Millisecond)
			w.WriteHeader(http.StatusNoContent)
		})))
	server := httptest.NewUnstartedServer(observability.TraceHTTP(observability.Instrument("/api/dlq/redrive", endpoint)))
	server.Config.WriteTimeout = 50 * time.Millisecond
	server.Start()
	defer server.Close()
	req, err := http.NewRequest(http.MethodPost, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-API-Key", "test-key")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, audit = %s", resp.StatusCode, audit.String())
	}
}
