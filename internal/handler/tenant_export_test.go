package handler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
)

type testTenantExport struct{ fail, failBefore bool }

func (s testTenantExport) ExportTenant(_ context.Context, tenant string, emit func(domain.ExportRecord) error) error {
	if s.failBefore {
		return errors.New("db failure")
	}
	if err := emit(domain.ExportRecord{ID: 1, TenantID: tenant, EventID: "one", Payload: `{"x":1}`}); err != nil {
		return err
	}

	if s.fail {
		return errors.New("db failure")
	}
	return emit(domain.ExportRecord{ID: 2, TenantID: tenant, EventID: "two"})
}

func TestTenantExportFailureBeforeStreamingReturnsError(t *testing.T) {
	h := TenantExport(testTenantExport{failBefore: true})
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/api/admin/tenant-export?tenant_id=acme", nil))
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "complete") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body)
	}
}

func TestTenantExportManifestAndAudit(t *testing.T) {
	for _, fail := range []bool{false, true} {
		var audit bytes.Buffer
		auth, err := middleware.NewAdminAuth(context.Background(), middleware.AdminConfig{
			LegacyAPIKey: "test-key", AllowLegacyKey: true,
		}, &audit)
		if err != nil {
			t.Fatal(err)
		}
		h := auth.Audit("tenant.export", "/api/admin/tenant-export",
			auth.Authorize(middleware.RoleAdmin, TenantExport(testTenantExport{fail: fail})))
		req := httptest.NewRequest(http.MethodGet, "/api/admin/tenant-export?tenant_id=acme", nil)
		req.Header.Set("X-API-Key", "test-key")
		rec := httptest.NewRecorder()
		h(rec, req)
		lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
		if fail {
			if len(lines) != 2 || !strings.Contains(lines[1], `"type":"error"`) ||
				!strings.Contains(audit.String(), `"result":"failure"`) {
				t.Fatalf("failed export: body=%s audit=%s", rec.Body, audit.String())
			}
			continue
		}
		if len(lines) != 3 || rec.Code != http.StatusOK || !strings.Contains(audit.String(), `"resource":"tenant/acme/events"`) {
			t.Fatalf("export: body=%s audit=%s", rec.Body, audit.String())
		}
		var manifest struct {
			Type    string `json:"type"`
			Records int    `json:"records"`
			SHA256  string `json:"sha256"`
		}
		if err := json.Unmarshal([]byte(lines[2]), &manifest); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256([]byte(lines[0] + "\n" + lines[1] + "\n"))
		if manifest.Type != "complete" || manifest.Records != 2 || manifest.SHA256 != hex.EncodeToString(sum[:]) {
			t.Fatalf("invalid manifest: %+v", manifest)
		}
	}
}
