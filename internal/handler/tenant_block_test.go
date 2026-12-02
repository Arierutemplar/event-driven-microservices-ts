package handler

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
)

type testBlockStore struct {
	tenant  string
	blocked bool
}

func (s *testBlockStore) SetTenantBlocked(_ context.Context, tenant string, blocked bool) error {
	s.tenant, s.blocked = tenant, blocked
	return nil
}

func TestTenantBlockAuditsAdministrativeAction(t *testing.T) {
	var audit bytes.Buffer
	admin, err := middleware.NewAdminAuth(context.Background(), middleware.AdminConfig{
		LegacyAPIKey: "test-key", AllowLegacyKey: true,
	}, &audit)
	if err != nil {
		t.Fatal(err)
	}
	store := &testBlockStore{}
	h := admin.Audit("tenant.block", "/api/admin/tenant-block",
		admin.Authorize(middleware.RoleAdmin, TenantBlock(store, true)))
	req := httptest.NewRequest(http.MethodPost, "/api/admin/tenant-block?tenant_id=acme", nil)
	req.Header.Set("X-API-Key", "test-key")
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != http.StatusOK || store.tenant != "acme" || !store.blocked ||
		!strings.Contains(audit.String(), `"action":"tenant.block"`) ||
		!strings.Contains(audit.String(), `"resource":"tenant/acme"`) {
		t.Fatalf("status=%d store=%+v audit=%s", rec.Code, store, audit.String())
	}
}
