package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type testIngestGuard struct {
	allowed  bool
	err      error
	tenant   string
	released bool
}

func (g *testIngestGuard) AcquireTenantIngest(_ context.Context, tenant string) (func(), bool, error) {
	g.tenant = tenant
	return func() { g.released = true }, g.allowed, g.err
}

func TestTenantIngestBlockUsesAuthenticatedTenant(t *testing.T) {
	auth, err := NewTenantAuth("", map[string]string{"key": "tenant-a"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		allowed bool
		err     error
		want    int
	}{
		{true, nil, http.StatusAccepted},
		{false, nil, http.StatusForbidden},
		{false, errors.New("db down"), http.StatusServiceUnavailable},
	} {
		guard := &testIngestGuard{allowed: tc.allowed, err: tc.err}
		h := auth.Ingest(TenantBlockIngest(guard, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
		}))
		req := httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader("{}"))
		req.Header.Set(HeaderAPIKey, "key")
		rec := httptest.NewRecorder()
		h(rec, req)
		if rec.Code != tc.want || guard.tenant != "tenant-a" || guard.released != tc.allowed {
			t.Errorf("status=%d tenant=%s released=%v", rec.Code, guard.tenant, guard.released)
		}
	}
}
