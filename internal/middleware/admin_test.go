package middleware

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
)

type testOIDC struct {
	server *httptest.Server
	mu     sync.RWMutex
	key    *rsa.PrivateKey
	kid    string
	jwks   string
}

func newTestOIDC(t *testing.T) *testOIDC {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	p := &testOIDC{key: key, kid: "first"}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			p.mu.RLock()
			jwks := p.jwks
			p.mu.RUnlock()
			if jwks == "" {
				jwks = p.server.URL + "/keys"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer": p.server.URL, "jwks_uri": jwks,
				"id_token_signing_alg_values_supported": []string{"RS256"},
			})
		case "/keys":
			p.mu.RLock()
			defer p.mu.RUnlock()
			_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
				{Key: &p.key.PublicKey, KeyID: p.kid, Algorithm: "RS256", Use: "sig"},
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(p.server.Close)
	return p
}

func (p *testOIDC) sign(t *testing.T, claims map[string]any) string {
	t.Helper()
	p.mu.RLock()
	defer p.mu.RUnlock()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: p.key},
		(&jose.SignerOptions{}).WithHeader("kid", p.kid))
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(body)
	if err != nil {
		t.Fatal(err)
	}
	token, err := signed.CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func claimsFor(issuer string, roles any) map[string]any {
	return map[string]any{"iss": issuer, "aud": "analytics-admin", "sub": "user-42",
		"exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "roles": roles}
}

func TestAdminOIDCRBACAndAudit(t *testing.T) {
	provider := newTestOIDC(t)
	var audit bytes.Buffer
	admin, err := NewAdminAuth(context.Background(), AdminConfig{Issuer: provider.server.URL, Audience: "analytics-admin"}, &audit)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := func(role AdminRole, status int) http.Handler {
		h := admin.Audit("dlq.test", "/api/dlq", admin.Authorize(role, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		return RequestContext(h)
	}
	for _, tc := range []struct {
		name     string
		role     AdminRole
		claims   map[string]any
		want     int
		wantRole string
	}{
		{"viewer reads", RoleViewer, claimsFor(provider.server.URL, []string{"viewer"}), 200, "viewer"},
		{"viewer cannot redrive", RoleOperator, claimsFor(provider.server.URL, []string{"viewer"}), 403, "viewer"},
		{"operator redrives", RoleOperator, claimsFor(provider.server.URL, []string{"operator"}), 200, "operator"},
		{"admin redrives", RoleOperator, claimsFor(provider.server.URL, []string{"viewer", "admin"}), 200, "admin"},
		{"operator cannot perform admin operation", RoleAdmin, claimsFor(provider.server.URL, []string{"operator"}), 403, "operator"},
		{"admin can perform admin operation", RoleAdmin, claimsFor(provider.server.URL, []string{"admin"}), 200, "admin"},
		{"subject matches anonymous label", RoleViewer, func() map[string]any {
			c := claimsFor(provider.server.URL, []string{"viewer"})
			c["sub"] = "unauthenticated"
			return c
		}(), 200, "viewer"},
		{"unknown role", RoleViewer, claimsFor(provider.server.URL, []string{"other"}), 403, ""},
		{"invalid roles type", RoleViewer, claimsFor(provider.server.URL, "admin"), 401, ""},
		{"wrong issuer", RoleViewer, claimsFor("https://wrong.example", []string{"admin"}), 401, ""},
		{"wrong audience", RoleViewer, func() map[string]any {
			c := claimsFor(provider.server.URL, []string{"admin"})
			c["aud"] = "other"
			return c
		}(), 401, ""},
		{"expired", RoleViewer, func() map[string]any {
			c := claimsFor(provider.server.URL, []string{"admin"})
			c["exp"] = time.Now().Add(-time.Hour).Unix()
			return c
		}(), 401, ""},
		{"missing expiry", RoleViewer, func() map[string]any {
			c := claimsFor(provider.server.URL, []string{"admin"})
			delete(c, "exp")
			return c
		}(), 401, ""},
		{"not before future", RoleViewer, func() map[string]any {
			c := claimsFor(provider.server.URL, []string{"admin"})
			c["nbf"] = time.Now().Add(time.Hour).Unix()
			return c
		}(), 401, ""},
		{"missing subject", RoleViewer, func() map[string]any {
			c := claimsFor(provider.server.URL, []string{"admin"})
			delete(c, "sub")
			return c
		}(), 401, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			audit.Reset()
			token := provider.sign(t, tc.claims)
			req := httptest.NewRequest(http.MethodGet, "/api/dlq", nil)
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("X-Request-ID", "request-123")
			rec := httptest.NewRecorder()
			endpoint(tc.role, 200).ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}

			var event map[string]any
			if err := json.Unmarshal(audit.Bytes(), &event); err != nil {
				t.Fatalf("audit JSON: %v: %s", err, audit.String())
			}
			if event["request_id"] != "request-123" || event["role"] != tc.wantRole ||
				event["tenant"] != "*" || event["action"] != "dlq.test" || event["status"] != float64(tc.want) {
				t.Fatalf("audit event = %v", event)
			}
			if strings.Contains(audit.String(), token) {
				t.Fatal("audit must not contain bearer token")
			}
		})
	}
}

func TestAdminRejectsAmbiguousCredentialsAndAuditsRateLimit(t *testing.T) {
	var audit bytes.Buffer
	a, err := NewAdminAuth(context.Background(), AdminConfig{LegacyAPIKey: "secret", AllowLegacyKey: true}, &audit)
	if err != nil {
		t.Fatal(err)
	}
	handler := a.Audit("dlq.list", "/api/dlq", a.Authorize(RoleViewer, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/dlq", nil)
	req.Header.Set(HeaderAPIKey, "secret")
	req.Header.Set("Authorization", "Bearer other")
	rec := httptest.NewRecorder()
	handler(rec, req)
	if rec.Code != http.StatusUnauthorized || strings.Contains(audit.String(), "secret") {
		t.Fatalf("status=%d audit=%s", rec.Code, audit.String())
	}
	audit.Reset()
	stop := make(chan struct{})
	defer close(stop)
	limiter := NewRateLimiter(0.001, 1, stop)
	limited := a.Audit("dlq.list", "/api/dlq", limiter.Limit(a.Authorize(RoleViewer, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))
	req.Header.Del("Authorization")
	limited(httptest.NewRecorder(), req)
	audit.Reset()
	rec = httptest.NewRecorder()
	limited(rec, req)
	if rec.Code != http.StatusTooManyRequests || !strings.Contains(audit.String(), `"status":429`) {
		t.Fatalf("rate-limited request not audited: status=%d audit=%s", rec.Code, audit.String())
	}
}

func TestAdminAuditsPanicAndPropagates(t *testing.T) {
	var audit bytes.Buffer
	a, err := NewAdminAuth(context.Background(), AdminConfig{}, &audit)
	if err != nil {
		t.Fatal(err)
	}
	h := a.Audit("dlq.test", "/api/dlq", func(http.ResponseWriter, *http.Request) {
		panic("test panic")
	})
	func() {
		defer func() {
			if recover() == nil {
				t.Error("panic was not propagated")
			}
		}()
		h(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/dlq", nil))
	}()
	if !strings.Contains(audit.String(), `"status":500`) || !strings.Contains(audit.String(), `"result":"failure"`) {
		t.Fatalf("panic was not audited: %s", audit.String())
	}
}

func TestAdminLegacyOptInAndFailClosed(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "disabled", true: "enabled"}[enabled], func(t *testing.T) {
			var audit bytes.Buffer
			a, err := NewAdminAuth(context.Background(), AdminConfig{LegacyAPIKey: "admin-secret", AllowLegacyKey: enabled}, &audit)
			if err != nil {
				t.Fatal(err)
			}
			h := a.Audit("dlq.list", "/api/dlq", a.Authorize(RoleViewer, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}))
			req := httptest.NewRequest(http.MethodGet, "/api/dlq", nil)
			req.Header.Set(HeaderAPIKey, "admin-secret")
			rec := httptest.NewRecorder()
			h(rec, req)
			want := http.StatusServiceUnavailable
			if enabled {
				want = http.StatusNoContent
			}
			if rec.Code != want || strings.Contains(audit.String(), "admin-secret") {
				t.Fatalf("status=%d, audit=%s", rec.Code, audit.String())
			}
		})
	}
	if _, err := NewAdminAuth(context.Background(), AdminConfig{AllowLegacyKey: true}, &bytes.Buffer{}); err == nil {
		t.Fatal("legacy mode without key must fail")
	}
	if _, err := NewAdminAuth(context.Background(), AdminConfig{Issuer: "https://issuer.example"}, &bytes.Buffer{}); err == nil {
		t.Fatal("issuer without audience must fail")
	}
	if _, err := NewAdminAuth(context.Background(), AdminConfig{Issuer: "http://issuer.example", Audience: "api", RequireHTTPS: true}, &bytes.Buffer{}); err == nil {
		t.Fatal("production must reject insecure issuer")
	}
}

func TestAdminRejectsTamperedTokenAndDisabledLegacyKey(t *testing.T) {
	provider := newTestOIDC(t)
	var audit bytes.Buffer
	admin, err := NewAdminAuth(context.Background(), AdminConfig{
		Issuer: provider.server.URL, Audience: "analytics-admin", LegacyAPIKey: "legacy-secret",
	}, &audit)
	if err != nil {
		t.Fatal(err)
	}
	h := admin.Audit("dlq.list", "/api/dlq", admin.Authorize(RoleViewer, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	token := provider.sign(t, claimsFor(provider.server.URL, []string{"admin"}))
	parts := strings.Split(token, ".")
	if parts[2][0] == 'A' {
		parts[2] = "B" + parts[2][1:]
	} else {
		parts[2] = "A" + parts[2][1:]
	}
	for _, tc := range []struct{ header, value string }{
		{"Authorization", "Bearer " + strings.Join(parts, ".")},
		{HeaderAPIKey, "legacy-secret"},
		{"Authorization", ""},
	} {
		req := httptest.NewRequest(http.MethodGet, "/api/dlq", nil)
		req.Header.Set(tc.header, tc.value)
		rec := httptest.NewRecorder()
		h(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s: status=%d", tc.header, rec.Code)
		}
	}
	if strings.Contains(audit.String(), "legacy-secret") || strings.Contains(audit.String(), token) {
		t.Fatal("credentials leaked in audit")
	}
}

func TestAdminRejectsInvalidDiscoveredJWKS(t *testing.T) {
	provider := newTestOIDC(t)
	provider.mu.Lock()
	provider.jwks = "file:///local/keys"
	provider.mu.Unlock()
	_, err := NewAdminAuth(context.Background(), AdminConfig{
		Issuer: provider.server.URL, Audience: "analytics-admin",
	}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "jwks_uri") {
		t.Fatalf("invalid JWKS must fail closed: %v", err)
	}
}

func TestAdminOIDCKeyRotation(t *testing.T) {
	p := newTestOIDC(t)
	a, err := NewAdminAuth(context.Background(), AdminConfig{Issuer: p.server.URL, Audience: "analytics-admin"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	h := a.Audit("dlq.list", "/api/dlq", a.Authorize(RoleViewer, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	call := func(token string) int {
		req := httptest.NewRequest(http.MethodGet, "/api/dlq", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		h(rec, req)
		return rec.Code
	}
	old := p.sign(t, claimsFor(p.server.URL, []string{"viewer"}))
	if got := call(old); got != 204 {
		t.Fatalf("old key: %d", got)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.key, p.kid = key, "second"
	p.mu.Unlock()
	updated := p.sign(t, claimsFor(p.server.URL, []string{"viewer"}))
	if got := call(updated); got != 204 {
		t.Fatalf("rotated key: %d", got)
	}
	if got := call(old); got != 401 {
		t.Fatalf("removed key: %d", got)
	}
}
