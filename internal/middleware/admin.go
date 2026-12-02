package middleware

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
)

type AdminRole string

const (
	RoleViewer   AdminRole = "viewer"
	RoleOperator AdminRole = "operator"
	RoleAdmin    AdminRole = "admin"
)

type AdminConfig struct {
	Issuer         string
	Audience       string
	LegacyAPIKey   string
	AllowLegacyKey bool
	RequireHTTPS   bool
}

type AdminAuth struct {
	verifier *oidc.IDTokenVerifier
	keyHash  [sha256.Size]byte
	legacy   bool
	audit    *slog.Logger
}

// NewAdminAuth performs OIDC discovery at startup and fails closed on invalid configuration.
func NewAdminAuth(ctx context.Context, cfg AdminConfig, auditOutput io.Writer) (*AdminAuth, error) {
	if auditOutput == nil {
		return nil, fmt.Errorf("auditoría administrativa requiere un destino")
	}
	a := &AdminAuth{audit: slog.New(slog.NewJSONHandler(auditOutput, nil))}
	if cfg.AllowLegacyKey {
		if cfg.LegacyAPIKey == "" {
			return nil, fmt.Errorf("ADMIN_API_KEY_ENABLED requiere API_KEY")
		}
		a.legacy = true
		a.keyHash = sha256.Sum256([]byte(cfg.LegacyAPIKey))
	}
	if cfg.Issuer == "" && cfg.Audience == "" {
		return a, nil
	}
	if cfg.Issuer == "" || strings.TrimSpace(cfg.Audience) == "" || cfg.Audience != strings.TrimSpace(cfg.Audience) {
		return nil, fmt.Errorf("OIDC_ISSUER y OIDC_AUDIENCE deben configurarse juntos")
	}
	u, err := url.Parse(cfg.Issuer)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && (cfg.RequireHTTPS || u.Scheme != "http")) {
		return nil, fmt.Errorf("OIDC_ISSUER debe ser una URL válida (HTTPS en producción)")
	}
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 || (cfg.RequireHTTPS && req.URL.Scheme != "https") {
				return fmt.Errorf("redirección OIDC no permitida")
			}
			return nil
		},
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, client), cfg.Issuer)
	if err != nil {
		return nil, fmt.Errorf("descubrimiento OIDC: %w", err)
	}
	var metadata struct {
		JWKSURL string `json:"jwks_uri"`
	}
	if err := provider.Claims(&metadata); err != nil {
		return nil, fmt.Errorf("metadatos OIDC: %w", err)
	}
	jwks, err := url.Parse(metadata.JWKSURL)
	if err != nil || jwks.Host == "" || jwks.User != nil || jwks.Fragment != "" ||
		(jwks.Scheme != "https" && (cfg.RequireHTTPS || jwks.Scheme != "http")) {
		return nil, fmt.Errorf("jwks_uri debe ser una URL válida (HTTPS en producción)")
	}
	a.verifier = provider.Verifier(&oidc.Config{
		ClientID:             cfg.Audience,
		SupportedSigningAlgs: []string{"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512"},
	})
	return a, nil
}

func (a *AdminAuth) Enabled() bool { return a.verifier != nil || a.legacy }

type adminAuditKey struct{}

type adminAuditState struct {
	actor         string
	role          AdminRole
	authenticated bool
	failedAction  bool
	resource      string
	selection     string
	selected      int
	dryRun        bool
	matched       int
	republished   int
	failed        int
}

// SetAdminAuditResource identifies a selected DLQ message without recording its payload.
func SetAdminAuditResource(ctx context.Context, resource string) {
	if state, ok := ctx.Value(adminAuditKey{}).(*adminAuditState); ok {
		state.resource = resource
	}
}

// SetAdminAuditFailure records failures after a streaming response has started.
func SetAdminAuditFailure(ctx context.Context) {
	if state, ok := ctx.Value(adminAuditKey{}).(*adminAuditState); ok {
		state.failedAction = true
	}
}

func SetAdminAuditRedrive(ctx context.Context, selection string, selected int, dryRun bool) {
	if state, ok := ctx.Value(adminAuditKey{}).(*adminAuditState); ok {
		state.selection, state.selected, state.dryRun = selection, selected, dryRun
	}
}

func SetAdminAuditRedriveResult(ctx context.Context, matched, republished, failed int) {
	if state, ok := ctx.Value(adminAuditKey{}).(*adminAuditState); ok {
		state.matched, state.republished, state.failed = matched, republished, failed
	}
}

type auditResponse struct {
	http.ResponseWriter
	status int
}

func (w *auditResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *auditResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
		w.ResponseWriter.WriteHeader(status)
	}
}

func (w *auditResponse) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

// Audit is placed outside rate limiting and authorization to record rejected attempts too.
func (a *AdminAuth) Audit(action, resource string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		state := &adminAuditState{actor: "unauthenticated", resource: resource}
		rec := &auditResponse{ResponseWriter: w}
		ctx := context.WithValue(r.Context(), adminAuditKey{}, state)
		defer func() {
			recovered := recover()
			status := rec.status
			if recovered != nil {
				status = http.StatusInternalServerError
			} else if status == 0 {
				status = http.StatusOK
			}
			result := "success"
			if status == http.StatusMultiStatus {
				result = "partial"
			} else if status >= 400 || state.failedAction {
				result = "failure"
			}
			a.audit.InfoContext(ctx, "admin_audit",
				"actor", state.actor, "authenticated", state.authenticated, "role", state.role, "tenant", "*",
				"action", action, "resource", state.resource, "request_id", RequestIDFromContext(ctx),
				"status", status, "result", result, "selection", state.selection, "selected", state.selected,
				"dry_run", state.dryRun, "matched", state.matched, "republished", state.republished, "failed", state.failed)
			if recovered != nil {
				panic(recovered)
			}
		}()
		next(rec, r.WithContext(ctx))
	}
}

func roleLevel(role AdminRole) int {
	switch role {
	case RoleViewer:
		return 1
	case RoleOperator:
		return 2
	case RoleAdmin:
		return 3
	default:
		return 0
	}
}

func (a *AdminAuth) Authorize(required AdminRole, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !a.Enabled() {
			http.Error(w, "endpoints administrativos deshabilitados", http.StatusServiceUnavailable)
			return
		}
		state, ok := r.Context().Value(adminAuditKey{}).(*adminAuditState)
		if !ok {
			slog.Error("autorización administrativa sin contexto de auditoría")
			http.Error(w, "auditoría administrativa no disponible", http.StatusInternalServerError)
			return
		}
		authHeaders, keyHeaders := r.Header.Values("Authorization"), r.Header.Values(HeaderAPIKey)
		if len(authHeaders) > 1 || len(keyHeaders) > 1 || (len(authHeaders) != 0 && len(keyHeaders) != 0) {
			http.Error(w, "credenciales administrativas ambiguas", http.StatusUnauthorized)
			return
		}
		if len(keyHeaders) == 1 && a.legacy {
			got := sha256.Sum256([]byte(keyHeaders[0]))
			if subtle.ConstantTimeCompare(got[:], a.keyHash[:]) == 1 {
				state.actor, state.role, state.authenticated = "legacy_api_key", RoleAdmin, true
			}
		} else if len(authHeaders) == 1 && a.verifier != nil {
			fields := strings.Fields(authHeaders[0])
			if len(fields) == 2 && strings.EqualFold(fields[0], "Bearer") {
				token, err := a.verifier.Verify(r.Context(), fields[1])
				if err != nil {
					slog.WarnContext(r.Context(), "verificación OIDC administrativa fallida")
				} else if token.Subject != "" && len(token.Subject) <= 512 {
					var claims struct {
						Roles []string `json:"roles"`
					}
					if err := token.Claims(&claims); err != nil {
						slog.WarnContext(r.Context(), "claim de roles OIDC inválido", "error", err)
					} else {
						state.actor = token.Subject
						state.authenticated = true
						for _, value := range claims.Roles {
							role := AdminRole(value)
							if roleLevel(role) > roleLevel(state.role) {
								state.role = role
							}
						}
					}
				}
			}
		}
		if !state.authenticated {
			http.Error(w, "credenciales administrativas inválidas o ausentes", http.StatusUnauthorized)
			return
		}
		if roleLevel(required) == 0 || roleLevel(state.role) < roleLevel(required) {
			http.Error(w, "rol insuficiente", http.StatusForbidden)
			return
		}
		next(w, r)
	}
}
