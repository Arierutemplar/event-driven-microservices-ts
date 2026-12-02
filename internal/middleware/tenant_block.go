package middleware

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

type TenantIngestGuard interface {
	AcquireTenantIngest(context.Context, string) (func(), bool, error)
}

// TenantBlockIngest must run after tenant authentication.
func TenantBlockIngest(guard TenantIngestGuard, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			next(w, r)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		release, allowed, err := guard.AcquireTenantIngest(ctx, TenantFromContext(r.Context()))
		cancel()
		if err != nil {
			slog.ErrorContext(r.Context(), "comprobar bloqueo de tenant", "error", err)
			http.Error(w, "bloqueo de tenant no disponible", http.StatusServiceUnavailable)
			return
		}
		if !allowed {
			http.Error(w, "ingesta del tenant bloqueada", http.StatusForbidden)
			return
		}
		defer release()
		next(w, r)
	}
}
