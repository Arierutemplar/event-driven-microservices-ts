package handler

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
)

type TenantBlockStore interface {
	SetTenantBlocked(context.Context, string, bool) error
}

func TenantBlock(store TenantBlockStore, blocked bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "método no permitido", http.StatusMethodNotAllowed)
			return
		}
		tenant := r.URL.Query().Get("tenant_id")
		if !middleware.ValidTenantID(tenant) {
			http.Error(w, "tenant_id inválido", http.StatusBadRequest)
			return
		}
		middleware.SetAdminAuditResource(r.Context(), "tenant/"+tenant)
		if store == nil {
			http.Error(w, "bloqueo de tenant requiere PostgreSQL y TENANT_GOVERNANCE_ENABLED=true", http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if err := store.SetTenantBlocked(ctx, tenant, blocked); err != nil {
			slog.ErrorContext(ctx, "actualizar bloqueo de tenant", "tenant", tenant, "error", err)
			http.Error(w, "no se pudo actualizar el bloqueo", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"tenant_id": tenant, "blocked": blocked}); err != nil {
			middleware.SetAdminAuditFailure(r.Context())
			slog.ErrorContext(ctx, "escribir resultado del bloqueo", "error", err)
		}
	}
}
