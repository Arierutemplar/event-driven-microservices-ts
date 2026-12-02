package handler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
)

type TenantExportSource interface {
	ExportTenant(context.Context, string, func(domain.ExportRecord) error) error
}

func TenantExport(source TenantExportSource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "método no permitido", http.StatusMethodNotAllowed)
			return
		}
		tenant := r.URL.Query().Get("tenant_id")
		if !middleware.ValidTenantID(tenant) {
			http.Error(w, "tenant_id inválido", http.StatusBadRequest)
			return
		}
		middleware.SetAdminAuditResource(r.Context(), "tenant/"+tenant+"/events")
		if source == nil {
			http.Error(w, "exportación requiere PostgreSQL", http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Cache-Control", "no-store")
		hash := sha256.New()
		count := 0
		started := false
		err := source.ExportTenant(ctx, tenant, func(record domain.ExportRecord) error {
			var payload json.RawMessage
			if record.Payload != "" {
				payload = json.RawMessage(record.Payload)
			}
			data, err := json.Marshal(struct {
				Type      string          `json:"type"`
				ID        int64           `json:"id"`
				EventID   string          `json:"event_id"`
				TenantID  string          `json:"tenant_id"`
				EventType string          `json:"event_type"`
				UserID    string          `json:"user_id"`
				Payload   json.RawMessage `json:"payload"`
				MsgID     string          `json:"msg_id,omitempty"`
				CreatedAt time.Time       `json:"created_at"`
			}{"event", record.ID, record.EventID, record.TenantID, record.EventType, record.UserID,
				payload, record.MsgID, record.CreatedAt})
			if err != nil {
				return err
			}
			data = append(data, '\n')
			started = true
			n, err := w.Write(data)
			if err != nil {
				return err
			}
			if n != len(data) {
				return io.ErrShortWrite
			}
			_, _ = hash.Write(data)
			count++
			return nil
		})
		if err != nil {
			middleware.SetAdminAuditFailure(r.Context())
			slog.ErrorContext(ctx, "exportación de tenant fallida", "tenant", tenant, "error", err)
			if !started {
				http.Error(w, "exportación de tenant fallida", http.StatusInternalServerError)
				return
			}
			if _, writeErr := fmt.Fprintln(w, `{"type":"error","message":"export failed"}`); writeErr != nil {
				slog.ErrorContext(ctx, "exportación de tenant: escribir error", "error", writeErr)
			}
			return
		}
		if err := json.NewEncoder(w).Encode(struct {
			Type    string `json:"type"`
			Records int    `json:"records"`
			SHA256  string `json:"sha256"`
		}{"complete", count, hex.EncodeToString(hash.Sum(nil))}); err != nil {
			middleware.SetAdminAuditFailure(r.Context())
			slog.ErrorContext(ctx, "exportación de tenant: escribir manifiesto", "error", err)
		}
	}
}
