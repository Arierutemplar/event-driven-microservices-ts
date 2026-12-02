package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/usecase"
)

// LakeHandler expone la lectura del data lake Parquet.
type LakeHandler struct {
	service *usecase.LakeService
}

func NewLakeHandler(service *usecase.LakeService) *LakeHandler {
	return &LakeHandler{service: service}
}

// Handle lee filas exportadas del tenant autenticado (GET /api/analytics/lake).
func (h *LakeHandler) Handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Método no permitido", http.StatusMethodNotAllowed)
		return
	}
	if h == nil || h.service == nil {
		http.Error(w, "Data lake no configurado", http.StatusServiceUnavailable)
		return
	}
	q, err := parseAnalyticsQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	filter := domain.LakeFilter{
		TenantID:  middleware.TenantFromContext(r.Context()),
		From:      q.From,
		To:        q.To,
		EventType: q.EventType,
		Limit:     q.Limit,
	}
	ctx, cancel := context.WithTimeout(r.Context(), historyTimeout)
	defer cancel()
	rows, err := h.service.Read(ctx, filter)
	if errors.Is(err, usecase.ErrLakeUnavailable) {
		http.Error(w, "Data lake no configurado", http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		slog.Error("consulta del data lake", "error", err)
		http.Error(w, "No se pudo leer el data lake", http.StatusInternalServerError)
		return
	}
	if rows == nil {
		rows = []domain.LakeEvent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tenant_id": filter.TenantID,
		"from":      q.From,
		"to":        q.To,
		"type":      q.EventType,
		"events":    rows,
	})
}
