package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/middleware"
)

// HandleQuery agrega eventos del tenant autenticado (GET /api/analytics/query).
func (h *AnalyticsHandler) HandleQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Método no permitido", http.StatusMethodNotAllowed)
		return
	}
	q, err := parseAnalyticsQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	q.TenantID = middleware.TenantFromContext(r.Context())

	ctx, cancel := context.WithTimeout(r.Context(), historyTimeout)
	defer cancel()
	buckets, err := h.service.QueryAnalytics(ctx, q)
	if err != nil {
		slog.Error("consulta analítica", "error", err)
		http.Error(w, "No se pudo consultar la analítica", http.StatusInternalServerError)
		return
	}
	if buckets == nil {
		buckets = []domain.AnalyticsBucket{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tenant_id": q.TenantID,
		"from":      q.From,
		"to":        q.To,
		"interval":  q.Interval,
		"type":      q.EventType,
		"buckets":   buckets,
	})
}

func parseAnalyticsQuery(r *http.Request) (domain.AnalyticsQuery, error) {
	values := r.URL.Query()
	from, err := parseTimeParam(values.Get("from"))
	if err != nil {
		return domain.AnalyticsQuery{}, err
	}
	to, err := parseTimeParam(values.Get("to"))
	if err != nil {
		return domain.AnalyticsQuery{}, err
	}
	limit, err := parseLimit(values.Get("limit"))
	if err != nil {
		return domain.AnalyticsQuery{}, err
	}
	return domain.NormalizeQuery(domain.AnalyticsQuery{
		From: from, To: to, EventType: values.Get("type"), Interval: domain.QueryInterval(values.Get("interval")), Limit: limit,
	})
}

func parseTimeParam(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, errors.New("from y to son obligatorios (RFC3339)")
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, errors.New("from y to deben ser RFC3339")
	}
	return t, nil
}

func parseLimit(raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, errors.New("limit inválido")
	}
	return n, nil
}
