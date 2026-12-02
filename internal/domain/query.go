package domain

import (
	"context"
	"fmt"
	"time"
)

// QueryInterval es la unidad de agregación de GET /api/analytics/query.
type QueryInterval string

const (
	IntervalMinute QueryInterval = "minute"
	IntervalHour   QueryInterval = "hour"
	IntervalDay    QueryInterval = "day"
)

const (
	DefaultQueryLimit = 100
	MaxQueryLimit     = 1000
	MaxQueryWindow    = 366 * 24 * time.Hour
)

// AnalyticsQuery es una consulta agregada, siempre acotada a un tenant.
// El rango es semiabierto: [From, To).
type AnalyticsQuery struct {
	TenantID  string
	From      time.Time
	To        time.Time
	EventType string
	Interval  QueryInterval
	Limit     int
}

// AnalyticsBucket es el conteo de un tipo de evento dentro de un intervalo.
type AnalyticsBucket struct {
	Bucket    time.Time `json:"bucket"`
	EventType string    `json:"event_type"`
	Count     int64     `json:"count"`
}

// AnalyticsQuerier ejecuta la consulta analítica sobre el almacén caliente.
type AnalyticsQuerier interface {
	QueryAnalytics(ctx context.Context, q AnalyticsQuery) ([]AnalyticsBucket, error)
}

// LakeFilter selecciona filas ya exportadas a Parquet. El rango es [From, To).
type LakeFilter struct {
	TenantID  string
	From      time.Time
	To        time.Time
	EventType string
	Limit     int
}

// LakeEvent es una fila del data lake lista para la API.
type LakeEvent struct {
	EventID   string    `json:"event_id"`
	TenantID  string    `json:"tenant_id"`
	EventType string    `json:"event_type"`
	UserID    string    `json:"user_id"`
	Payload   string    `json:"payload,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

// NormalizeQuery fija el tenant, el intervalo y el límite, y rechaza rangos inválidos.
func NormalizeQuery(q AnalyticsQuery) (AnalyticsQuery, error) {
	if q.TenantID == "" {
		q.TenantID = DefaultTenant
	}
	if q.Interval == "" {
		q.Interval = IntervalHour
	}
	switch q.Interval {
	case IntervalMinute, IntervalHour, IntervalDay:
	default:
		return AnalyticsQuery{}, fmt.Errorf("interval debe ser minute, hour o day")
	}
	if q.From.IsZero() || q.To.IsZero() {
		return AnalyticsQuery{}, fmt.Errorf("from y to son obligatorios")
	}
	q.From, q.To = q.From.UTC(), q.To.UTC()
	if !q.From.Before(q.To) {
		return AnalyticsQuery{}, fmt.Errorf("from debe ser anterior a to")
	}
	if q.To.Sub(q.From) > MaxQueryWindow {
		return AnalyticsQuery{}, fmt.Errorf("el rango supera %s", MaxQueryWindow)
	}
	if q.Limit <= 0 {
		q.Limit = DefaultQueryLimit
	}
	if q.Limit > MaxQueryLimit {
		q.Limit = MaxQueryLimit
	}
	return q, nil
}

// NormalizeLake aplica las mismas reglas de tenant, rango y límite al data lake.
func NormalizeLake(f LakeFilter) (LakeFilter, error) {
	q, err := NormalizeQuery(AnalyticsQuery{
		TenantID: f.TenantID, From: f.From, To: f.To, EventType: f.EventType, Interval: IntervalHour, Limit: f.Limit,
	})
	if err != nil {
		return LakeFilter{}, err
	}
	return LakeFilter{TenantID: q.TenantID, From: q.From, To: q.To, EventType: q.EventType, Limit: q.Limit}, nil
}
