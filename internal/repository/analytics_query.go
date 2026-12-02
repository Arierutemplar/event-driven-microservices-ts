package repository

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
)

// QueryAnalytics agrega eventos del tenant en intervalos UTC. El rango es [from, to).
func (r *PostgresRepository) QueryAnalytics(ctx context.Context, q domain.AnalyticsQuery) ([]domain.AnalyticsBucket, error) {
	q, err := domain.NormalizeQuery(q)
	if err != nil {
		return nil, fmt.Errorf("repository: %w", err)
	}

	rows, err := r.pool.Query(ctx,
		`SELECT (date_trunc($1, created_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC') AS bucket,
		        event_type,
		        COUNT(*)::bigint
		 FROM events
		 WHERE tenant_id = $2
		   AND created_at >= $3
		   AND created_at < $4
		   AND ($5::text = '' OR event_type = $5)
		 GROUP BY 1, event_type
		 ORDER BY 1 DESC, event_type
		 LIMIT $6`,
		string(q.Interval), q.TenantID, q.From, q.To, q.EventType, q.Limit)
	if err != nil {
		return nil, fmt.Errorf("repository: consulta analítica: %w", err)
	}
	defer rows.Close()

	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.AnalyticsBucket, error) {
		var b domain.AnalyticsBucket
		if err := row.Scan(&b.Bucket, &b.EventType, &b.Count); err != nil {
			return domain.AnalyticsBucket{}, err
		}
		b.Bucket = b.Bucket.UTC()
		return b, nil
	})
}

// QueryAnalytics agrega el buffer en memoria con las mismas reglas que PostgreSQL.
func (r *MemoryRepository) QueryAnalytics(ctx context.Context, q domain.AnalyticsQuery) ([]domain.AnalyticsBucket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q, err := domain.NormalizeQuery(q)
	if err != nil {
		return nil, fmt.Errorf("repository: %w", err)
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	counts := map[string]*domain.AnalyticsBucket{}
	for i := 1; i <= r.size; i++ {
		e := r.buf[(r.next-i+r.capacity)%r.capacity]
		if e == nil || e.TenantID != q.TenantID {
			continue
		}
		ts := e.Timestamp.UTC()
		if ts.Before(q.From) || !ts.Before(q.To) {
			continue
		}
		if q.EventType != "" && e.EventType != q.EventType {
			continue
		}
		bucket := truncateUTC(ts, q.Interval)
		key := bucket.Format(time.RFC3339Nano) + "\x00" + e.EventType
		if existing, ok := counts[key]; ok {
			existing.Count++
			continue
		}
		counts[key] = &domain.AnalyticsBucket{Bucket: bucket, EventType: e.EventType, Count: 1}
	}

	out := make([]domain.AnalyticsBucket, 0, len(counts))
	for _, b := range counts {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Bucket.Equal(out[j].Bucket) {
			return out[i].Bucket.After(out[j].Bucket)
		}
		return out[i].EventType < out[j].EventType
	})
	if len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

func truncateUTC(t time.Time, interval domain.QueryInterval) time.Time {
	t = t.UTC()
	switch interval {
	case domain.IntervalMinute:
		return t.Truncate(time.Minute)
	case domain.IntervalHour:
		return t.Truncate(time.Hour)
	default:
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	}
}
