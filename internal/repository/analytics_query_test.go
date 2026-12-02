package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
)

func TestMemoryQueryIsolatesTenantAndBuckets(t *testing.T) {
	r, err := NewMemoryRepository(20, "")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 2, 15, 4, 0, 0, time.UTC)
	events := []*domain.Event{
		{ID: "a1", TenantID: "acme", EventType: "click", Timestamp: base},
		{ID: "a2", TenantID: "acme", EventType: "click", Timestamp: base.Add(20 * time.Minute)},
		{ID: "a3", TenantID: "acme", EventType: "purchase", Timestamp: base.Add(20 * time.Minute)},
		{ID: "g1", TenantID: "globex", EventType: "click", Timestamp: base},
		{ID: "old", TenantID: "acme", EventType: "click", Timestamp: base.Add(-2 * time.Hour)},
	}
	for _, e := range events {
		if err := r.Save(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}

	got, err := r.QueryAnalytics(context.Background(), domain.AnalyticsQuery{
		TenantID: "acme", From: base.Add(-time.Minute), To: base.Add(time.Hour),
		Interval: domain.IntervalHour, EventType: "click",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Count != 2 || got[0].EventType != "click" {
		t.Fatalf("buckets = %+v, quería un bucket click con 2", got)
	}
	if !got[0].Bucket.Equal(time.Date(2026, 12, 2, 15, 0, 0, 0, time.UTC)) {
		t.Fatalf("bucket = %s", got[0].Bucket)
	}
}
