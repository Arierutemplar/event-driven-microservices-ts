package repository

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestTenantIngestBlockWaitsAndSurvivesRestart(t *testing.T) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN no definido")
	}
	ctx := context.Background()
	r, err := NewPostgresRepository(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	tenant := fmt.Sprintf("block-%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = r.SetTenantBlocked(ctx, tenant, false) })

	release, allowed, err := r.AcquireTenantIngest(ctx, tenant)
	if err != nil || !allowed {
		t.Fatalf("acquire: allowed=%v err=%v", allowed, err)
	}
	result := make(chan error, 1)
	go func() { result <- r.SetTenantBlocked(ctx, tenant, true) }()
	select {
	case err := <-result:
		release()
		t.Fatalf("block completed before request finished: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	release()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	r2, err := NewPostgresRepository(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	if _, allowed, err = r2.AcquireTenantIngest(ctx, tenant); err != nil || allowed {
		t.Fatalf("blocked after reconnect: allowed=%v err=%v", allowed, err)
	}
	otherRelease, allowed, err := r2.AcquireTenantIngest(ctx, tenant+"-other")
	if err != nil || !allowed {
		t.Fatalf("other tenant: allowed=%v err=%v", allowed, err)
	}
	otherRelease()
	if err := r2.SetTenantBlocked(ctx, tenant, false); err != nil {
		t.Fatal(err)
	}
	release, allowed, err = r.AcquireTenantIngest(ctx, tenant)
	if err != nil || !allowed {
		t.Fatalf("reactivated: allowed=%v err=%v", allowed, err)
	}
	release()
}
