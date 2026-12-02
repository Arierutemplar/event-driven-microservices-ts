package repository

import (
	"strings"
	"testing"
)

func TestEventsPartitionMigrationKeepsIdentity(t *testing.T) {
	body, err := migrationsFS.ReadFile("migrations/009_events_time_partitions.sql")
	if err != nil {
		t.Fatal(err)
	}
	sql := string(body)
	for _, want := range []string{
		"PARTITION BY RANGE (created_at)",
		"event_identity",
		"event_msg_id",
		"ensure_events_month",
		"schema_version",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("la migración no contiene %s", want)
		}
	}
}
