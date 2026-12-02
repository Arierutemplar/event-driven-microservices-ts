package export

import "testing"

func TestParquetLifecycleRule(t *testing.T) {
	if parquetLifecycle(0, "events") != nil {
		t.Fatal("days=0 no debe crear una política")
	}
	cfg := parquetLifecycle(90, "events")
	if cfg == nil || len(cfg.Rules) != 1 {
		t.Fatalf("regla = %+v", cfg)
	}
	rule := cfg.Rules[0]
	if rule.ID != "expire-exported-parquet" || rule.Status != "Enabled" || rule.Expiration.Days != 90 {
		t.Fatalf("regla = %+v", rule)
	}
	if rule.RuleFilter.Prefix != "events/" {
		t.Fatalf("prefijo = %q", rule.RuleFilter.Prefix)
	}
}
