package middleware

import "testing"

func TestParseTenantPayloadLimits(t *testing.T) {
	limits, err := ParseTenantPayloadLimits("acme=10,other=1024")
	if err != nil || limits["acme"] != 10 || limits["other"] != 1024 {
		t.Fatalf("limits=%v err=%v", limits, err)
	}
	for _, invalid := range []string{"acme=0", "acme=1048577", "acme=1,acme=2", "bad/id=1", "acme=x", "acme=1,"} {
		if _, err := ParseTenantPayloadLimits(invalid); err == nil {
			t.Errorf("%q accepted", invalid)
		}
	}
}
