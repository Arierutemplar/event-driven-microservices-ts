package middleware

import (
	"fmt"
	"strconv"
	"strings"
)

// ParseTenantPayloadLimits parses tenant=bytes entries. Unlisted tenants use the existing global limit.
func ParseTenantPayloadLimits(value string) (map[string]int, error) {
	limits := make(map[string]int)
	if value == "" {
		return limits, nil
	}
	for _, entry := range strings.Split(value, ",") {
		parts := strings.SplitN(strings.TrimSpace(entry), "=", 2)
		if len(parts) != 2 || !ValidTenantID(parts[0]) {
			return nil, fmt.Errorf("límite de payload: tenant o formato inválido")
		}
		n, err := strconv.Atoi(parts[1])
		if err != nil || n < 1 || n > 1<<20 {
			return nil, fmt.Errorf("límite de payload para %s debe estar entre 1 y 1048576 bytes", parts[0])
		}
		if _, exists := limits[parts[0]]; exists {
			return nil, fmt.Errorf("límite de payload duplicado para %s", parts[0])
		}
		limits[parts[0]] = n
	}
	return limits, nil
}
