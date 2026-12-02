package domain

import (
	"encoding/json"
	"fmt"
)

const SchemaV1 = "v1"

// SchemaError es un payload que no cumple el contrato (type, schema_version).
type SchemaError struct {
	EventType string
	Version   string
	Reason    string
	Detail    string
}

func (e *SchemaError) Error() string {
	if e.Detail != "" {
		return e.Detail
	}
	return "schema de evento inválido"
}

type schemaFunc func(json.RawMessage) error

var schemas = map[string]schemaFunc{}

func init() {
	RegisterSchema("click", SchemaV1, func(payload json.RawMessage) error {
		return objectField(payload, "page", isJSONString)
	})
	RegisterSchema("page_view", SchemaV1, func(payload json.RawMessage) error {
		return objectField(payload, "path", isJSONString)
	})
	RegisterSchema("purchase", SchemaV1, func(payload json.RawMessage) error {
		return objectField(payload, "amount", isJSONNumber)
	})
}

// RegisterSchema añade o sustituye el validador de un par (type, schema_version).
func RegisterSchema(eventType, version string, fn schemaFunc) {
	schemas[eventType+"\x00"+version] = fn
}

// Prepare fija schema_version a v1 cuando falta y valida el payload.
func (e *Event) Prepare() error {
	if e.SchemaVersion == "" {
		e.SchemaVersion = SchemaV1
	}
	return ValidateSchema(e.EventType, e.SchemaVersion, e.Payload)
}

// ValidateSchema rechaza versiones desconocidas y payloads que rompen el registro.
// Un tipo sin registro acepta cualquier JSON en v1.
func ValidateSchema(eventType, version string, payload json.RawMessage) error {
	if version == "" {
		version = SchemaV1
	}
	if fn, ok := schemas[eventType+"\x00"+version]; ok {
		if err := fn(payload); err != nil {
			return &SchemaError{EventType: eventType, Version: version, Reason: "invalid_payload", Detail: err.Error()}
		}
		return nil
	}
	if version != SchemaV1 {
		return &SchemaError{
			EventType: eventType, Version: version, Reason: "unknown_version",
			Detail: fmt.Sprintf("schema_version %q no está registrada para %q", version, eventType),
		}
	}
	return nil
}

func objectField(payload json.RawMessage, field string, okValue func(any) bool) error {
	if len(payload) == 0 || string(payload) == "null" {
		return nil
	}
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return fmt.Errorf("payload no es JSON")
	}
	obj, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	raw, exists := obj[field]
	if !exists || raw == nil {
		return nil
	}
	if !okValue(raw) {
		return fmt.Errorf("%s no cumple el esquema v1", field)
	}
	return nil
}

func isJSONString(v any) bool { _, ok := v.(string); return ok }
func isJSONNumber(v any) bool { _, ok := v.(float64); return ok }
