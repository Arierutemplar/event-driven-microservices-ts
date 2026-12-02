package domain

import (
	"encoding/json"
	"testing"
)

func TestPrepareDefaultsSchemaAndRejectsInvalidPayload(t *testing.T) {
	event := Event{EventType: "purchase", Payload: json.RawMessage(`{"amount":"doce"}`)}
	err := event.Prepare()
	if err == nil || event.SchemaVersion != SchemaV1 {
		t.Fatalf("err=%v version=%s", err, event.SchemaVersion)
	}
	var schemaErr *SchemaError
	if !asSchema(err, &schemaErr) || schemaErr.Reason != "invalid_payload" {
		t.Fatalf("error = %#v", err)
	}

	ok := Event{EventType: "click", Payload: json.RawMessage(`"texto"`)}
	if err := ok.Prepare(); err != nil || ok.SchemaVersion != SchemaV1 {
		t.Fatalf("un payload escalar v1 debe seguir siendo válido: %v", err)
	}

	unknown := Event{EventType: "click", SchemaVersion: "v9", Payload: json.RawMessage(`{}`)}
	if err := unknown.Prepare(); err == nil {
		t.Fatal("v9 debía rechazarse")
	}
}

func asSchema(err error, target **SchemaError) bool {
	schemaErr, ok := err.(*SchemaError)
	if ok {
		*target = schemaErr
	}
	return ok
}
