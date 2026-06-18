package schema

import "testing"

func TestRegistryValidateObjectSchema(t *testing.T) {
	registry := NewRegistry()
	err := registry.Register("sensor.temp", []byte(`{
		"type": "object",
		"required": ["c", "unit"],
		"additionalProperties": false,
		"properties": {
			"c": {"type": "number", "minimum": -100, "maximum": 200},
			"unit": {"type": "string", "enum": ["celsius"]}
		}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Validate("sensor.temp", []byte(`{"c":24,"unit":"celsius"}`)); err != nil {
		t.Fatal(err)
	}
	if err := registry.Validate("sensor.temp", []byte(`{"c":"hot","unit":"celsius"}`)); err == nil {
		t.Fatal("expected type validation failure")
	}
	if err := registry.Validate("sensor.temp", []byte(`{"c":24,"unit":"fahrenheit"}`)); err == nil {
		t.Fatal("expected enum validation failure")
	}
}

func TestRegistryValidateArrayItems(t *testing.T) {
	registry := NewRegistry()
	if err := registry.Register("samples", []byte(`{"type":"array","items":{"type":"integer"},"minItems":2}`)); err != nil {
		t.Fatal(err)
	}
	if err := registry.Validate("samples", []byte(`[1,2,3]`)); err != nil {
		t.Fatal(err)
	}
	if err := registry.Validate("samples", []byte(`[1.5,2]`)); err == nil {
		t.Fatal("expected integer validation failure")
	}
}
