package schema

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

type Registry struct {
	mu    sync.RWMutex
	items map[string]RegisteredSchema
}

type RegisteredSchema struct {
	Topic        string
	Raw          []byte
	Root         map[string]any
	RegisteredAt time.Time
}

func NewRegistry() *Registry {
	return &Registry{items: make(map[string]RegisteredSchema)}
}

func (r *Registry) Register(topic string, raw []byte) error {
	if topic == "" {
		return errors.New("topic is required")
	}
	root, normalized, err := Parse(raw)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items[topic] = RegisteredSchema{
		Topic:        topic,
		Raw:          normalized,
		Root:         root,
		RegisteredAt: time.Now().UTC(),
	}
	return nil
}

func (r *Registry) Get(topic string) (RegisteredSchema, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	item, ok := r.items[topic]
	return item, ok
}

func (r *Registry) List() []RegisteredSchema {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]RegisteredSchema, 0, len(r.items))
	for _, item := range r.items {
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}

func (r *Registry) Validate(topic string, payload []byte) error {
	item, ok := r.Get(topic)
	if !ok {
		return nil
	}
	var value any
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil {
		return fmt.Errorf("payload is not valid JSON: %w", err)
	}
	if dec.More() {
		return errors.New("payload contains extra JSON values")
	}
	return validateValue("$", value, item.Root)
}

func Parse(raw []byte) (map[string]any, []byte, error) {
	var root map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, nil, fmt.Errorf("schema is not valid JSON: %w", err)
	}
	if len(root) == 0 {
		return nil, nil, errors.New("schema must be a JSON object")
	}
	if _, ok := root["type"]; !ok {
		return nil, nil, errors.New("schema must declare a type")
	}
	if err := validateSchemaShape("$", root); err != nil {
		return nil, nil, err
	}
	normalized, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, nil, err
	}
	return root, normalized, nil
}

func validateSchemaShape(path string, schema map[string]any) error {
	if typ, ok := schema["type"]; ok {
		if _, err := schemaTypes(typ); err != nil {
			return fmt.Errorf("%s.type: %w", path, err)
		}
	}
	if required, ok := schema["required"]; ok {
		items, ok := required.([]any)
		if !ok {
			return fmt.Errorf("%s.required: expected array", path)
		}
		for i, item := range items {
			if _, ok := item.(string); !ok {
				return fmt.Errorf("%s.required[%d]: expected string", path, i)
			}
		}
	}
	if properties, ok := schema["properties"]; ok {
		props, ok := properties.(map[string]any)
		if !ok {
			return fmt.Errorf("%s.properties: expected object", path)
		}
		for name, prop := range props {
			child, ok := prop.(map[string]any)
			if !ok {
				return fmt.Errorf("%s.properties.%s: expected object", path, name)
			}
			if err := validateSchemaShape(path+".properties."+name, child); err != nil {
				return err
			}
		}
	}
	if items, ok := schema["items"]; ok {
		child, ok := items.(map[string]any)
		if !ok {
			return fmt.Errorf("%s.items: expected object", path)
		}
		if err := validateSchemaShape(path+".items", child); err != nil {
			return err
		}
	}
	return nil
}

func validateValue(path string, value any, schema map[string]any) error {
	if typ, ok := schema["type"]; ok {
		types, err := schemaTypes(typ)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if !matchesAnyType(value, types) {
			return fmt.Errorf("%s: expected %s, got %s", path, strings.Join(types, "|"), jsonType(value))
		}
	}
	if enum, ok := schema["enum"]; ok {
		values, ok := enum.([]any)
		if !ok {
			return fmt.Errorf("%s.enum: expected array", path)
		}
		if !containsJSONValue(values, value) {
			return fmt.Errorf("%s: value is not in enum", path)
		}
	}
	if object, ok := value.(map[string]any); ok {
		if err := validateObject(path, object, schema); err != nil {
			return err
		}
	}
	if array, ok := value.([]any); ok {
		if err := validateArray(path, array, schema); err != nil {
			return err
		}
	}
	if err := validateStringBounds(path, value, schema); err != nil {
		return err
	}
	if err := validateNumericBounds(path, value, schema); err != nil {
		return err
	}
	return nil
}

func validateObject(path string, value map[string]any, schema map[string]any) error {
	if required, ok := schema["required"].([]any); ok {
		for _, item := range required {
			name := item.(string)
			if _, ok := value[name]; !ok {
				return fmt.Errorf("%s.%s: required field missing", path, name)
			}
		}
	}
	props, _ := schema["properties"].(map[string]any)
	for name, prop := range props {
		childValue, ok := value[name]
		if !ok {
			continue
		}
		childSchema := prop.(map[string]any)
		if err := validateValue(path+"."+name, childValue, childSchema); err != nil {
			return err
		}
	}
	if additional, ok := schema["additionalProperties"].(bool); ok && !additional {
		for name := range value {
			if _, ok := props[name]; !ok {
				return fmt.Errorf("%s.%s: additional property not allowed", path, name)
			}
		}
	}
	return nil
}

func validateArray(path string, value []any, schema map[string]any) error {
	if min, ok, err := numberKeyword(schema, "minItems"); err != nil {
		return fmt.Errorf("%s.minItems: %w", path, err)
	} else if ok && float64(len(value)) < min {
		return fmt.Errorf("%s: expected at least %.0f items", path, min)
	}
	if max, ok, err := numberKeyword(schema, "maxItems"); err != nil {
		return fmt.Errorf("%s.maxItems: %w", path, err)
	} else if ok && float64(len(value)) > max {
		return fmt.Errorf("%s: expected at most %.0f items", path, max)
	}
	childSchema, ok := schema["items"].(map[string]any)
	if !ok {
		return nil
	}
	for i, item := range value {
		if err := validateValue(fmt.Sprintf("%s[%d]", path, i), item, childSchema); err != nil {
			return err
		}
	}
	return nil
}

func validateStringBounds(path string, value any, schema map[string]any) error {
	text, ok := value.(string)
	if !ok {
		return nil
	}
	if min, ok, err := numberKeyword(schema, "minLength"); err != nil {
		return fmt.Errorf("%s.minLength: %w", path, err)
	} else if ok && float64(len(text)) < min {
		return fmt.Errorf("%s: expected length at least %.0f", path, min)
	}
	if max, ok, err := numberKeyword(schema, "maxLength"); err != nil {
		return fmt.Errorf("%s.maxLength: %w", path, err)
	} else if ok && float64(len(text)) > max {
		return fmt.Errorf("%s: expected length at most %.0f", path, max)
	}
	return nil
}

func validateNumericBounds(path string, value any, schema map[string]any) error {
	number, ok := numberValue(value)
	if !ok {
		return nil
	}
	if min, ok, err := numberKeyword(schema, "minimum"); err != nil {
		return fmt.Errorf("%s.minimum: %w", path, err)
	} else if ok && number < min {
		return fmt.Errorf("%s: expected >= %v", path, min)
	}
	if max, ok, err := numberKeyword(schema, "maximum"); err != nil {
		return fmt.Errorf("%s.maximum: %w", path, err)
	} else if ok && number > max {
		return fmt.Errorf("%s: expected <= %v", path, max)
	}
	return nil
}

func schemaTypes(value any) ([]string, error) {
	switch typed := value.(type) {
	case string:
		if !knownType(typed) {
			return nil, fmt.Errorf("unsupported type %q", typed)
		}
		return []string{typed}, nil
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			text, ok := item.(string)
			if !ok {
				return nil, errors.New("type array must contain strings")
			}
			if !knownType(text) {
				return nil, fmt.Errorf("unsupported type %q", text)
			}
			out = append(out, text)
		}
		return out, nil
	default:
		return nil, errors.New("type must be string or array of strings")
	}
}

func knownType(value string) bool {
	switch value {
	case "object", "array", "string", "number", "integer", "boolean", "null":
		return true
	default:
		return false
	}
}

func matchesAnyType(value any, types []string) bool {
	for _, typ := range types {
		if matchesType(value, typ) {
			return true
		}
	}
	return false
}

func matchesType(value any, typ string) bool {
	switch typ {
	case "object":
		_, ok := value.(map[string]any)
		return ok
	case "array":
		_, ok := value.([]any)
		return ok
	case "string":
		_, ok := value.(string)
		return ok
	case "number":
		_, ok := numberValue(value)
		return ok
	case "integer":
		number, ok := numberValue(value)
		return ok && math.Trunc(number) == number
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "null":
		return value == nil
	default:
		return false
	}
}

func jsonType(value any) string {
	switch value.(type) {
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case string:
		return "string"
	case json.Number, float64:
		return "number"
	case bool:
		return "boolean"
	case nil:
		return "null"
	default:
		return fmt.Sprintf("%T", value)
	}
}

func numberValue(value any) (float64, bool) {
	switch typed := value.(type) {
	case json.Number:
		number, err := typed.Float64()
		return number, err == nil
	case float64:
		return typed, true
	default:
		return 0, false
	}
}

func numberKeyword(schema map[string]any, key string) (float64, bool, error) {
	value, ok := schema[key]
	if !ok {
		return 0, false, nil
	}
	number, ok := numberValue(value)
	if !ok {
		return 0, false, errors.New("expected number")
	}
	return number, true, nil
}

func containsJSONValue(values []any, want any) bool {
	wantRaw, err := json.Marshal(want)
	if err != nil {
		return false
	}
	for _, value := range values {
		raw, err := json.Marshal(value)
		if err == nil && bytes.Equal(raw, wantRaw) {
			return true
		}
	}
	return false
}
