package transport

import (
	"testing"

	"hermes/internal/protocol"
)

func TestEncodeDecodeFrame(t *testing.T) {
	input := protocol.Frame{Type: protocol.TypePublish, Topic: "sensor.temp", QoS: protocol.QoSReliable, Payload: []byte("hello")}
	raw, err := EncodeFrame(input)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeFrame(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != input.Type || got.Topic != input.Topic || string(got.Payload) != string(input.Payload) {
		t.Fatalf("decoded frame mismatch: %#v", got)
	}
}
