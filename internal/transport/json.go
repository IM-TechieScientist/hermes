package transport

import (
	"encoding/json"

	"hermes/internal/protocol"
)

func EncodeFrame(frame protocol.Frame) ([]byte, error) {
	return json.Marshal(frame)
}

func DecodeFrame(raw []byte) (protocol.Frame, error) {
	var frame protocol.Frame
	err := json.Unmarshal(raw, &frame)
	return frame, err
}
