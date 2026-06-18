package logging

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestTopicLoggerWritesPerTopicLog(t *testing.T) {
	dir := t.TempDir()
	logger := NewTopicLogger(dir)
	err := logger.Log(Entry{ID: "1", Topic: "sensor/temp", Timestamp: time.Now(), Payload: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "sensor_temp.log"))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		t.Fatal("expected log content")
	}
}
