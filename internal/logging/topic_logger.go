package logging

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type TopicLogger struct {
	dir string
	mu  sync.Mutex
}

type Entry struct {
	ID        string    `json:"id"`
	StreamID  string    `json:"stream_id,omitempty"`
	Topic     string    `json:"topic"`
	Timestamp time.Time `json:"timestamp"`
	Payload   string    `json:"payload"`
}

func NewTopicLogger(dir string) *TopicLogger {
	if dir == "" {
		dir = "logs/topics"
	}
	return &TopicLogger{dir: dir}
}

func (l *TopicLogger) Log(entry Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if err := os.MkdirAll(l.dir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(l.dir, safeTopic(entry.Topic)+".log")
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()
	return json.NewEncoder(file).Encode(entry)
}

func safeTopic(topic string) string {
	topic = strings.TrimSpace(topic)
	topic = strings.ReplaceAll(topic, "/", "_")
	topic = strings.ReplaceAll(topic, "\\", "_")
	topic = strings.ReplaceAll(topic, "..", "_")
	if topic == "" {
		return "unknown"
	}
	return topic
}
