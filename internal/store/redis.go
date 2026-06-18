package store

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type MessageRecord struct {
	StreamID  string
	ID        string
	Topic     string
	Payload   []byte
	Timestamp time.Time
	Reason    string
}

type RedisStore struct {
	client *redis.Client
}

func NewRedisStore(addr string) *RedisStore {
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	return &RedisStore{client: redis.NewClient(&redis.Options{Addr: addr})}
}

func (s *RedisStore) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

func (s *RedisStore) Append(ctx context.Context, topic, id string, payload []byte, ts time.Time) (string, error) {
	streamID, err := s.client.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey(topic),
		Values: map[string]any{
			"id":        id,
			"topic":     topic,
			"payload":   payload,
			"timestamp": ts.Format(time.RFC3339Nano),
		},
	}).Result()
	if err != nil {
		return "", err
	}
	return streamID, nil
}

func (s *RedisStore) Replay(ctx context.Context, topic, offset string, limit int64) ([]MessageRecord, error) {
	if offset == "" {
		offset = "0"
	}
	if limit <= 0 {
		limit = 1000
	}
	items, err := s.client.XRangeN(ctx, streamKey(topic), offset, "+", limit).Result()
	if err != nil {
		return nil, err
	}
	records := make([]MessageRecord, 0, len(items))
	for _, item := range items {
		ts, _ := time.Parse(time.RFC3339Nano, stringValue(item.Values["timestamp"]))
		records = append(records, MessageRecord{
			StreamID:  item.ID,
			ID:        stringValue(item.Values["id"]),
			Topic:     stringValue(item.Values["topic"]),
			Payload:   []byte(stringValue(item.Values["payload"])),
			Timestamp: ts,
			Reason:    stringValue(item.Values["reason"]),
		})
	}
	return records, nil
}

func (s *RedisStore) AppendDLQ(ctx context.Context, topic, id, reason string, payload []byte, ts time.Time) (string, error) {
	return s.client.XAdd(ctx, &redis.XAddArgs{
		Stream: fmt.Sprintf("hermes:dlq:%s", topic),
		Values: map[string]any{
			"id":        id,
			"topic":     topic,
			"payload":   payload,
			"timestamp": ts.Format(time.RFC3339Nano),
			"reason":    reason,
		},
	}).Result()
}

func (s *RedisStore) DLQ(ctx context.Context, topic string, limit int64) ([]MessageRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	items, err := s.client.XRevRangeN(ctx, fmt.Sprintf("hermes:dlq:%s", topic), "+", "-", limit).Result()
	if err != nil {
		return nil, err
	}
	records := make([]MessageRecord, 0, len(items))
	for _, item := range items {
		ts, _ := time.Parse(time.RFC3339Nano, stringValue(item.Values["timestamp"]))
		records = append(records, MessageRecord{
			StreamID:  item.ID,
			ID:        stringValue(item.Values["id"]),
			Topic:     stringValue(item.Values["topic"]),
			Payload:   []byte(stringValue(item.Values["payload"])),
			Timestamp: ts,
		})
	}
	return records, nil
}

func (s *RedisStore) Close() error {
	return s.client.Close()
}

func streamKey(topic string) string {
	return fmt.Sprintf("hermes:stream:%s", topic)
}

func stringValue(v any) string {
	switch value := v.(type) {
	case string:
		return value
	case []byte:
		return string(value)
	default:
		return fmt.Sprint(value)
	}
}
