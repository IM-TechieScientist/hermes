package protocol

import "time"

const (
	TypeRegister  = "register"
	TypePublish   = "publish"
	TypeMessage   = "message"
	TypeAck       = "ack"
	TypeReplay    = "replay"
	TypeTopics    = "topics"
	TypeNodes     = "nodes"
	TypeHeartbeat = "heartbeat"
	TypeSchema    = "schema"
	TypeSchemas   = "schemas"
	TypeError     = "error"
)

type QoS string

const (
	QoSReliable   QoS = "reliable"
	QoSBestEffort QoS = "best-effort"
)

type Frame struct {
	Type      string            `json:"type"`
	Node      string            `json:"node,omitempty"`
	Role      string            `json:"role,omitempty"`
	Topic     string            `json:"topic,omitempty"`
	QoS       QoS               `json:"qos,omitempty"`
	ID        string            `json:"id,omitempty"`
	Offset    string            `json:"offset,omitempty"`
	Payload   []byte            `json:"payload,omitempty"`
	Timestamp time.Time         `json:"timestamp,omitempty"`
	Topics    []TopicSnapshot   `json:"topics,omitempty"`
	Nodes     []NodeSnapshot    `json:"nodes,omitempty"`
	Metrics   *BrokerMetrics    `json:"metrics,omitempty"`
	Schema    []byte            `json:"schema,omitempty"`
	Schemas   []SchemaSnapshot  `json:"schemas,omitempty"`
	Error     string            `json:"error,omitempty"`
	Meta      map[string]string `json:"meta,omitempty"`
}

type NodeSnapshot struct {
	Name              string    `json:"name"`
	PublishTopics     []string  `json:"publish_topics"`
	SubscribeTopics   []string  `json:"subscribe_topics"`
	LastSeen          time.Time `json:"last_seen"`
	Alive             bool      `json:"alive"`
	LastTransport     string    `json:"last_transport,omitempty"`
	LastRemoteAddress string    `json:"last_remote_address,omitempty"`
}

type TopicSnapshot struct {
	Name                  string    `json:"name"`
	HasSchema             bool      `json:"has_schema"`
	Published             uint64    `json:"published"`
	Subscribers           int       `json:"subscribers"`
	ReliableSubs          int       `json:"reliable_subscribers"`
	BestEffortSubs        int       `json:"best_effort_subscribers"`
	MessagesPerSec        float64   `json:"messages_per_sec"`
	AverageMessagesPerSec float64   `json:"average_messages_per_sec"`
	ReliableDelivered     uint64    `json:"reliable_delivered"`
	ReliableDropped       uint64    `json:"reliable_dropped"`
	DeadLetters           uint64    `json:"dead_letters"`
	UDPForwarded          uint64    `json:"udp_forwarded"`
	UDPDropped            uint64    `json:"udp_dropped"`
	QueueDepth            int       `json:"queue_depth"`
	QueueCapacity         int       `json:"queue_capacity"`
	LastMessageID         string    `json:"last_message_id,omitempty"`
	LastMessageAt         time.Time `json:"last_message_at,omitempty"`
	LastRedisStreamID     string    `json:"last_redis_stream_id,omitempty"`
	SchemaAvgNanos        int64     `json:"schema_avg_nanos,omitempty"`
	SchemaMaxNanos        int64     `json:"schema_max_nanos,omitempty"`
	SchemaLastNanos       int64     `json:"schema_last_nanos,omitempty"`
	RedisAvgNanos         int64     `json:"redis_avg_nanos,omitempty"`
	RedisMaxNanos         int64     `json:"redis_max_nanos,omitempty"`
	RedisLastNanos        int64     `json:"redis_last_nanos,omitempty"`
	LogAvgNanos           int64     `json:"log_avg_nanos,omitempty"`
	LogMaxNanos           int64     `json:"log_max_nanos,omitempty"`
	LogLastNanos          int64     `json:"log_last_nanos,omitempty"`
	AcceptAvgNanos        int64     `json:"accept_avg_nanos,omitempty"`
	AcceptMaxNanos        int64     `json:"accept_max_nanos,omitempty"`
	AcceptLastNanos       int64     `json:"accept_last_nanos,omitempty"`
}

type SchemaSnapshot struct {
	Topic        string    `json:"topic"`
	Schema       []byte    `json:"schema,omitempty"`
	RegisteredAt time.Time `json:"registered_at"`
}

type LatencySnapshot struct {
	Count     uint64 `json:"count"`
	AvgNanos  int64  `json:"avg_nanos"`
	MaxNanos  int64  `json:"max_nanos"`
	LastNanos int64  `json:"last_nanos"`
}

type BrokerMetrics struct {
	StartedAt   time.Time       `json:"started_at"`
	UptimeNanos int64           `json:"uptime_nanos"`
	Topics      int             `json:"topics"`
	Nodes       int             `json:"nodes"`
	Published   uint64          `json:"published"`
	DeadLetters uint64          `json:"dead_letters"`
	Schema      LatencySnapshot `json:"schema"`
	RedisAppend LatencySnapshot `json:"redis_append"`
	LogWrite    LatencySnapshot `json:"log_write"`
	AcceptTotal LatencySnapshot `json:"accept_total"`
}

func NormalizeQoS(value string) QoS {
	switch value {
	case string(QoSBestEffort), "besteffort", "udp":
		return QoSBestEffort
	default:
		return QoSReliable
	}
}
