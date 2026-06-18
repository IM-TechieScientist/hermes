package broker

import (
	"bufio"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	topiclog "hermes/internal/logging"
	"hermes/internal/protocol"
	"hermes/internal/schema"
	"hermes/internal/store"
)

//go:embed dashboard.html
var dashboardFS embed.FS

type Config struct {
	TCPAddr             string
	UDPAddr             string
	HTTPAddr            string
	RedisAddr           string
	LogDir              string
	RetryCount          int
	UDPBuffer           int
	SubscriberQueueSize int
	AckTimeout          time.Duration
}

type Broker struct {
	cfg       Config
	store     *store.RedisStore
	logger    *topiclog.TopicLogger
	topics    map[string]*topicState
	nodes     map[string]*nodeState
	schemas   *schema.Registry
	mu        sync.RWMutex
	idCounter atomic.Uint64
	startedAt time.Time
}

type topicState struct {
	name         string
	reliableSubs map[*tcpSubscriber]struct{}
	udpSubs      map[string]*net.UDPAddr
	published    uint64
	windowCount  uint64
	windowStart  time.Time
	createdAt    time.Time
	lastID       string
	lastStreamID string
	lastAt       time.Time
	recent       []protocol.Frame
	metrics      topicMetrics
}

type topicMetrics struct {
	reliableDelivered uint64
	reliableDropped   uint64
	deadLetters       uint64
	udpForwarded      uint64
	udpDropped        uint64
	schemaLatency     latencyStats
	redisLatency      latencyStats
	logLatency        latencyStats
	acceptLatency     latencyStats
}

type latencyStats struct {
	count uint64
	total time.Duration
	max   time.Duration
	last  time.Duration
}

type nodeState struct {
	name              string
	publishTopics     map[string]struct{}
	subscribeTopics   map[string]struct{}
	lastSeen          time.Time
	lastTransport     string
	lastRemoteAddress string
}

type tcpSubscriber struct {
	node      string
	topic     string
	conn      net.Conn
	enc       *json.Encoder
	acks      chan string
	queue     chan protocol.Frame
	done      chan struct{}
	mu        sync.Mutex
	closeOnce sync.Once
}

func New(cfg Config) *Broker {
	if cfg.TCPAddr == "" {
		cfg.TCPAddr = "127.0.0.1:7447"
	}
	if cfg.UDPAddr == "" {
		cfg.UDPAddr = cfg.TCPAddr
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = "127.0.0.1:8080"
	}
	if cfg.RetryCount <= 0 {
		cfg.RetryCount = 3
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = 2 * time.Second
	}
	if cfg.UDPBuffer <= 0 {
		cfg.UDPBuffer = 4 * 1024 * 1024
	}
	if cfg.SubscriberQueueSize <= 0 {
		cfg.SubscriberQueueSize = 1024
	}
	return &Broker{
		cfg:       cfg,
		store:     store.NewRedisStore(cfg.RedisAddr),
		logger:    topiclog.NewTopicLogger(cfg.LogDir),
		topics:    make(map[string]*topicState),
		nodes:     make(map[string]*nodeState),
		schemas:   schema.NewRegistry(),
		startedAt: time.Now(),
	}
}

func (b *Broker) Run(ctx context.Context) error {
	if err := b.store.Ping(ctx); err != nil {
		return fmt.Errorf("redis unavailable: %w", err)
	}

	errCh := make(chan error, 3)
	go func() { errCh <- b.runTCP(ctx) }()
	go func() { errCh <- b.runUDP(ctx) }()
	go func() { errCh <- b.runHTTP(ctx) }()

	select {
	case <-ctx.Done():
		_ = b.store.Close()
		return ctx.Err()
	case err := <-errCh:
		_ = b.store.Close()
		return err
	}
}

func (b *Broker) runTCP(ctx context.Context) error {
	ln, err := net.Listen("tcp", b.cfg.TCPAddr)
	if err != nil {
		return err
	}
	defer ln.Close()
	log.Printf("hermes broker tcp listening on %s", b.cfg.TCPAddr)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go b.handleTCP(conn)
	}
}

func (b *Broker) handleTCP(conn net.Conn) {
	scanner := bufio.NewScanner(conn)
	enc := json.NewEncoder(conn)
	var sub *tcpSubscriber
	defer func() {
		if sub != nil {
			b.removeReliableSub(sub)
		}
		_ = conn.Close()
	}()

	for scanner.Scan() {
		var frame protocol.Frame
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: err.Error()})
			continue
		}
		switch frame.Type {
		case protocol.TypeRegister:
			if frame.Role != "subscriber" || frame.Topic == "" {
				_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: "subscriber topic is required"})
				continue
			}
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), "", frame.Topic)
			sub = &tcpSubscriber{
				node:  frame.Node,
				topic: frame.Topic,
				conn:  conn,
				enc:   enc,
				acks:  make(chan string, 32),
				queue: make(chan protocol.Frame, b.cfg.SubscriberQueueSize),
				done:  make(chan struct{}),
			}
			b.addReliableSub(sub)
			go b.runReliableSubscriber(sub)
			sub.mu.Lock()
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, Topic: frame.Topic})
			sub.mu.Unlock()
		case protocol.TypePublish:
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), frame.Topic, "")
			msg, err := b.acceptMessage(context.Background(), frame.Topic, protocol.QoSReliable, frame.Payload)
			if err != nil {
				_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: err.Error()})
				continue
			}
			b.routeMessage(msg)
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, ID: msg.ID, Topic: msg.Topic, Offset: msg.Offset})
		case protocol.TypeAck:
			if sub != nil {
				select {
				case sub.acks <- frame.ID:
				default:
				}
			}
		case protocol.TypeReplay:
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), "", "")
			b.handleReplay(enc, frame)
		case protocol.TypeTopics:
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), "", "")
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, Topics: b.Snapshots()})
		case protocol.TypeNodes:
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), "", "")
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, Nodes: b.NodeSnapshots()})
		case protocol.TypeSchema:
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), "", "")
			if frame.Topic == "" {
				_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: "topic is required"})
				continue
			}
			if len(frame.Schema) == 0 {
				_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: "schema is required"})
				continue
			}
			if err := b.schemas.Register(frame.Topic, frame.Schema); err != nil {
				_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: err.Error()})
				continue
			}
			b.ensureTopic(frame.Topic)
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, Topic: frame.Topic})
		case protocol.TypeSchemas:
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), "", "")
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, Schemas: b.SchemaSnapshots(frame.Topic)})
		case protocol.TypeHeartbeat:
			b.recordNode(frame.Node, "tcp", conn.RemoteAddr().String(), "", "")
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, Node: frame.Node})
		default:
			_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: "unknown frame type"})
		}
	}
}

func (b *Broker) runUDP(ctx context.Context) error {
	addr, err := net.ResolveUDPAddr("udp", b.cfg.UDPAddr)
	if err != nil {
		return err
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetReadBuffer(b.cfg.UDPBuffer)
	_ = conn.SetWriteBuffer(b.cfg.UDPBuffer)
	log.Printf("hermes broker udp listening on %s", b.cfg.UDPAddr)

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	buf := make([]byte, 65535)
	for {
		nread, remote, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		var frame protocol.Frame
		if err := json.Unmarshal(buf[:nread], &frame); err != nil {
			continue
		}
		switch frame.Type {
		case protocol.TypeRegister:
			if frame.Role == "subscriber" && frame.Topic != "" {
				b.recordNode(frame.Node, "udp", remote.String(), "", frame.Topic)
				b.addUDPSub(frame.Topic, remote)
			}
		case protocol.TypePublish:
			b.recordNode(frame.Node, "udp", remote.String(), frame.Topic, "")
			msg, err := b.acceptMessage(context.Background(), frame.Topic, protocol.QoSBestEffort, frame.Payload)
			if err == nil {
				b.routeUDP(conn, msg)
			}
		}
	}
}

func (b *Broker) runHTTP(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		data, _ := dashboardFS.ReadFile("dashboard.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(data)
	})
	mux.HandleFunc("/api/topics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(b.Snapshots())
	})
	mux.HandleFunc("/api/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(b.Metrics())
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(b.PrometheusMetrics()))
	})
	mux.HandleFunc("/api/nodes", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(b.NodeSnapshots())
	})
	mux.HandleFunc("/api/schemas", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(b.SchemaSnapshots(r.URL.Query().Get("topic")))
	})
	mux.HandleFunc("/api/schema", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		topic := r.URL.Query().Get("topic")
		if topic == "" {
			http.Error(w, "topic is required", http.StatusBadRequest)
			return
		}
		var body struct {
			Schema json.RawMessage `json:"schema"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(body.Schema) == 0 {
			http.Error(w, "schema is required", http.StatusBadRequest)
			return
		}
		if err := b.schemas.Register(topic, body.Schema); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		b.ensureTopic(topic)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"topic": topic, "status": "registered"})
	})
	mux.HandleFunc("/api/replay", func(w http.ResponseWriter, r *http.Request) {
		topic := r.URL.Query().Get("topic")
		from := r.URL.Query().Get("from")
		if topic == "" {
			http.Error(w, "topic is required", http.StatusBadRequest)
			return
		}
		records, err := b.store.Replay(r.Context(), topic, from, 100)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(records)
	})
	mux.HandleFunc("/api/dlq", func(w http.ResponseWriter, r *http.Request) {
		topic := r.URL.Query().Get("topic")
		if topic == "" {
			http.Error(w, "topic is required", http.StatusBadRequest)
			return
		}
		records, err := b.store.DLQ(r.Context(), topic, 100)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(records)
	})

	srv := &http.Server{Addr: b.cfg.HTTPAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	log.Printf("hermes dashboard listening on http://%s", b.cfg.HTTPAddr)
	err := srv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (b *Broker) acceptMessage(ctx context.Context, topic string, qos protocol.QoS, payload []byte) (protocol.Frame, error) {
	if topic == "" {
		return protocol.Frame{}, errors.New("topic is required")
	}
	acceptStart := time.Now()
	schemaStart := time.Now()
	if err := b.schemas.Validate(topic, payload); err != nil {
		b.recordLatency(topic, "schema", time.Since(schemaStart))
		b.recordLatency(topic, "accept", time.Since(acceptStart))
		return protocol.Frame{}, fmt.Errorf("schema validation failed: %w", err)
	}
	b.recordLatency(topic, "schema", time.Since(schemaStart))
	now := time.Now().UTC()
	id := fmt.Sprintf("%d-%d", now.UnixNano(), b.idCounter.Add(1))
	msg := protocol.Frame{Type: protocol.TypeMessage, Topic: topic, QoS: qos, ID: id, Payload: payload, Timestamp: now}
	redisStart := time.Now()
	streamID, err := b.store.Append(ctx, topic, id, payload, now)
	b.recordLatency(topic, "redis", time.Since(redisStart))
	if err != nil {
		b.recordLatency(topic, "accept", time.Since(acceptStart))
		return protocol.Frame{}, err
	}
	msg.Offset = streamID
	logStart := time.Now()
	if err := b.logger.Log(topiclog.Entry{ID: id, StreamID: streamID, Topic: topic, Timestamp: now, Payload: string(payload)}); err != nil {
		b.recordLatency(topic, "log", time.Since(logStart))
		b.recordLatency(topic, "accept", time.Since(acceptStart))
		return protocol.Frame{}, err
	}
	b.recordLatency(topic, "log", time.Since(logStart))
	b.record(msg)
	b.recordLatency(topic, "accept", time.Since(acceptStart))
	return msg, nil
}

func (b *Broker) routeMessage(msg protocol.Frame) {
	b.mu.RLock()
	state := b.topics[msg.Topic]
	subs := make([]*tcpSubscriber, 0)
	if state != nil {
		for sub := range state.reliableSubs {
			subs = append(subs, sub)
		}
	}
	b.mu.RUnlock()

	for _, sub := range subs {
		select {
		case sub.queue <- msg:
		case <-sub.done:
		default:
			b.recordReliableDrop(msg.Topic, true)
			go b.appendDLQ(msg, "reliable subscriber queue full")
		}
	}
}

func (b *Broker) routeUDP(conn *net.UDPConn, msg protocol.Frame) {
	b.mu.RLock()
	state := b.topics[msg.Topic]
	subs := make([]*net.UDPAddr, 0)
	if state != nil {
		for _, addr := range state.udpSubs {
			subs = append(subs, addr)
		}
	}
	b.mu.RUnlock()

	raw, _ := json.Marshal(msg)
	for _, sub := range subs {
		if _, err := conn.WriteToUDP(raw, sub); err != nil {
			b.recordUDPSend(msg.Topic, false)
			continue
		}
		b.recordUDPSend(msg.Topic, true)
	}
}

func (b *Broker) runReliableSubscriber(sub *tcpSubscriber) {
	for {
		select {
		case msg := <-sub.queue:
			if b.deliverReliable(sub, msg) {
				b.recordReliableDelivered(msg.Topic)
				continue
			}
			b.recordReliableDrop(msg.Topic, true)
			b.appendDLQ(msg, "reliable delivery ack timeout")
		case <-sub.done:
			return
		}
	}
}

func (b *Broker) deliverReliable(sub *tcpSubscriber, msg protocol.Frame) bool {
	for attempt := 0; attempt < b.cfg.RetryCount; attempt++ {
		sub.mu.Lock()
		err := sub.enc.Encode(msg)
		sub.mu.Unlock()
		if err != nil {
			return false
		}
		timer := time.NewTimer(b.cfg.AckTimeout)
		select {
		case ackID := <-sub.acks:
			timer.Stop()
			if ackID == msg.ID {
				return true
			}
		case <-timer.C:
		}
	}
	return false
}

func (b *Broker) appendDLQ(msg protocol.Frame, reason string) {
	_, _ = b.store.AppendDLQ(context.Background(), msg.Topic, msg.ID, reason, msg.Payload, time.Now().UTC())
}

func (b *Broker) handleReplay(enc *json.Encoder, frame protocol.Frame) {
	records, err := b.store.Replay(context.Background(), frame.Topic, frame.Offset, 1000)
	if err != nil {
		_ = enc.Encode(protocol.Frame{Type: protocol.TypeError, Error: err.Error()})
		return
	}
	for _, record := range records {
		_ = enc.Encode(protocol.Frame{
			Type:      protocol.TypeMessage,
			Topic:     record.Topic,
			ID:        record.ID,
			Offset:    record.StreamID,
			Payload:   record.Payload,
			Timestamp: record.Timestamp,
		})
	}
	_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, Topic: frame.Topic})
}

func (b *Broker) addReliableSub(sub *tcpSubscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	state := b.ensureTopicLocked(sub.topic)
	state.reliableSubs[sub] = struct{}{}
}

func (b *Broker) removeReliableSub(sub *tcpSubscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if state := b.topics[sub.topic]; state != nil {
		delete(state.reliableSubs, sub)
	}
	sub.closeOnce.Do(func() { close(sub.done) })
}

func (b *Broker) addUDPSub(topic string, addr *net.UDPAddr) {
	b.mu.Lock()
	defer b.mu.Unlock()
	state := b.ensureTopicLocked(topic)
	state.udpSubs[addr.String()] = addr
}

func (b *Broker) ensureTopic(topic string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ensureTopicLocked(topic)
}

func (b *Broker) recordNode(name, transport, remote, publishTopic, subscribeTopic string) {
	if name == "" {
		name = "anonymous"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	state := b.nodes[name]
	if state == nil {
		state = &nodeState{
			name:            name,
			publishTopics:   make(map[string]struct{}),
			subscribeTopics: make(map[string]struct{}),
		}
		b.nodes[name] = state
	}
	state.lastSeen = time.Now().UTC()
	state.lastTransport = transport
	state.lastRemoteAddress = remote
	if publishTopic != "" {
		state.publishTopics[publishTopic] = struct{}{}
	}
	if subscribeTopic != "" {
		state.subscribeTopics[subscribeTopic] = struct{}{}
	}
}

func (b *Broker) recordReliableDelivered(topic string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ensureTopicLocked(topic).metrics.reliableDelivered++
}

func (b *Broker) recordReliableDrop(topic string, deadLetter bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	metrics := &b.ensureTopicLocked(topic).metrics
	metrics.reliableDropped++
	if deadLetter {
		metrics.deadLetters++
	}
}

func (b *Broker) recordUDPSend(topic string, delivered bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	metrics := &b.ensureTopicLocked(topic).metrics
	if delivered {
		metrics.udpForwarded++
		return
	}
	metrics.udpDropped++
}

func (b *Broker) recordLatency(topic, kind string, value time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	metrics := &b.ensureTopicLocked(topic).metrics
	switch kind {
	case "schema":
		metrics.schemaLatency.record(value)
	case "redis":
		metrics.redisLatency.record(value)
	case "log":
		metrics.logLatency.record(value)
	case "accept":
		metrics.acceptLatency.record(value)
	}
}

func (s *latencyStats) record(value time.Duration) {
	s.count++
	s.total += value
	s.last = value
	if value > s.max {
		s.max = value
	}
}

func (s latencyStats) snapshot() protocol.LatencySnapshot {
	out := protocol.LatencySnapshot{
		Count:     s.count,
		MaxNanos:  s.max.Nanoseconds(),
		LastNanos: s.last.Nanoseconds(),
	}
	if s.count > 0 {
		out.AvgNanos = (s.total / time.Duration(s.count)).Nanoseconds()
	}
	return out
}

func (b *Broker) record(msg protocol.Frame) {
	b.mu.Lock()
	defer b.mu.Unlock()
	state := b.ensureTopicLocked(msg.Topic)
	now := time.Now()
	if now.Sub(state.windowStart) > time.Second {
		state.windowStart = now
		state.windowCount = 0
	}
	state.published++
	state.windowCount++
	state.lastID = msg.ID
	state.lastStreamID = msg.Offset
	state.lastAt = msg.Timestamp
	state.recent = append(state.recent, msg)
	if len(state.recent) > 20 {
		state.recent = state.recent[len(state.recent)-20:]
	}
}

func (b *Broker) ensureTopicLocked(topic string) *topicState {
	state := b.topics[topic]
	if state == nil {
		now := time.Now()
		state = &topicState{name: topic, reliableSubs: make(map[*tcpSubscriber]struct{}), udpSubs: make(map[string]*net.UDPAddr), windowStart: now, createdAt: now}
		b.topics[topic] = state
	}
	return state
}

func (b *Broker) Snapshots() []protocol.TopicSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()

	out := make([]protocol.TopicSnapshot, 0, len(b.topics))
	now := time.Now()
	for _, state := range b.topics {
		windowElapsed := now.Sub(state.windowStart)
		liveRate := 0.0
		if windowElapsed <= 2*time.Second && windowElapsed > 0 {
			liveRate = float64(state.windowCount) / windowElapsed.Seconds()
		}
		averageRate := 0.0
		lifetime := now.Sub(state.createdAt)
		if lifetime > 0 {
			averageRate = float64(state.published) / lifetime.Seconds()
		}
		queueDepth := 0
		queueCapacity := 0
		for sub := range state.reliableSubs {
			queueDepth += len(sub.queue)
			queueCapacity += cap(sub.queue)
		}
		out = append(out, protocol.TopicSnapshot{
			Name:                  state.name,
			HasSchema:             b.hasSchema(state.name),
			Published:             state.published,
			Subscribers:           len(state.reliableSubs) + len(state.udpSubs),
			ReliableSubs:          len(state.reliableSubs),
			BestEffortSubs:        len(state.udpSubs),
			MessagesPerSec:        liveRate,
			AverageMessagesPerSec: averageRate,
			ReliableDelivered:     state.metrics.reliableDelivered,
			ReliableDropped:       state.metrics.reliableDropped,
			DeadLetters:           state.metrics.deadLetters,
			UDPForwarded:          state.metrics.udpForwarded,
			UDPDropped:            state.metrics.udpDropped,
			QueueDepth:            queueDepth,
			QueueCapacity:         queueCapacity,
			LastMessageID:         state.lastID,
			LastMessageAt:         state.lastAt,
			LastRedisStreamID:     state.lastStreamID,
			SchemaAvgNanos:        state.metrics.schemaLatency.snapshot().AvgNanos,
			SchemaMaxNanos:        state.metrics.schemaLatency.snapshot().MaxNanos,
			SchemaLastNanos:       state.metrics.schemaLatency.snapshot().LastNanos,
			RedisAvgNanos:         state.metrics.redisLatency.snapshot().AvgNanos,
			RedisMaxNanos:         state.metrics.redisLatency.snapshot().MaxNanos,
			RedisLastNanos:        state.metrics.redisLatency.snapshot().LastNanos,
			LogAvgNanos:           state.metrics.logLatency.snapshot().AvgNanos,
			LogMaxNanos:           state.metrics.logLatency.snapshot().MaxNanos,
			LogLastNanos:          state.metrics.logLatency.snapshot().LastNanos,
			AcceptAvgNanos:        state.metrics.acceptLatency.snapshot().AvgNanos,
			AcceptMaxNanos:        state.metrics.acceptLatency.snapshot().MaxNanos,
			AcceptLastNanos:       state.metrics.acceptLatency.snapshot().LastNanos,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (b *Broker) Metrics() protocol.BrokerMetrics {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var published uint64
	var deadLetters uint64
	var schemaTotal latencyStats
	var redisTotal latencyStats
	var logTotal latencyStats
	var acceptTotal latencyStats
	for _, state := range b.topics {
		published += state.published
		deadLetters += state.metrics.deadLetters
		mergeLatency(&schemaTotal, state.metrics.schemaLatency)
		mergeLatency(&redisTotal, state.metrics.redisLatency)
		mergeLatency(&logTotal, state.metrics.logLatency)
		mergeLatency(&acceptTotal, state.metrics.acceptLatency)
	}
	return protocol.BrokerMetrics{
		StartedAt:   b.startedAt,
		UptimeNanos: time.Since(b.startedAt).Nanoseconds(),
		Topics:      len(b.topics),
		Nodes:       len(b.nodes),
		Published:   published,
		DeadLetters: deadLetters,
		Schema:      schemaTotal.snapshot(),
		RedisAppend: redisTotal.snapshot(),
		LogWrite:    logTotal.snapshot(),
		AcceptTotal: acceptTotal.snapshot(),
	}
}

func mergeLatency(dst *latencyStats, src latencyStats) {
	dst.count += src.count
	dst.total += src.total
	dst.last = src.last
	if src.max > dst.max {
		dst.max = src.max
	}
}

func (b *Broker) PrometheusMetrics() string {
	metrics := b.Metrics()
	topics := b.Snapshots()
	var out strings.Builder

	writePromHelp(&out, "hermes_uptime_seconds", "Hermes broker uptime in seconds.")
	writePromType(&out, "hermes_uptime_seconds", "gauge")
	writePromSample(&out, "hermes_uptime_seconds", "", float64(metrics.UptimeNanos)/float64(time.Second))

	writePromHelp(&out, "hermes_topics", "Number of topics known by the broker.")
	writePromType(&out, "hermes_topics", "gauge")
	writePromSample(&out, "hermes_topics", "", float64(metrics.Topics))

	writePromHelp(&out, "hermes_nodes", "Number of nodes known by the broker.")
	writePromType(&out, "hermes_nodes", "gauge")
	writePromSample(&out, "hermes_nodes", "", float64(metrics.Nodes))

	writePromHelp(&out, "hermes_messages_published_total", "Total messages accepted by the broker.")
	writePromType(&out, "hermes_messages_published_total", "counter")
	writePromSample(&out, "hermes_messages_published_total", "", float64(metrics.Published))

	writePromHelp(&out, "hermes_dead_letters_total", "Total messages written to dead-letter queues.")
	writePromType(&out, "hermes_dead_letters_total", "counter")
	writePromSample(&out, "hermes_dead_letters_total", "", float64(metrics.DeadLetters))

	writePromLatency(&out, "hermes_schema_validation_latency_seconds", "Schema validation latency in seconds.", metrics.Schema)
	writePromLatency(&out, "hermes_redis_append_latency_seconds", "Redis stream append latency in seconds.", metrics.RedisAppend)
	writePromLatency(&out, "hermes_log_write_latency_seconds", "Per-topic log write latency in seconds.", metrics.LogWrite)
	writePromLatency(&out, "hermes_accept_latency_seconds", "Total broker accept path latency in seconds.", metrics.AcceptTotal)

	writePromHelp(&out, "hermes_topic_messages_published_total", "Messages accepted per topic.")
	writePromType(&out, "hermes_topic_messages_published_total", "counter")
	writePromHelp(&out, "hermes_topic_live_messages_per_second", "Recent live message rate per topic.")
	writePromType(&out, "hermes_topic_live_messages_per_second", "gauge")
	writePromHelp(&out, "hermes_topic_average_messages_per_second", "Lifetime average message rate per topic.")
	writePromType(&out, "hermes_topic_average_messages_per_second", "gauge")
	writePromHelp(&out, "hermes_topic_subscribers", "Subscriber count per topic.")
	writePromType(&out, "hermes_topic_subscribers", "gauge")
	writePromHelp(&out, "hermes_topic_reliable_delivered_total", "Reliable deliveries acknowledged per topic.")
	writePromType(&out, "hermes_topic_reliable_delivered_total", "counter")
	writePromHelp(&out, "hermes_topic_reliable_dropped_total", "Reliable delivery drops per topic.")
	writePromType(&out, "hermes_topic_reliable_dropped_total", "counter")
	writePromHelp(&out, "hermes_topic_udp_forwarded_total", "UDP best-effort forwards per topic.")
	writePromType(&out, "hermes_topic_udp_forwarded_total", "counter")
	writePromHelp(&out, "hermes_topic_udp_dropped_total", "UDP best-effort send failures per topic.")
	writePromType(&out, "hermes_topic_udp_dropped_total", "counter")
	writePromHelp(&out, "hermes_topic_queue_depth", "Reliable subscriber queue depth per topic.")
	writePromType(&out, "hermes_topic_queue_depth", "gauge")
	writePromHelp(&out, "hermes_topic_queue_capacity", "Reliable subscriber queue capacity per topic.")
	writePromType(&out, "hermes_topic_queue_capacity", "gauge")

	for _, topic := range topics {
		labels := fmt.Sprintf(`topic="%s"`, promLabelValue(topic.Name))
		writePromSample(&out, "hermes_topic_messages_published_total", labels, float64(topic.Published))
		writePromSample(&out, "hermes_topic_live_messages_per_second", labels, topic.MessagesPerSec)
		writePromSample(&out, "hermes_topic_average_messages_per_second", labels, topic.AverageMessagesPerSec)
		writePromSample(&out, "hermes_topic_subscribers", labels, float64(topic.Subscribers))
		writePromSample(&out, "hermes_topic_reliable_delivered_total", labels, float64(topic.ReliableDelivered))
		writePromSample(&out, "hermes_topic_reliable_dropped_total", labels, float64(topic.ReliableDropped))
		writePromSample(&out, "hermes_topic_udp_forwarded_total", labels, float64(topic.UDPForwarded))
		writePromSample(&out, "hermes_topic_udp_dropped_total", labels, float64(topic.UDPDropped))
		writePromSample(&out, "hermes_topic_queue_depth", labels, float64(topic.QueueDepth))
		writePromSample(&out, "hermes_topic_queue_capacity", labels, float64(topic.QueueCapacity))
	}

	return out.String()
}

func writePromLatency(out *strings.Builder, name, help string, latency protocol.LatencySnapshot) {
	writePromHelp(out, name, help)
	writePromType(out, name, "gauge")
	writePromSample(out, name, `stat="avg"`, float64(latency.AvgNanos)/float64(time.Second))
	writePromSample(out, name, `stat="max"`, float64(latency.MaxNanos)/float64(time.Second))
	writePromSample(out, name, `stat="last"`, float64(latency.LastNanos)/float64(time.Second))
	writePromHelp(out, name+"_count", help+" Sample count.")
	writePromType(out, name+"_count", "counter")
	writePromSample(out, name+"_count", "", float64(latency.Count))
}

func writePromHelp(out *strings.Builder, name, help string) {
	fmt.Fprintf(out, "# HELP %s %s\n", name, help)
}

func writePromType(out *strings.Builder, name, typ string) {
	fmt.Fprintf(out, "# TYPE %s %s\n", name, typ)
}

func writePromSample(out *strings.Builder, name, labels string, value float64) {
	if labels == "" {
		fmt.Fprintf(out, "%s %.9g\n", name, value)
		return
	}
	fmt.Fprintf(out, "%s{%s} %.9g\n", name, labels, value)
}

func promLabelValue(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
	return replacer.Replace(value)
}

func (b *Broker) hasSchema(topic string) bool {
	_, ok := b.schemas.Get(topic)
	return ok
}

func (b *Broker) NodeSnapshots() []protocol.NodeSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()

	out := make([]protocol.NodeSnapshot, 0, len(b.nodes))
	now := time.Now().UTC()
	for _, state := range b.nodes {
		out = append(out, protocol.NodeSnapshot{
			Name:              state.name,
			PublishTopics:     sortedKeys(state.publishTopics),
			SubscribeTopics:   sortedKeys(state.subscribeTopics),
			LastSeen:          state.lastSeen,
			Alive:             now.Sub(state.lastSeen) <= 10*time.Second,
			LastTransport:     state.lastTransport,
			LastRemoteAddress: state.lastRemoteAddress,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (b *Broker) SchemaSnapshots(topic string) []protocol.SchemaSnapshot {
	items := b.schemas.List()
	out := make([]protocol.SchemaSnapshot, 0, len(items))
	for _, item := range items {
		if topic != "" && item.Topic != topic {
			continue
		}
		out = append(out, protocol.SchemaSnapshot{
			Topic:        item.Topic,
			Schema:       item.Raw,
			RegisteredAt: item.RegisteredAt,
		})
	}
	return out
}

func sortedKeys(values map[string]struct{}) []string {
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
