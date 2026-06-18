package hermes

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"hermes/internal/protocol"
)

type QoS = protocol.QoS

const (
	Reliable   = protocol.QoSReliable
	BestEffort = protocol.QoSBestEffort
)

type Message struct {
	ID        string
	Topic     string
	Payload   []byte
	Timestamp time.Time
	Offset    string
}

type Callback func(Message)

type Node struct {
	name       string
	brokerAddr string
}

type Publisher struct {
	node    *Node
	topic   string
	qos     QoS
	mu      sync.Mutex
	conn    net.Conn
	enc     *json.Encoder
	scanner *bufio.Scanner
}

func NewNode(name, brokerAddr string) *Node {
	if brokerAddr == "" {
		brokerAddr = "127.0.0.1:7447"
	}
	if name == "" {
		name = fmt.Sprintf("node-%d", time.Now().UnixNano())
	}
	return &Node{name: name, brokerAddr: brokerAddr}
}

func (n *Node) Publisher(topic string, qos QoS) (*Publisher, error) {
	if topic == "" {
		return nil, errors.New("topic is required")
	}
	return &Publisher{node: n, topic: topic, qos: qos}, nil
}

func (p *Publisher) Publish(ctx context.Context, payload []byte) error {
	if p.qos == BestEffort {
		return p.publishUDP(ctx, payload)
	}
	return p.publishTCP(ctx, payload)
}

func (p *Publisher) publishTCP(ctx context.Context, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.ensureTCPConn(ctx); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = p.conn.SetDeadline(deadline)
	} else {
		_ = p.conn.SetDeadline(time.Time{})
	}
	frame := protocol.Frame{Type: protocol.TypePublish, Node: p.node.name, Topic: p.topic, QoS: Reliable, Payload: payload}
	if err := p.enc.Encode(frame); err != nil {
		p.closeLocked()
		return err
	}
	if err := readAck(p.scanner); err != nil {
		p.closeLocked()
		return err
	}
	return nil
}

func (p *Publisher) ensureTCPConn(ctx context.Context) error {
	if p.conn != nil {
		return nil
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", p.node.brokerAddr)
	if err != nil {
		return err
	}
	p.conn = conn
	p.enc = json.NewEncoder(conn)
	p.scanner = bufio.NewScanner(conn)
	return nil
}

func (p *Publisher) publishUDP(ctx context.Context, payload []byte) error {
	addr, err := net.ResolveUDPAddr("udp", p.node.brokerAddr)
	if err != nil {
		return err
	}
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "udp", addr.String())
	if err != nil {
		return err
	}
	defer conn.Close()
	if udpConn, ok := conn.(*net.UDPConn); ok {
		tuneUDPConn(udpConn)
	}

	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	frame := protocol.Frame{Type: protocol.TypePublish, Node: p.node.name, Topic: p.topic, QoS: BestEffort, Payload: payload}
	return json.NewEncoder(conn).Encode(frame)
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closeLocked()
}

func (p *Publisher) closeLocked() error {
	if p.conn == nil {
		return nil
	}
	err := p.conn.Close()
	p.conn = nil
	p.enc = nil
	p.scanner = nil
	return err
}

func (n *Node) Subscribe(ctx context.Context, topic string, qos QoS, cb Callback) error {
	if qos == BestEffort {
		return n.subscribeUDP(ctx, topic, cb)
	}
	return n.subscribeTCP(ctx, topic, cb)
}

func (n *Node) subscribeTCP(ctx context.Context, topic string, cb Callback) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.brokerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	enc := json.NewEncoder(conn)
	if err := enc.Encode(protocol.Frame{Type: protocol.TypeRegister, Node: n.name, Role: "subscriber", Topic: topic, QoS: Reliable}); err != nil {
		return err
	}

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		var frame protocol.Frame
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			continue
		}
		if frame.Type != protocol.TypeMessage {
			continue
		}
		cb(toMessage(frame))
		_ = enc.Encode(protocol.Frame{Type: protocol.TypeAck, ID: frame.ID, Topic: frame.Topic})
	}
	return scanner.Err()
}

func tuneUDPConn(conn *net.UDPConn) {
	const udpBufferSize = 4 * 1024 * 1024
	_ = conn.SetReadBuffer(udpBufferSize)
	_ = conn.SetWriteBuffer(udpBufferSize)
}

func (n *Node) subscribeUDP(ctx context.Context, topic string, cb Callback) error {
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	tuneUDPConn(conn)

	brokerAddr, err := net.ResolveUDPAddr("udp", n.brokerAddr)
	if err != nil {
		return err
	}
	register := protocol.Frame{Type: protocol.TypeRegister, Node: n.name, Role: "subscriber", Topic: topic, QoS: BestEffort}
	raw, _ := json.Marshal(register)
	if _, err := conn.WriteToUDP(raw, brokerAddr); err != nil {
		return err
	}

	errCh := make(chan error, 1)
	go func() {
		buf := make([]byte, 65535)
		for {
			nread, _, err := conn.ReadFromUDP(buf)
			if err != nil {
				errCh <- err
				return
			}
			var frame protocol.Frame
			if err := json.Unmarshal(buf[:nread], &frame); err == nil && frame.Type == protocol.TypeMessage {
				cb(toMessage(frame))
			}
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		return err
	}
}

func (n *Node) Replay(ctx context.Context, topic, offset string, cb Callback) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.brokerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	if offset == "" {
		offset = "0"
	}
	enc := json.NewEncoder(conn)
	if err := enc.Encode(protocol.Frame{Type: protocol.TypeReplay, Node: n.name, Topic: topic, Offset: offset}); err != nil {
		return err
	}

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		var frame protocol.Frame
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			continue
		}
		switch frame.Type {
		case protocol.TypeMessage:
			cb(toMessage(frame))
		case protocol.TypeAck:
			return nil
		case protocol.TypeError:
			return errors.New(frame.Error)
		}
	}
	return scanner.Err()
}

func (n *Node) Topics(ctx context.Context) ([]protocol.TopicSnapshot, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.brokerAddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if err := json.NewEncoder(conn).Encode(protocol.Frame{Type: protocol.TypeTopics, Node: n.name}); err != nil {
		return nil, err
	}
	var frame protocol.Frame
	if err := json.NewDecoder(conn).Decode(&frame); err != nil {
		return nil, err
	}
	if frame.Type == protocol.TypeError {
		return nil, errors.New(frame.Error)
	}
	return frame.Topics, nil
}

func (n *Node) Nodes(ctx context.Context) ([]protocol.NodeSnapshot, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.brokerAddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if err := json.NewEncoder(conn).Encode(protocol.Frame{Type: protocol.TypeNodes, Node: n.name}); err != nil {
		return nil, err
	}
	var frame protocol.Frame
	if err := json.NewDecoder(conn).Decode(&frame); err != nil {
		return nil, err
	}
	if frame.Type == protocol.TypeError {
		return nil, errors.New(frame.Error)
	}
	return frame.Nodes, nil
}

func (n *Node) RegisterSchema(ctx context.Context, topic string, schema []byte) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.brokerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	frame := protocol.Frame{Type: protocol.TypeSchema, Node: n.name, Topic: topic, Schema: schema}
	if err := json.NewEncoder(conn).Encode(frame); err != nil {
		return err
	}
	return readAck(bufio.NewScanner(conn))
}

func (n *Node) Schemas(ctx context.Context, topic string) ([]protocol.SchemaSnapshot, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.brokerAddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if err := json.NewEncoder(conn).Encode(protocol.Frame{Type: protocol.TypeSchemas, Node: n.name, Topic: topic}); err != nil {
		return nil, err
	}
	var frame protocol.Frame
	if err := json.NewDecoder(conn).Decode(&frame); err != nil {
		return nil, err
	}
	if frame.Type == protocol.TypeError {
		return nil, errors.New(frame.Error)
	}
	return frame.Schemas, nil
}

func (n *Node) Heartbeat(ctx context.Context) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.brokerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := json.NewEncoder(conn).Encode(protocol.Frame{Type: protocol.TypeHeartbeat, Node: n.name}); err != nil {
		return err
	}
	return readAck(bufio.NewScanner(conn))
}

func (n *Node) HeartbeatLoop(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	if err := n.Heartbeat(ctx); err != nil {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := n.Heartbeat(ctx); err != nil {
				return err
			}
		}
	}
}

func readAck(scanner *bufio.Scanner) error {
	for scanner.Scan() {
		var frame protocol.Frame
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			continue
		}
		if frame.Type == protocol.TypeAck {
			return nil
		}
		if frame.Type == protocol.TypeError {
			return errors.New(frame.Error)
		}
	}
	return scanner.Err()
}

func toMessage(frame protocol.Frame) Message {
	return Message{ID: frame.ID, Topic: frame.Topic, Payload: frame.Payload, Timestamp: frame.Timestamp, Offset: frame.Offset}
}

type OnceCallback struct {
	once sync.Once
	C    chan Message
}

func NewOnceCallback() *OnceCallback {
	return &OnceCallback{C: make(chan Message, 1)}
}

func (o *OnceCallback) Callback(msg Message) {
	o.once.Do(func() { o.C <- msg })
}
