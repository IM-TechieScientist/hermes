package broker_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hermes/internal/broker"
	"hermes/internal/protocol"
	"hermes/pkg/hermes"
)

func TestIntegrationReliablePubSubReplayLogsAndTopics(t *testing.T) {
	env := startIntegrationEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sub := hermes.NewNode("it-reliable-sub", env.tcpAddr)
	got := make(chan hermes.Message, 1)
	go func() {
		err := sub.Subscribe(ctx, "it.reliable", hermes.Reliable, func(msg hermes.Message) {
			got <- msg
		})
		if err != nil && ctx.Err() == nil {
			t.Errorf("subscribe failed: %v", err)
		}
	}()
	time.Sleep(150 * time.Millisecond)

	pub := hermes.NewNode("it-reliable-pub", env.tcpAddr)
	publisher, err := pub.Publisher("it.reliable", hermes.Reliable)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(ctx, []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}

	msg := receiveMessage(t, got)
	if msg.Topic != "it.reliable" || string(msg.Payload) != `{"ok":true}` {
		t.Fatalf("unexpected message: %#v", msg)
	}

	var replayed []hermes.Message
	if err := pub.Replay(ctx, "it.reliable", "0", func(msg hermes.Message) {
		replayed = append(replayed, msg)
	}); err != nil {
		t.Fatal(err)
	}
	if len(replayed) != 1 || string(replayed[0].Payload) != `{"ok":true}` {
		t.Fatalf("unexpected replay: %#v", replayed)
	}

	topic := waitForTopic(t, ctx, pub, "it.reliable", func(topicName string, published, delivered uint64) bool {
		return topicName == "it.reliable" && published == 1 && delivered == 1
	})
	if topic.ReliableDropped != 0 || topic.DeadLetters != 0 {
		t.Fatalf("unexpected reliable failures: %#v", topic)
	}
	nodes, err := pub.Nodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !hasNodeTopic(nodes, "it-reliable-pub", "it.reliable", true) {
		t.Fatalf("publisher node not discovered: %#v", nodes)
	}
	if !hasNodeTopic(nodes, "it-reliable-sub", "it.reliable", false) {
		t.Fatalf("subscriber node not discovered: %#v", nodes)
	}

	logPath := filepath.Join(env.logDir, "it.reliable.log")
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		t.Fatal("expected per-topic log content")
	}

	resp, err := http.Get("http://" + env.httpAddr + "/api/topics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("dashboard topics status = %s", resp.Status)
	}

	metricsResp, err := http.Get("http://" + env.httpAddr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("prometheus metrics status = %s", metricsResp.Status)
	}
	metricsRaw, err := io.ReadAll(metricsResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(metricsRaw), "hermes_messages_published_total") {
		t.Fatalf("prometheus metrics missing published counter: %s", string(metricsRaw))
	}
}

func TestIntegrationSlowSubscriberBackpressure(t *testing.T) {
	env := startIntegrationEnvWithQueue(t, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	sub := hermes.NewNode("it-slow-sub", env.tcpAddr)
	got := make(chan hermes.Message, 32)
	go func() {
		err := sub.Subscribe(ctx, "it.slow", hermes.Reliable, func(msg hermes.Message) {
			got <- msg
			time.Sleep(200 * time.Millisecond)
		})
		if err != nil && ctx.Err() == nil {
			t.Errorf("slow subscribe failed: %v", err)
		}
	}()
	time.Sleep(150 * time.Millisecond)

	pub := hermes.NewNode("it-fast-pub", env.tcpAddr)
	publisher, err := pub.Publisher("it.slow", hermes.Reliable)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = publisher.Close() }()

	for i := 0; i < 20; i++ {
		if err := publisher.Publish(ctx, []byte(fmt.Sprintf(`{"seq":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}

	topic := waitForTopic(t, ctx, pub, "it.slow", func(topicName string, published, _ uint64) bool {
		topics, err := pub.Topics(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, topic := range topics {
			if topic.Name == topicName {
				return topic.Published == published && topic.ReliableDropped > 0 && topic.DeadLetters > 0
			}
		}
		return false
	})
	if topic.ReliableDropped == 0 || topic.DeadLetters == 0 {
		t.Fatalf("expected backpressure drops and DLQ writes: %#v", topic)
	}
}

func TestIntegrationBestEffortUDP(t *testing.T) {
	env := startIntegrationEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sub := hermes.NewNode("it-udp-sub", env.tcpAddr)
	got := make(chan hermes.Message, 1)
	go func() {
		err := sub.Subscribe(ctx, "it.udp", hermes.BestEffort, func(msg hermes.Message) {
			got <- msg
		})
		if err != nil && ctx.Err() == nil {
			t.Errorf("udp subscribe failed: %v", err)
		}
	}()
	time.Sleep(150 * time.Millisecond)

	pub := hermes.NewNode("it-udp-pub", env.tcpAddr)
	publisher, err := pub.Publisher("it.udp", hermes.BestEffort)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(ctx, []byte("best-effort")); err != nil {
		t.Fatal(err)
	}

	msg := receiveMessage(t, got)
	if msg.Topic != "it.udp" || string(msg.Payload) != "best-effort" {
		t.Fatalf("unexpected udp message: %#v", msg)
	}

	topic := waitForTopic(t, ctx, pub, "it.udp", func(topicName string, published, _ uint64) bool {
		return topicName == "it.udp" && published == 1
	})
	if topic.UDPForwarded != 1 || topic.UDPDropped != 0 {
		t.Fatalf("unexpected udp metrics: %#v", topic)
	}
}

func TestIntegrationSchemaEnforcement(t *testing.T) {
	env := startIntegrationEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	node := hermes.NewNode("it-schema-node", env.tcpAddr)
	err := node.RegisterSchema(ctx, "it.schema", []byte(`{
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

	schemas, err := node.Schemas(ctx, "it.schema")
	if err != nil {
		t.Fatal(err)
	}
	if len(schemas) != 1 || schemas[0].Topic != "it.schema" {
		t.Fatalf("unexpected schemas: %#v", schemas)
	}

	publisher, err := node.Publisher("it.schema", hermes.Reliable)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = publisher.Close() }()
	if err := publisher.Publish(ctx, []byte(`{"c":24,"unit":"celsius"}`)); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(ctx, []byte(`{"c":"hot","unit":"celsius"}`)); err == nil {
		t.Fatal("expected invalid payload to be rejected")
	}

	topic := waitForTopic(t, ctx, node, "it.schema", func(topicName string, published, _ uint64) bool {
		return topicName == "it.schema" && published == 1
	})
	if !topic.HasSchema {
		t.Fatalf("expected topic to report schema: %#v", topic)
	}
}

func TestIntegrationSchemaRejectsUDP(t *testing.T) {
	env := startIntegrationEnv(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	node := hermes.NewNode("it-schema-udp-node", env.tcpAddr)
	if err := node.RegisterSchema(ctx, "it.schema.udp", []byte(`{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}`)); err != nil {
		t.Fatal(err)
	}
	publisher, err := node.Publisher("it.schema.udp", hermes.BestEffort)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(ctx, []byte(`{"ok":"nope"}`)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	topics, err := node.Topics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range topics {
		if topic.Name == "it.schema.udp" && topic.Published != 0 {
			t.Fatalf("invalid udp publish should not be accepted: %#v", topic)
		}
	}
}

type integrationEnv struct {
	tcpAddr  string
	httpAddr string
	logDir   string
}

func startIntegrationEnv(t *testing.T) integrationEnv {
	return startIntegrationEnvWithQueue(t, 1024)
}

func startIntegrationEnvWithQueue(t *testing.T, queueSize int) integrationEnv {
	t.Helper()
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server not available")
	}

	redisPort := freePort(t)
	tcpPort := freePort(t)
	httpPort := freePort(t)
	tempDir := t.TempDir()

	redisCmd := exec.Command("redis-server",
		"--port", fmt.Sprint(redisPort),
		"--save", "",
		"--appendonly", "no",
		"--dir", tempDir,
	)
	if err := redisCmd.Start(); err != nil {
		t.Fatalf("start redis: %v", err)
	}
	t.Cleanup(func() {
		_ = redisCmd.Process.Kill()
		_ = redisCmd.Wait()
	})

	tcpAddr := fmt.Sprintf("127.0.0.1:%d", tcpPort)
	httpAddr := fmt.Sprintf("127.0.0.1:%d", httpPort)
	redisAddr := fmt.Sprintf("127.0.0.1:%d", redisPort)
	logDir := filepath.Join(tempDir, "logs")
	waitForTCP(t, redisAddr, "redis")

	b := broker.New(broker.Config{
		TCPAddr:             tcpAddr,
		UDPAddr:             tcpAddr,
		HTTPAddr:            httpAddr,
		RedisAddr:           redisAddr,
		LogDir:              logDir,
		RetryCount:          2,
		AckTimeout:          100 * time.Millisecond,
		SubscriberQueueSize: queueSize,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		if err := b.Run(ctx); err != nil && ctx.Err() == nil {
			t.Errorf("broker stopped: %v", err)
		}
	}()
	waitForTCP(t, tcpAddr, "broker")

	return integrationEnv{tcpAddr: tcpAddr, httpAddr: httpAddr, logDir: logDir}
}

func hasNodeTopic(nodes []protocol.NodeSnapshot, name, topic string, publish bool) bool {
	for _, node := range nodes {
		if node.Name != name {
			continue
		}
		topics := node.SubscribeTopics
		if publish {
			topics = node.PublishTopics
		}
		for _, nodeTopic := range topics {
			if nodeTopic == topic {
				return true
			}
		}
	}
	return false
}

func waitForTCP(t *testing.T, addr, name string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("%s did not start on %s", name, addr)
}

func receiveMessage(t *testing.T, ch <-chan hermes.Message) hermes.Message {
	t.Helper()
	select {
	case msg := <-ch:
		return msg
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for message")
		return hermes.Message{}
	}
}

func waitForTopic(t *testing.T, ctx context.Context, node *hermes.Node, name string, ok func(topicName string, published, reliableDelivered uint64) bool) protocol.TopicSnapshot {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		topics, err := node.Topics(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, topic := range topics {
			if topic.Name == name && ok(topic.Name, topic.Published, topic.ReliableDelivered) {
				return topic
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("topic %s did not reach expected state", name)
	return protocol.TopicSnapshot{}
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}
