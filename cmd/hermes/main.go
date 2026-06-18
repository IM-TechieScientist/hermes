package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"hermes/internal/protocol"
	"hermes/pkg/hermes"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "pub":
		pub(os.Args[2:])
	case "sub":
		sub(os.Args[2:])
	case "replay":
		replay(os.Args[2:])
	case "topics":
		topics(os.Args[2:])
	case "bench":
		bench(os.Args[2:])
	case "bench-suite":
		benchSuite(os.Args[2:])
	case "bench-sim":
		benchSim(os.Args[2:])
	case "bench-fanout":
		benchFanout(os.Args[2:])
	case "nodes":
		nodes(os.Args[2:])
	case "heartbeat":
		heartbeat(os.Args[2:])
	case "schema":
		schemaCmd(os.Args[2:])
	case "dlq":
		dlq(os.Args[2:])
	case "metrics":
		metrics(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func pub(args []string) {
	fs := flag.NewFlagSet("pub", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-publisher", "node name")
	topic := fs.String("topic", "", "topic name")
	qos := fs.String("qos", "reliable", "reliable or best-effort")
	data := fs.String("data", "", "message payload")
	_ = fs.Parse(args)

	node := hermes.NewNode(*nodeName, *brokerAddr)
	publisher, err := node.Publisher(*topic, protocol.NormalizeQoS(*qos))
	must(err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	must(publisher.Publish(ctx, []byte(*data)))
	fmt.Println("published")
}

func sub(args []string) {
	fs := flag.NewFlagSet("sub", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-subscriber", "node name")
	topic := fs.String("topic", "", "topic name")
	qos := fs.String("qos", "reliable", "reliable or best-effort")
	_ = fs.Parse(args)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	node := hermes.NewNode(*nodeName, *brokerAddr)
	fmt.Printf("subscribed topic=%s qos=%s\n", *topic, *qos)
	err := node.Subscribe(ctx, *topic, protocol.NormalizeQoS(*qos), func(msg hermes.Message) {
		fmt.Printf("%s %s %s\n", msg.Timestamp.Format(time.RFC3339Nano), msg.ID, string(msg.Payload))
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func replay(args []string) {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-replay", "node name")
	topic := fs.String("topic", "", "topic name")
	from := fs.String("from", "0", "Redis stream offset")
	_ = fs.Parse(args)

	node := hermes.NewNode(*nodeName, *brokerAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	must(node.Replay(ctx, *topic, *from, func(msg hermes.Message) {
		fmt.Printf("%s %s %s %s\n", msg.Offset, msg.Timestamp.Format(time.RFC3339Nano), msg.ID, string(msg.Payload))
	}))
}

func topics(args []string) {
	fs := flag.NewFlagSet("topics", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-topics", "node name")
	_ = fs.Parse(args)

	node := hermes.NewNode(*nodeName, *brokerAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snapshots, err := node.Topics(ctx)
	must(err)
	for _, t := range snapshots {
		fmt.Printf("%s schema=%t published=%d subscribers=%d live_rate=%.2f/s avg_rate=%.2f/s reliable_delivered=%d reliable_dropped=%d dead_letters=%d udp_forwarded=%d udp_dropped=%d queue=%d/%d last=%s\n",
			t.Name,
			t.HasSchema,
			t.Published,
			t.Subscribers,
			t.MessagesPerSec,
			t.AverageMessagesPerSec,
			t.ReliableDelivered,
			t.ReliableDropped,
			t.DeadLetters,
			t.UDPForwarded,
			t.UDPDropped,
			t.QueueDepth,
			t.QueueCapacity,
			t.LastRedisStreamID,
		)
	}
}

func bench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	topic := fs.String("topic", "bench", "topic name")
	qos := fs.String("qos", "reliable", "reliable or best-effort")
	messages := fs.Int("messages", 1000, "message count")
	size := fs.Int("size", 256, "payload size in bytes")
	timeout := fs.Duration("timeout", 15*time.Second, "maximum time to wait for benchmark completion")
	settle := fs.Duration("settle", time.Second, "quiet period after publishing before treating missing messages as dropped")
	rate := fs.Int("rate", 0, "publish rate limit in messages per second; 0 means unpaced")
	subscriberDelay := fs.Duration("subscriber-delay", 0, "artificial delay inside the subscriber callback before acking each message")
	output := fs.String("output", "text", "output format: text, json, or csv")
	_ = fs.Parse(args)

	result, err := runBench(context.Background(), benchOptions{
		BrokerAddr:      *brokerAddr,
		Topic:           *topic,
		QoS:             protocol.NormalizeQoS(*qos),
		Messages:        *messages,
		Size:            *size,
		Timeout:         *timeout,
		Settle:          *settle,
		Rate:            *rate,
		SubscriberDelay: *subscriberDelay,
		PublisherNode:   "bench-publisher",
		SubscriberNode:  "bench-subscriber",
	})
	must(err)
	must(writeBenchResult(os.Stdout, result, *output))
}

type benchOptions struct {
	BrokerAddr      string
	Topic           string
	QoS             protocol.QoS
	Messages        int
	Size            int
	Timeout         time.Duration
	Settle          time.Duration
	Rate            int
	SubscriberDelay time.Duration
	PublisherNode   string
	SubscriberNode  string
}

func runBench(parent context.Context, opts benchOptions) (benchResult, error) {
	if opts.BrokerAddr == "" {
		opts.BrokerAddr = "127.0.0.1:7447"
	}
	if opts.Topic == "" {
		opts.Topic = "bench"
	}
	if opts.Messages <= 0 {
		opts.Messages = 1000
	}
	if opts.Size <= 0 {
		opts.Size = 256
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 15 * time.Second
	}
	if opts.Settle <= 0 {
		opts.Settle = time.Second
	}
	if opts.PublisherNode == "" {
		opts.PublisherNode = "bench-publisher"
	}
	if opts.SubscriberNode == "" {
		opts.SubscriberNode = "bench-subscriber"
	}
	if opts.QoS == "" {
		opts.QoS = protocol.QoSReliable
	}
	ctx, cancel := context.WithTimeout(parent, opts.Timeout)
	defer cancel()
	received := make(chan time.Duration, opts.Messages)
	seen := make(map[int]struct{}, opts.Messages)
	var seenMu sync.Mutex

	subNode := hermes.NewNode(opts.SubscriberNode, opts.BrokerAddr)
	go func() {
		err := subNode.Subscribe(ctx, opts.Topic, opts.QoS, func(msg hermes.Message) {
			var payload benchPayload
			if err := json.Unmarshal(msg.Payload, &payload); err != nil {
				return
			}
			seenMu.Lock()
			if _, ok := seen[payload.Seq]; ok {
				seenMu.Unlock()
				return
			}
			seen[payload.Seq] = struct{}{}
			seenMu.Unlock()
			received <- time.Since(time.Unix(0, payload.SentUnixNano))
			if opts.SubscriberDelay > 0 {
				time.Sleep(opts.SubscriberDelay)
			}
		})
		if err != nil && ctx.Err() == nil {
			log.Printf("benchmark subscriber stopped: %v", err)
		}
	}()

	time.Sleep(250 * time.Millisecond)

	pubNode := hermes.NewNode(opts.PublisherNode, opts.BrokerAddr)
	publisher, err := pubNode.Publisher(opts.Topic, opts.QoS)
	if err != nil {
		return benchResult{}, err
	}
	defer func() { _ = publisher.Close() }()

	start := time.Now()
	var pace <-chan time.Time
	if opts.Rate > 0 {
		interval := time.Second / time.Duration(opts.Rate)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		pace = ticker.C
	}
	for i := 0; i < opts.Messages; i++ {
		if pace != nil {
			select {
			case <-pace:
			case <-ctx.Done():
				return newBenchResult(opts.Messages, collectBenchLatencies(ctx, received, opts.Messages, opts.Settle), time.Since(start), opts.QoS), nil
			}
		}
		payload, err := makeBenchPayload(i, opts.Size)
		if err != nil {
			return benchResult{}, err
		}
		if err := publisher.Publish(ctx, payload); err != nil {
			return benchResult{}, err
		}
	}

	latencies := collectBenchLatencies(ctx, received, opts.Messages, opts.Settle)
	elapsed := time.Since(start)
	return newBenchResult(opts.Messages, latencies, elapsed, opts.QoS), nil
}

type benchPayload struct {
	Seq          int    `json:"seq"`
	SentUnixNano int64  `json:"sent_unix_nano"`
	Pad          string `json:"pad,omitempty"`
}

func makeBenchPayload(seq, size int) ([]byte, error) {
	payload := benchPayload{Seq: seq, SentUnixNano: time.Now().UnixNano()}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if size > len(raw) {
		payload.Pad = strings.Repeat("x", size-len(raw)+len(`,"pad":""`))
		raw, err = json.Marshal(payload)
	}
	return raw, err
}

type benchResult struct {
	QoS              protocol.QoS `json:"qos"`
	Sent             int          `json:"sent"`
	Received         int          `json:"received"`
	Dropped          int          `json:"dropped"`
	Elapsed          string       `json:"elapsed"`
	ElapsedNanos     int64        `json:"elapsed_nanos"`
	ThroughputMsgSec float64      `json:"throughput_msg_sec"`
	P50              string       `json:"p50"`
	P95              string       `json:"p95"`
	P99              string       `json:"p99"`
	Min              string       `json:"min"`
	Max              string       `json:"max"`
	P50Nanos         int64        `json:"p50_nanos"`
	P95Nanos         int64        `json:"p95_nanos"`
	P99Nanos         int64        `json:"p99_nanos"`
	MinNanos         int64        `json:"min_nanos"`
	MaxNanos         int64        `json:"max_nanos"`
}

type fanoutCaseResult struct {
	Subscribers      int          `json:"subscribers"`
	QoS              protocol.QoS `json:"qos"`
	Topic            string       `json:"topic"`
	Sent             int          `json:"sent"`
	Expected         int          `json:"expected"`
	Received         int          `json:"received"`
	Dropped          int          `json:"dropped"`
	Elapsed          string       `json:"elapsed"`
	ElapsedNanos     int64        `json:"elapsed_nanos"`
	ThroughputMsgSec float64      `json:"throughput_msg_sec"`
	P50              string       `json:"p50"`
	P95              string       `json:"p95"`
	P99              string       `json:"p99"`
	Min              string       `json:"min"`
	Max              string       `json:"max"`
	P50Nanos         int64        `json:"p50_nanos"`
	P95Nanos         int64        `json:"p95_nanos"`
	P99Nanos         int64        `json:"p99_nanos"`
	MinNanos         int64        `json:"min_nanos"`
	MaxNanos         int64        `json:"max_nanos"`
}

type fanoutReport struct {
	GeneratedAt time.Time          `json:"generated_at"`
	Broker      string             `json:"broker"`
	QoS         protocol.QoS       `json:"qos"`
	Messages    int                `json:"messages"`
	Size        int                `json:"size"`
	Rate        int                `json:"rate"`
	Cases       []fanoutCaseResult `json:"cases"`
}

type fanoutDelivery struct {
	SubIndex int
	Seq      int
	Latency  time.Duration
}

func benchFanout(args []string) {
	fs := flag.NewFlagSet("bench-fanout", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	topicPrefix := fs.String("topic", "fanout", "topic prefix")
	qos := fs.String("qos", "reliable", "reliable or best-effort")
	messages := fs.Int("messages", 1000, "messages to publish per case")
	size := fs.Int("size", 256, "payload size in bytes")
	subscribers := fs.String("subscribers", "1,2,4,8,16", "comma-separated subscriber counts to sweep")
	rate := fs.Int("rate", 0, "publish rate limit in messages per second; 0 means unpaced")
	timeout := fs.Duration("timeout", 30*time.Second, "per-case timeout")
	settle := fs.Duration("settle", time.Second, "quiet period after publishing before counting drops")
	format := fs.String("format", "markdown", "output format: markdown or json")
	out := fs.String("out", "", "optional output file")
	_ = fs.Parse(args)

	counts, err := parseFanoutCounts(*subscribers)
	must(err)
	qosValue := protocol.NormalizeQoS(*qos)
	report := fanoutReport{
		GeneratedAt: time.Now().UTC(),
		Broker:      *brokerAddr,
		QoS:         qosValue,
		Messages:    *messages,
		Size:        *size,
		Rate:        *rate,
		Cases:       make([]fanoutCaseResult, 0, len(counts)),
	}
	for _, count := range counts {
		topic := fmt.Sprintf("%s.%d.%d", *topicPrefix, count, time.Now().UnixNano())
		result, err := runFanoutCase(context.Background(), fanoutOptions{
			BrokerAddr:  *brokerAddr,
			Topic:       topic,
			QoS:         qosValue,
			Messages:    *messages,
			Size:        *size,
			Subscribers: count,
			Rate:        *rate,
			Timeout:     *timeout,
			Settle:      *settle,
		})
		must(err)
		report.Cases = append(report.Cases, result)
		fmt.Fprintf(os.Stderr, "bench-fanout: subscribers=%d received=%d/%d dropped=%d p99=%s\n", count, result.Received, result.Expected, result.Dropped, result.P99)
	}

	var buf bytes.Buffer
	switch *format {
	case "json":
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		must(enc.Encode(report))
	case "markdown", "md", "":
		must(writeFanoutMarkdown(&buf, report))
	default:
		log.Fatalf("unknown format %q", *format)
	}
	if *out != "" {
		must(os.WriteFile(*out, buf.Bytes(), 0o644))
		return
	}
	_, _ = os.Stdout.Write(buf.Bytes())
}

type fanoutOptions struct {
	BrokerAddr  string
	Topic       string
	QoS         protocol.QoS
	Messages    int
	Size        int
	Subscribers int
	Rate        int
	Timeout     time.Duration
	Settle      time.Duration
}

func runFanoutCase(parent context.Context, opts fanoutOptions) (fanoutCaseResult, error) {
	if opts.BrokerAddr == "" {
		opts.BrokerAddr = "127.0.0.1:7447"
	}
	if opts.Topic == "" {
		opts.Topic = uniqueTopic("fanout")
	}
	if opts.Messages <= 0 {
		opts.Messages = 1000
	}
	if opts.Size <= 0 {
		opts.Size = 256
	}
	if opts.Subscribers <= 0 {
		opts.Subscribers = 1
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	if opts.Settle <= 0 {
		opts.Settle = time.Second
	}
	if opts.QoS == "" {
		opts.QoS = protocol.QoSReliable
	}
	ctx, cancel := context.WithTimeout(parent, opts.Timeout)
	defer cancel()

	expected := opts.Messages * opts.Subscribers
	received := make(chan fanoutDelivery, expected)
	for i := 0; i < opts.Subscribers; i++ {
		subIndex := i
		node := hermes.NewNode(fmt.Sprintf("fanout-sub-%02d", subIndex+1), opts.BrokerAddr)
		go func() {
			err := node.Subscribe(ctx, opts.Topic, opts.QoS, func(msg hermes.Message) {
				var payload benchPayload
				if err := json.Unmarshal(msg.Payload, &payload); err != nil {
					return
				}
				received <- fanoutDelivery{
					SubIndex: subIndex,
					Seq:      payload.Seq,
					Latency:  time.Since(time.Unix(0, payload.SentUnixNano)),
				}
			})
			if err != nil && ctx.Err() == nil {
				log.Printf("fanout subscriber stopped: %v", err)
			}
		}()
	}
	time.Sleep(500 * time.Millisecond)

	pubNode := hermes.NewNode("fanout-publisher", opts.BrokerAddr)
	publisher, err := pubNode.Publisher(opts.Topic, opts.QoS)
	if err != nil {
		return fanoutCaseResult{}, err
	}
	defer func() { _ = publisher.Close() }()

	start := time.Now()
	var pace <-chan time.Time
	if opts.Rate > 0 {
		interval := time.Second / time.Duration(opts.Rate)
		if interval <= 0 {
			interval = time.Nanosecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		pace = ticker.C
	}
	for i := 0; i < opts.Messages; i++ {
		if pace != nil {
			select {
			case <-pace:
			case <-ctx.Done():
				return newFanoutResult(opts, collectFanoutLatencies(ctx, received, expected, opts.Settle), time.Since(start)), nil
			}
		}
		payload, err := makeBenchPayload(i, opts.Size)
		if err != nil {
			return fanoutCaseResult{}, err
		}
		if err := publisher.Publish(ctx, payload); err != nil {
			return fanoutCaseResult{}, err
		}
	}

	latencies := collectFanoutLatencies(ctx, received, expected, opts.Settle)
	cancel()
	return newFanoutResult(opts, latencies, time.Since(start)), nil
}

func collectFanoutLatencies(ctx context.Context, received <-chan fanoutDelivery, want int, settle time.Duration) []time.Duration {
	latencies := make([]time.Duration, 0, want)
	seen := make(map[string]struct{}, want)
	timer := time.NewTimer(settle)
	defer timer.Stop()
	for len(latencies) < want {
		select {
		case delivery := <-received:
			key := fmt.Sprintf("%d:%d", delivery.SubIndex, delivery.Seq)
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				latencies = append(latencies, delivery.Latency)
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(settle)
		case <-timer.C:
			return latencies
		case <-ctx.Done():
			return latencies
		}
	}
	return latencies
}

func newFanoutResult(opts fanoutOptions, latencies []time.Duration, elapsed time.Duration) fanoutCaseResult {
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	expected := opts.Messages * opts.Subscribers
	result := fanoutCaseResult{
		Subscribers:      opts.Subscribers,
		QoS:              opts.QoS,
		Topic:            opts.Topic,
		Sent:             opts.Messages,
		Expected:         expected,
		Received:         len(latencies),
		Dropped:          expected - len(latencies),
		Elapsed:          elapsed.String(),
		ElapsedNanos:     elapsed.Nanoseconds(),
		ThroughputMsgSec: float64(len(latencies)) / elapsed.Seconds(),
	}
	if len(latencies) == 0 {
		return result
	}
	p50 := percentile(latencies, 50)
	p95 := percentile(latencies, 95)
	p99 := percentile(latencies, 99)
	result.P50 = p50.String()
	result.P95 = p95.String()
	result.P99 = p99.String()
	result.Min = latencies[0].String()
	result.Max = latencies[len(latencies)-1].String()
	result.P50Nanos = p50.Nanoseconds()
	result.P95Nanos = p95.Nanoseconds()
	result.P99Nanos = p99.Nanoseconds()
	result.MinNanos = latencies[0].Nanoseconds()
	result.MaxNanos = latencies[len(latencies)-1].Nanoseconds()
	return result
}

func parseFanoutCounts(value string) ([]int, error) {
	parts := strings.Split(value, ",")
	counts := make([]int, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		var count int
		if _, err := fmt.Sscanf(part, "%d", &count); err != nil {
			return nil, fmt.Errorf("invalid subscriber count %q", part)
		}
		if count <= 0 {
			return nil, fmt.Errorf("subscriber count must be positive: %d", count)
		}
		counts = append(counts, count)
	}
	if len(counts) == 0 {
		return nil, fmt.Errorf("at least one subscriber count is required")
	}
	return counts, nil
}

func writeFanoutMarkdown(w io.Writer, report fanoutReport) error {
	if _, err := fmt.Fprintf(w, "# Hermes Fan-Out Benchmark\n\nGenerated: `%s`\n\nBroker: `%s`  \nQoS: `%s`  \nMessages per case: `%d`  \nPayload size: `%s`\n\n",
		report.GeneratedAt.Format(time.RFC3339), report.Broker, report.QoS, report.Messages, humanBytes(report.Size)); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "| Subscribers | Expected Deliveries | Received | Dropped | Throughput | p50 | p95 | p99 |"); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "|---:|---:|---:|---:|---:|---:|---:|---:|"); err != nil {
		return err
	}
	for _, c := range report.Cases {
		if _, err := fmt.Fprintf(w, "| %d | %d | %d | %d | %.2f msg/s | %s | %s | %s |\n",
			c.Subscribers, c.Expected, c.Received, c.Dropped, c.ThroughputMsgSec, emptyDash(c.P50), emptyDash(c.P95), emptyDash(c.P99)); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, "\nThis benchmark shows the cost of routing one published message to many subscribers. Expected deliveries equals messages multiplied by subscriber count.")
	return err
}

func newBenchResult(sent int, latencies []time.Duration, elapsed time.Duration, qos protocol.QoS) benchResult {
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	received := len(latencies)
	dropped := sent - received
	throughput := float64(received) / elapsed.Seconds()
	result := benchResult{
		QoS:              qos,
		Sent:             sent,
		Received:         received,
		Dropped:          dropped,
		Elapsed:          elapsed.String(),
		ElapsedNanos:     elapsed.Nanoseconds(),
		ThroughputMsgSec: throughput,
	}
	if received == 0 {
		return result
	}
	p50 := percentile(latencies, 50)
	p95 := percentile(latencies, 95)
	p99 := percentile(latencies, 99)
	minLatency := latencies[0]
	maxLatency := latencies[len(latencies)-1]
	result.P50 = p50.String()
	result.P95 = p95.String()
	result.P99 = p99.String()
	result.Min = minLatency.String()
	result.Max = maxLatency.String()
	result.P50Nanos = p50.Nanoseconds()
	result.P95Nanos = p95.Nanoseconds()
	result.P99Nanos = p99.Nanoseconds()
	result.MinNanos = minLatency.Nanoseconds()
	result.MaxNanos = maxLatency.Nanoseconds()
	return result
}

func writeBenchResult(w io.Writer, result benchResult, format string) error {
	switch format {
	case "json":
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(result)
	case "csv":
		_, err := fmt.Fprintf(w, "qos,sent,received,dropped,elapsed_nanos,throughput_msg_sec,p50_nanos,p95_nanos,p99_nanos,min_nanos,max_nanos\n%s,%d,%d,%d,%d,%.2f,%d,%d,%d,%d,%d\n",
			result.QoS,
			result.Sent,
			result.Received,
			result.Dropped,
			result.ElapsedNanos,
			result.ThroughputMsgSec,
			result.P50Nanos,
			result.P95Nanos,
			result.P99Nanos,
			result.MinNanos,
			result.MaxNanos,
		)
		return err
	case "text", "":
		_, err := fmt.Fprintf(w, "qos=%s sent=%d received=%d dropped=%d elapsed=%s throughput=%.2f msg/sec\n", result.QoS, result.Sent, result.Received, result.Dropped, result.Elapsed, result.ThroughputMsgSec)
		if err != nil || result.Received == 0 {
			return err
		}
		_, err = fmt.Fprintf(w, "latency p50=%s p95=%s p99=%s min=%s max=%s\n", result.P50, result.P95, result.P99, result.Min, result.Max)
		return err
	default:
		return fmt.Errorf("unknown output format %q", format)
	}
}

type benchSuiteCase struct {
	Name            string                  `json:"name"`
	Topic           string                  `json:"topic"`
	QoS             protocol.QoS            `json:"qos"`
	Messages        int                     `json:"messages"`
	Size            int                     `json:"size"`
	Rate            int                     `json:"rate"`
	SubscriberDelay time.Duration           `json:"subscriber_delay"`
	Schema          json.RawMessage         `json:"schema,omitempty"`
	Notes           string                  `json:"notes,omitempty"`
	Result          benchResult             `json:"result"`
	Metrics         *protocol.BrokerMetrics `json:"metrics,omitempty"`
}

type benchSuiteReport struct {
	GeneratedAt time.Time        `json:"generated_at"`
	Broker      string           `json:"broker"`
	HTTP        string           `json:"http"`
	GoVersion   string           `json:"go_version"`
	GOOS        string           `json:"goos"`
	GOARCH      string           `json:"goarch"`
	Cases       []benchSuiteCase `json:"cases"`
}

func benchSuite(args []string) {
	fs := flag.NewFlagSet("bench-suite", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	httpAddr := fs.String("http", "http://127.0.0.1:8080", "broker HTTP address")
	out := fs.String("out", "", "optional output file")
	format := fs.String("format", "markdown", "output format: markdown or json")
	timeout := fs.Duration("timeout", 30*time.Second, "per-case timeout")
	settle := fs.Duration("settle", time.Second, "per-case settle period")
	_ = fs.Parse(args)

	cases := []benchSuiteCase{
		{Name: "Reliable burst", Topic: uniqueTopic("suite.reliable.burst"), QoS: protocol.QoSReliable, Messages: 500, Size: 256},
		{Name: "Reliable paced 1000/s", Topic: uniqueTopic("suite.reliable.paced1000"), QoS: protocol.QoSReliable, Messages: 500, Size: 256, Rate: 1000},
		{Name: "Reliable 4 KiB payload", Topic: uniqueTopic("suite.reliable.4k"), QoS: protocol.QoSReliable, Messages: 200, Size: 4096},
		{
			Name:     "Reliable with schema",
			Topic:    uniqueTopic("suite.reliable.schema"),
			QoS:      protocol.QoSReliable,
			Messages: 500,
			Size:     256,
			Schema:   json.RawMessage(`{"type":"object","properties":{"seq":{"type":"integer"},"sent_unix_nano":{"type":"integer"},"pad":{"type":"string"}},"required":["seq","sent_unix_nano"]}`),
			Notes:    "validates the benchmark JSON envelope before Redis persistence",
		},
		{Name: "UDP burst", Topic: uniqueTopic("suite.udp.burst"), QoS: protocol.QoSBestEffort, Messages: 500, Size: 256},
		{Name: "UDP paced 1000/s", Topic: uniqueTopic("suite.udp.paced1000"), QoS: protocol.QoSBestEffort, Messages: 500, Size: 256, Rate: 1000},
		{Name: "UDP paced 2000/s", Topic: uniqueTopic("suite.udp.paced2000"), QoS: protocol.QoSBestEffort, Messages: 500, Size: 256, Rate: 2000},
		{Name: "UDP 4 KiB paced 500/s", Topic: uniqueTopic("suite.udp.4k"), QoS: protocol.QoSBestEffort, Messages: 200, Size: 4096, Rate: 500},
	}

	ctx := context.Background()
	schemaNode := hermes.NewNode("bench-suite-schema", *brokerAddr)
	for i := range cases {
		if len(cases[i].Schema) > 0 {
			schemaCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := schemaNode.RegisterSchema(schemaCtx, cases[i].Topic, cases[i].Schema)
			cancel()
			must(err)
		}
		result, err := runBench(ctx, benchOptions{
			BrokerAddr:     *brokerAddr,
			Topic:          cases[i].Topic,
			QoS:            cases[i].QoS,
			Messages:       cases[i].Messages,
			Size:           cases[i].Size,
			Timeout:        *timeout,
			Settle:         *settle,
			Rate:           cases[i].Rate,
			PublisherNode:  "bench-suite-publisher",
			SubscriberNode: "bench-suite-subscriber",
		})
		must(err)
		cases[i].Result = result
		if metrics, err := fetchBrokerMetrics(*httpAddr); err == nil {
			cases[i].Metrics = &metrics
		}
		fmt.Fprintf(os.Stderr, "bench-suite: %s received=%d dropped=%d p99=%s\n", cases[i].Name, result.Received, result.Dropped, result.P99)
	}

	report := benchSuiteReport{
		GeneratedAt: time.Now().UTC(),
		Broker:      *brokerAddr,
		HTTP:        strings.TrimRight(*httpAddr, "/"),
		GoVersion:   runtime.Version(),
		GOOS:        runtime.GOOS,
		GOARCH:      runtime.GOARCH,
		Cases:       cases,
	}
	var buf bytes.Buffer
	switch *format {
	case "json":
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		must(enc.Encode(report))
	case "markdown", "md", "":
		must(writeBenchSuiteMarkdown(&buf, report))
	default:
		log.Fatalf("unknown format %q", *format)
	}
	if *out != "" {
		must(os.WriteFile(*out, buf.Bytes(), 0o644))
		return
	}
	_, _ = os.Stdout.Write(buf.Bytes())
}

func uniqueTopic(prefix string) string {
	return fmt.Sprintf("%s.%d", prefix, time.Now().UnixNano())
}

func fetchBrokerMetrics(httpAddr string) (protocol.BrokerMetrics, error) {
	var metrics protocol.BrokerMetrics
	endpoint := strings.TrimRight(httpAddr, "/") + "/api/metrics"
	resp, err := http.Get(endpoint)
	if err != nil {
		return metrics, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return metrics, fmt.Errorf("metrics request failed: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	err = json.NewDecoder(resp.Body).Decode(&metrics)
	return metrics, err
}

func writeBenchSuiteMarkdown(w io.Writer, report benchSuiteReport) error {
	if _, err := fmt.Fprintf(w, "# Hermes Benchmark Suite\n\nGenerated: `%s`\n\nBroker: `%s`  \nHTTP: `%s`  \nGo: `%s %s/%s`\n\n",
		report.GeneratedAt.Format(time.RFC3339), report.Broker, report.HTTP, report.GoVersion, report.GOOS, report.GOARCH); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "| Case | QoS | Messages | Size | Rate | Received | Dropped | Throughput | p50 | p95 | p99 | Redis avg | Accept avg |"); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"); err != nil {
		return err
	}
	for _, c := range report.Cases {
		redisAvg := "-"
		acceptAvg := "-"
		if c.Metrics != nil {
			redisAvg = formatNanos(c.Metrics.RedisAppend.AvgNanos)
			acceptAvg = formatNanos(c.Metrics.AcceptTotal.AvgNanos)
		}
		rate := "unpaced"
		if c.Rate > 0 {
			rate = fmt.Sprintf("%d/s", c.Rate)
		}
		if _, err := fmt.Fprintf(w, "| %s | %s | %d | %s | %s | %d | %d | %.2f msg/s | %s | %s | %s | %s | %s |\n",
			c.Name, c.QoS, c.Messages, humanBytes(c.Size), rate, c.Result.Received, c.Result.Dropped, c.Result.ThroughputMsgSec, c.Result.P50, c.Result.P95, c.Result.P99, redisAvg, acceptAvg); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, "\nNotes:\n\n- Reliable cases should have zero drops in a healthy local run.\n- UDP burst is expected to reveal best-effort loss under pressure.\n- Redis avg and accept avg come from broker `/api/metrics`, so they summarize broker lifetime up to each case.")
	return err
}

func humanBytes(size int) string {
	if size >= 1024 && size%1024 == 0 {
		return fmt.Sprintf("%d KiB", size/1024)
	}
	return fmt.Sprintf("%d B", size)
}

func formatNanos(ns int64) string {
	if ns <= 0 {
		return "-"
	}
	return time.Duration(ns).String()
}

type simTopicSpec struct {
	Name            string       `json:"name"`
	QoS             protocol.QoS `json:"qos"`
	PublisherNode   string       `json:"publisher_node"`
	SubscriberNodes []string     `json:"subscriber_nodes"`
	Rate            int          `json:"rate"`
	Size            int          `json:"size"`
	Purpose         string       `json:"purpose"`
}

type simDelivery struct {
	Topic   string
	SubNode string
	Seq     int
	Latency time.Duration
}

type simTopicResult struct {
	Topic           string       `json:"topic"`
	QoS             protocol.QoS `json:"qos"`
	Purpose         string       `json:"purpose"`
	PublisherNode   string       `json:"publisher_node"`
	SubscriberNodes []string     `json:"subscriber_nodes"`
	Rate            int          `json:"rate"`
	Size            int          `json:"size"`
	Sent            int          `json:"sent"`
	Expected        int          `json:"expected"`
	Received        int          `json:"received"`
	Dropped         int          `json:"dropped"`
	Throughput      float64      `json:"throughput_msg_sec"`
	P50             string       `json:"p50"`
	P95             string       `json:"p95"`
	P99             string       `json:"p99"`
	Min             string       `json:"min"`
	Max             string       `json:"max"`
}

type simReport struct {
	GeneratedAt time.Time               `json:"generated_at"`
	Scenario    string                  `json:"scenario"`
	Broker      string                  `json:"broker"`
	HTTP        string                  `json:"http"`
	Robots      int                     `json:"robots"`
	Duration    string                  `json:"duration"`
	Topics      int                     `json:"topics"`
	Publishers  int                     `json:"publishers"`
	Subscribers int                     `json:"subscribers"`
	Results     []simTopicResult        `json:"results"`
	Metrics     *protocol.BrokerMetrics `json:"metrics,omitempty"`
}

type simPayload struct {
	Seq          int     `json:"seq"`
	SentUnixNano int64   `json:"sent_unix_nano"`
	Robot        string  `json:"robot,omitempty"`
	Kind         string  `json:"kind"`
	X            float64 `json:"x,omitempty"`
	Y            float64 `json:"y,omitempty"`
	Theta        float64 `json:"theta,omitempty"`
	Battery      float64 `json:"battery,omitempty"`
	TaskID       string  `json:"task_id,omitempty"`
	Pad          string  `json:"pad,omitempty"`
}

func benchSim(args []string) {
	fs := flag.NewFlagSet("bench-sim", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	httpAddr := fs.String("http", "http://127.0.0.1:8080", "broker HTTP address")
	robots := fs.Int("robots", 8, "number of simulated warehouse robots")
	duration := fs.Duration("duration", 10*time.Second, "simulation duration")
	settle := fs.Duration("settle", time.Second, "quiet period after publishing before counting drops")
	out := fs.String("out", "", "optional output file")
	format := fs.String("format", "markdown", "output format: markdown or json")
	_ = fs.Parse(args)

	specs := warehouseSpecs(*robots)
	ctx, cancel := context.WithTimeout(context.Background(), *duration+5*time.Second)
	defer cancel()
	deliveries := make(chan simDelivery, estimateSimDeliveries(specs, *duration))

	for _, spec := range specs {
		for _, subName := range spec.SubscriberNodes {
			go func(spec simTopicSpec, subName string) {
				node := hermes.NewNode(subName, *brokerAddr)
				err := node.Subscribe(ctx, spec.Name, spec.QoS, func(msg hermes.Message) {
					var payload simPayload
					if err := json.Unmarshal(msg.Payload, &payload); err != nil {
						return
					}
					deliveries <- simDelivery{
						Topic:   spec.Name,
						SubNode: subName,
						Seq:     payload.Seq,
						Latency: time.Since(time.Unix(0, payload.SentUnixNano)),
					}
				})
				if err != nil && ctx.Err() == nil {
					log.Printf("simulation subscriber stopped topic=%s node=%s: %v", spec.Name, subName, err)
				}
			}(spec, subName)
		}
	}

	time.Sleep(500 * time.Millisecond)
	start := time.Now()
	sentByTopic := make(map[string]int, len(specs))
	var sentMu sync.Mutex
	var pubWG sync.WaitGroup
	for _, spec := range specs {
		pubWG.Add(1)
		go func(spec simTopicSpec) {
			defer pubWG.Done()
			node := hermes.NewNode(spec.PublisherNode, *brokerAddr)
			publisher, err := node.Publisher(spec.Name, spec.QoS)
			if err != nil {
				log.Printf("simulation publisher failed topic=%s: %v", spec.Name, err)
				return
			}
			defer func() { _ = publisher.Close() }()
			interval := time.Second / time.Duration(spec.Rate)
			if interval <= 0 {
				interval = time.Nanosecond
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			deadline := time.NewTimer(*duration)
			defer deadline.Stop()
			seq := 0
			for {
				select {
				case <-ticker.C:
					payload, err := makeSimPayload(spec, seq)
					if err != nil {
						log.Printf("simulation payload failed topic=%s: %v", spec.Name, err)
						continue
					}
					if err := publisher.Publish(ctx, payload); err != nil {
						log.Printf("simulation publish failed topic=%s: %v", spec.Name, err)
						continue
					}
					seq++
					sentMu.Lock()
					sentByTopic[spec.Name]++
					sentMu.Unlock()
				case <-deadline.C:
					return
				case <-ctx.Done():
					return
				}
			}
		}(spec)
	}
	pubWG.Wait()

	latencies := make(map[string][]time.Duration, len(specs))
	seen := make(map[string]struct{})
	timer := time.NewTimer(*settle)
	defer timer.Stop()
collect:
	for {
		select {
		case delivery := <-deliveries:
			key := fmt.Sprintf("%s|%s|%d", delivery.Topic, delivery.SubNode, delivery.Seq)
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				latencies[delivery.Topic] = append(latencies[delivery.Topic], delivery.Latency)
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(*settle)
		case <-timer.C:
			break collect
		case <-ctx.Done():
			break collect
		}
	}
	cancel()
	elapsed := time.Since(start)

	results := make([]simTopicResult, 0, len(specs))
	totalSubscribers := 0
	for _, spec := range specs {
		totalSubscribers += len(spec.SubscriberNodes)
		sent := sentByTopic[spec.Name]
		expected := sent * len(spec.SubscriberNodes)
		values := latencies[spec.Name]
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		result := simTopicResult{
			Topic:           spec.Name,
			QoS:             spec.QoS,
			Purpose:         spec.Purpose,
			PublisherNode:   spec.PublisherNode,
			SubscriberNodes: spec.SubscriberNodes,
			Rate:            spec.Rate,
			Size:            spec.Size,
			Sent:            sent,
			Expected:        expected,
			Received:        len(values),
			Dropped:         expected - len(values),
			Throughput:      float64(len(values)) / elapsed.Seconds(),
		}
		if len(values) > 0 {
			result.P50 = percentile(values, 50).String()
			result.P95 = percentile(values, 95).String()
			result.P99 = percentile(values, 99).String()
			result.Min = values[0].String()
			result.Max = values[len(values)-1].String()
		}
		results = append(results, result)
	}
	metrics, err := fetchBrokerMetrics(*httpAddr)
	report := simReport{
		GeneratedAt: time.Now().UTC(),
		Scenario:    "autonomous warehouse fleet",
		Broker:      *brokerAddr,
		HTTP:        strings.TrimRight(*httpAddr, "/"),
		Robots:      *robots,
		Duration:    duration.String(),
		Topics:      len(specs),
		Publishers:  len(specs),
		Subscribers: totalSubscribers,
		Results:     results,
	}
	if err == nil {
		report.Metrics = &metrics
	}

	var buf bytes.Buffer
	switch *format {
	case "json":
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		must(enc.Encode(report))
	case "markdown", "md", "":
		must(writeSimMarkdown(&buf, report))
	default:
		log.Fatalf("unknown format %q", *format)
	}
	if *out != "" {
		must(os.WriteFile(*out, buf.Bytes(), 0o644))
		return
	}
	_, _ = os.Stdout.Write(buf.Bytes())
}

func warehouseSpecs(robots int) []simTopicSpec {
	if robots <= 0 {
		robots = 1
	}
	specs := []simTopicSpec{
		{
			Name:            "/warehouse/tasks/assignments",
			QoS:             protocol.QoSReliable,
			PublisherNode:   "warehouse_task_planner",
			SubscriberNodes: robotNodeNames(robots),
			Rate:            5,
			Size:            512,
			Purpose:         "mission assignments from planner to every robot",
		},
		{
			Name:            "/warehouse/traffic/occupancy_grid",
			QoS:             protocol.QoSBestEffort,
			PublisherNode:   "traffic_map_server",
			SubscriberNodes: append(robotNodeNames(robots), "fleet_dashboard"),
			Rate:            5,
			Size:            2048,
			Purpose:         "shared local traffic map for navigation",
		},
	}
	for i := 1; i <= robots; i++ {
		robot := fmt.Sprintf("robot_%02d", i)
		specs = append(specs,
			simTopicSpec{
				Name:            fmt.Sprintf("/warehouse/%s/pose", robot),
				QoS:             protocol.QoSReliable,
				PublisherNode:   robot + "_localization",
				SubscriberNodes: []string{"traffic_controller", "fleet_dashboard"},
				Rate:            20,
				Size:            256,
				Purpose:         "robot pose for traffic control and dashboard tracking",
			},
			simTopicSpec{
				Name:            fmt.Sprintf("/warehouse/%s/lidar/scan", robot),
				QoS:             protocol.QoSBestEffort,
				PublisherNode:   robot + "_lidar",
				SubscriberNodes: []string{robot + "_obstacle_avoidance"},
				Rate:            10,
				Size:            4096,
				Purpose:         "high-volume sensor data where newest sample matters most",
			},
			simTopicSpec{
				Name:            fmt.Sprintf("/warehouse/%s/battery", robot),
				QoS:             protocol.QoSReliable,
				PublisherNode:   robot + "_power_monitor",
				SubscriberNodes: []string{"fleet_dashboard", "maintenance_monitor"},
				Rate:            2,
				Size:            160,
				Purpose:         "low-rate health telemetry that should not be lost",
			},
		)
	}
	return specs
}

func robotNodeNames(robots int) []string {
	out := make([]string, 0, robots)
	for i := 1; i <= robots; i++ {
		out = append(out, fmt.Sprintf("robot_%02d_mission_client", i))
	}
	return out
}

func estimateSimDeliveries(specs []simTopicSpec, duration time.Duration) int {
	total := 0
	seconds := int(math.Ceil(duration.Seconds()))
	for _, spec := range specs {
		total += spec.Rate * seconds * len(spec.SubscriberNodes)
	}
	if total < 1 {
		return 1
	}
	return total
}

func makeSimPayload(spec simTopicSpec, seq int) ([]byte, error) {
	robot := ""
	parts := strings.Split(spec.Name, "/")
	for _, part := range parts {
		if strings.HasPrefix(part, "robot_") {
			robot = part
			break
		}
	}
	kind := spec.Name
	payload := simPayload{
		Seq:          seq,
		SentUnixNano: time.Now().UnixNano(),
		Robot:        robot,
		Kind:         kind,
		X:            float64(seq%100) * 0.37,
		Y:            float64((seq*7)%100) * 0.29,
		Theta:        math.Mod(float64(seq)*0.11, 6.28),
		Battery:      100 - math.Mod(float64(seq)*0.03, 40),
		TaskID:       fmt.Sprintf("pick-pack-%04d", seq%500),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if spec.Size > len(raw) {
		payload.Pad = strings.Repeat("x", spec.Size-len(raw)+len(`,"pad":""`))
		raw, err = json.Marshal(payload)
	}
	return raw, err
}

func writeSimMarkdown(w io.Writer, report simReport) error {
	if _, err := fmt.Fprintf(w, "# Hermes Simulated Benchmark\n\nGenerated: `%s`\n\nScenario: **%s**  \nRobots: `%d`  \nDuration: `%s`  \nTopics: `%d`  \nPublisher nodes: `%d`  \nSubscriber sessions: `%d`  \nBroker: `%s`\n\n",
		report.GeneratedAt.Format(time.RFC3339), report.Scenario, report.Robots, report.Duration, report.Topics, report.Publishers, report.Subscribers, report.Broker); err != nil {
		return err
	}
	if report.Metrics != nil {
		if _, err := fmt.Fprintf(w, "Broker latency summary: Redis avg `%s`, log avg `%s`, accept avg `%s`.\n\n",
			formatNanos(report.Metrics.RedisAppend.AvgNanos), formatNanos(report.Metrics.LogWrite.AvgNanos), formatNanos(report.Metrics.AcceptTotal.AvgNanos)); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintln(w, "| Topic | Purpose | QoS | Pub node | Subs | Rate | Size | Sent | Expected deliveries | Received | Dropped | p50 | p95 | p99 |"); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"); err != nil {
		return err
	}
	for _, r := range report.Results {
		if _, err := fmt.Fprintf(w, "| `%s` | %s | %s | `%s` | %d | %d/s | %s | %d | %d | %d | %d | %s | %s | %s |\n",
			r.Topic, r.Purpose, r.QoS, r.PublisherNode, len(r.SubscriberNodes), r.Rate, humanBytes(r.Size), r.Sent, r.Expected, r.Received, r.Dropped, emptyDash(r.P50), emptyDash(r.P95), emptyDash(r.P99)); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, "\nThis profile models an autonomous warehouse fleet. Reliable topics represent state that must be durable or auditable. Best-effort topics represent sensor/map streams where freshness is more important than replaying every sample.")
	return err
}

func emptyDash(value string) string {
	if value == "" {
		return "-"
	}
	return value
}

func collectBenchLatencies(ctx context.Context, received <-chan time.Duration, want int, settle time.Duration) []time.Duration {
	latencies := make([]time.Duration, 0, want)
	timer := time.NewTimer(settle)
	defer timer.Stop()

	for len(latencies) < want {
		select {
		case latency := <-received:
			latencies = append(latencies, latency)
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(settle)
		case <-timer.C:
			return latencies
		case <-ctx.Done():
			return latencies
		}
	}
	return latencies
}

func percentile(values []time.Duration, p int) time.Duration {
	if len(values) == 0 {
		return 0
	}
	if p <= 0 {
		return values[0]
	}
	if p >= 100 {
		return values[len(values)-1]
	}
	rank := (p*len(values) + 99) / 100
	idx := rank - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(values) {
		idx = len(values) - 1
	}
	return values[idx]
}

func dlq(args []string) {
	fs := flag.NewFlagSet("dlq", flag.ExitOnError)
	httpAddr := fs.String("http", "http://127.0.0.1:8080", "broker HTTP address")
	topic := fs.String("topic", "", "topic name")
	_ = fs.Parse(args)

	if *topic == "" {
		log.Fatal("topic is required")
	}
	endpoint := strings.TrimRight(*httpAddr, "/") + "/api/dlq?topic=" + url.QueryEscape(*topic)
	resp, err := http.Get(endpoint)
	must(err)
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		log.Fatalf("dlq request failed: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	_, err = io.Copy(os.Stdout, resp.Body)
	must(err)
	fmt.Println()
}

func metrics(args []string) {
	fs := flag.NewFlagSet("metrics", flag.ExitOnError)
	httpAddr := fs.String("http", "http://127.0.0.1:8080", "broker HTTP address")
	output := fs.String("output", "text", "output format: text or json")
	_ = fs.Parse(args)

	metrics, err := fetchBrokerMetrics(*httpAddr)
	must(err)
	if *output == "json" {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		must(enc.Encode(metrics))
		return
	}
	fmt.Printf("uptime=%s topics=%d nodes=%d published=%d dead_letters=%d\n",
		time.Duration(metrics.UptimeNanos),
		metrics.Topics,
		metrics.Nodes,
		metrics.Published,
		metrics.DeadLetters,
	)
	fmt.Printf("schema avg=%s max=%s last=%s count=%d\n",
		formatNanos(metrics.Schema.AvgNanos),
		formatNanos(metrics.Schema.MaxNanos),
		formatNanos(metrics.Schema.LastNanos),
		metrics.Schema.Count,
	)
	fmt.Printf("redis_append avg=%s max=%s last=%s count=%d\n",
		formatNanos(metrics.RedisAppend.AvgNanos),
		formatNanos(metrics.RedisAppend.MaxNanos),
		formatNanos(metrics.RedisAppend.LastNanos),
		metrics.RedisAppend.Count,
	)
	fmt.Printf("log_write avg=%s max=%s last=%s count=%d\n",
		formatNanos(metrics.LogWrite.AvgNanos),
		formatNanos(metrics.LogWrite.MaxNanos),
		formatNanos(metrics.LogWrite.LastNanos),
		metrics.LogWrite.Count,
	)
	fmt.Printf("accept_total avg=%s max=%s last=%s count=%d\n",
		formatNanos(metrics.AcceptTotal.AvgNanos),
		formatNanos(metrics.AcceptTotal.MaxNanos),
		formatNanos(metrics.AcceptTotal.LastNanos),
		metrics.AcceptTotal.Count,
	)
}

func nodes(args []string) {
	fs := flag.NewFlagSet("nodes", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-nodes", "node name")
	output := fs.String("output", "text", "output format: text or json")
	_ = fs.Parse(args)

	node := hermes.NewNode(*nodeName, *brokerAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snapshots, err := node.Nodes(ctx)
	must(err)
	if *output == "json" {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		must(enc.Encode(snapshots))
		return
	}
	for _, n := range snapshots {
		fmt.Printf("%s alive=%t publishes=%s subscribes=%s last_seen=%s transport=%s remote=%s\n",
			n.Name,
			n.Alive,
			strings.Join(n.PublishTopics, ","),
			strings.Join(n.SubscribeTopics, ","),
			n.LastSeen.Format(time.RFC3339Nano),
			n.LastTransport,
			n.LastRemoteAddress,
		)
	}
}

func heartbeat(args []string) {
	fs := flag.NewFlagSet("heartbeat", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-heartbeat", "node name")
	interval := fs.Duration("interval", 2*time.Second, "heartbeat interval")
	once := fs.Bool("once", false, "send one heartbeat and exit")
	_ = fs.Parse(args)

	node := hermes.NewNode(*nodeName, *brokerAddr)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if *once {
		must(node.Heartbeat(ctx))
		fmt.Println("heartbeat sent")
		return
	}
	fmt.Printf("heartbeating node=%s interval=%s\n", *nodeName, interval.String())
	err := node.HeartbeatLoop(ctx, *interval)
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func schemaCmd(args []string) {
	if len(args) < 1 {
		log.Fatal("usage: hermes schema <set|get|list> [flags]")
	}
	switch args[0] {
	case "set":
		schemaSet(args[1:])
	case "get":
		schemaGet(args[1:])
	case "list":
		schemaList(args[1:])
	default:
		log.Fatal("usage: hermes schema <set|get|list> [flags]")
	}
}

func schemaSet(args []string) {
	fs := flag.NewFlagSet("schema set", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-schema", "node name")
	topic := fs.String("topic", "", "topic name")
	file := fs.String("file", "", "schema JSON file")
	_ = fs.Parse(args)

	if *topic == "" {
		log.Fatal("topic is required")
	}
	if *file == "" {
		log.Fatal("file is required")
	}
	raw, err := os.ReadFile(*file)
	must(err)
	node := hermes.NewNode(*nodeName, *brokerAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	must(node.RegisterSchema(ctx, *topic, raw))
	fmt.Printf("schema registered topic=%s\n", *topic)
}

func schemaGet(args []string) {
	fs := flag.NewFlagSet("schema get", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-schema", "node name")
	topic := fs.String("topic", "", "topic name")
	_ = fs.Parse(args)

	if *topic == "" {
		log.Fatal("topic is required")
	}
	node := hermes.NewNode(*nodeName, *brokerAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	schemas, err := node.Schemas(ctx, *topic)
	must(err)
	if len(schemas) == 0 {
		log.Fatalf("no schema registered for topic %s", *topic)
	}
	fmt.Println(string(schemas[0].Schema))
}

func schemaList(args []string) {
	fs := flag.NewFlagSet("schema list", flag.ExitOnError)
	brokerAddr := fs.String("broker", "127.0.0.1:7447", "broker address")
	nodeName := fs.String("node", "cli-schema", "node name")
	output := fs.String("output", "text", "output format: text or json")
	_ = fs.Parse(args)

	node := hermes.NewNode(*nodeName, *brokerAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	schemas, err := node.Schemas(ctx, "")
	must(err)
	if *output == "json" {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		must(enc.Encode(schemas))
		return
	}
	for _, schema := range schemas {
		fmt.Printf("%s registered_at=%s\n", schema.Topic, schema.RegisteredAt.Format(time.RFC3339Nano))
	}
}

func usage() {
	fmt.Println("usage: hermes <pub|sub|replay|topics|bench|bench-suite|bench-sim|bench-fanout|nodes|heartbeat|schema|dlq|metrics> [flags]")
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
