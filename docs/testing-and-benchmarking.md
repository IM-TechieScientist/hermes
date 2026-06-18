# Testing And Benchmarking Hermes

This document explains how to verify Hermes and records the current benchmark sweep after the transport, backpressure, node discovery, dashboard, DLQ, and schema-validation improvements.

## Test Suite

Run all tests:

```sh
GOCACHE=/home/santosh/hermes/.cache/go-build \
GOMODCACHE=/home/santosh/hermes/.cache/go-mod \
/usr/local/go/bin/go test ./...
```

Latest result:

```text
ok  	hermes/cmd/hermes
ok  	hermes/internal/broker
ok  	hermes/internal/logging
ok  	hermes/internal/protocol
ok  	hermes/internal/schema
ok  	hermes/internal/transport
```

The broker integration tests cover reliable TCP pub/sub, best-effort UDP pub/sub, Redis replay, topic snapshots, node snapshots, per-topic logs, and dashboard API smoke behavior.

## Benchmark Setup

```sh
redis-server --port 16379 --save '' --appendonly no --dir /tmp
```

Start the broker in standard benchmark mode:

```sh
GOCACHE=/home/santosh/hermes/.cache/go-build \
GOMODCACHE=/home/santosh/hermes/.cache/go-mod \
/usr/local/go/bin/go run ./cmd/hermes-broker \
  --tcp 127.0.0.1:17447 \
  --udp 127.0.0.1:17447 \
  --http 127.0.0.1:18080 \
  --redis 127.0.0.1:16379 \
  --log-dir /tmp/hermes-bench-logs \
  --subscriber-queue-size 1024 \
  --ack-timeout 2s
```

Dashboard while the broker is running:

```text
http://127.0.0.1:18080
```

## Benchmark CLI

`hermes bench` starts one subscriber, publishes benchmark payloads, measures callback latency, deduplicates by sequence number, waits for a quiet `--settle` period, then reports drops.

Useful flags:

- `--qos reliable`: TCP publish path with broker/client ACK.
- `--qos best-effort`: UDP publish path with no ACK or retry.
- `--messages`: total messages to send.
- `--size`: approximate payload size in bytes.
- `--rate`: publish rate limit in messages/sec; `0` means burst/unpaced.
- `--subscriber-delay`: artificial callback delay to test reliable backpressure.
- `--output json`: stable output for tables and scripts.

`hermes bench-suite` runs the standard benchmark matrix as one command and writes Markdown or JSON. This is the preferred command when you want repeatable before/after numbers.

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-suite \
  --broker 127.0.0.1:17447 \
  --http http://127.0.0.1:18080 \
  --format markdown \
  --out /tmp/hermes-bench-suite.md
```

`hermes bench-sim` runs a realistic autonomous-warehouse workload with multiple robots, named nodes, mixed QoS, fan-out subscribers, and realistic payload sizes.

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-sim \
  --broker 127.0.0.1:17447 \
  --http http://127.0.0.1:18080 \
  --robots 8 \
  --duration 10s \
  --format markdown \
  --out /tmp/hermes-warehouse-sim.md
```

`hermes bench-fanout` sweeps subscriber counts so you can see how routing cost changes as one topic fans out to more subscribers.

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-fanout \
  --broker 127.0.0.1:17447 \
  --qos reliable \
  --subscribers 1,2,4,8,16 \
  --messages 1000 \
  --size 256 \
  --format markdown \
  --out /tmp/hermes-fanout.md
```

`hermes metrics` reads broker-wide latency counters from `/api/metrics`.

```sh
/usr/local/go/bin/go run ./cmd/hermes metrics --http http://127.0.0.1:18080
```

Prometheus-compatible metrics are exposed at `/metrics`:

```sh
curl http://127.0.0.1:18080/metrics
```

## Current Sweep

Standard broker config:

```text
subscriber queue size = 1024
ack timeout           = 2s
Redis                 = 127.0.0.1:16379
broker                = 127.0.0.1:17447
```

| Scenario | QoS | Messages | Size | Rate | Received | Dropped | Throughput | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Reliable burst, first run | reliable | 500 | 256 B | unpaced | 500 | 0 | 4,833.88 msg/s | 206.961 us | 393.024 us | 879.375 us |
| Reliable burst, rerun | reliable | 500 | 256 B | unpaced | 500 | 0 | 6,366.69 msg/s | 176.634 us | 246.086 us | 301.110 us |
| Reliable paced | reliable | 500 | 256 B | 1,000 msg/s | 500 | 0 | 924.29 msg/s | 212.052 us | 351.024 us | 522.880 us |
| Reliable large payload | reliable | 200 | 4 KiB | unpaced | 200 | 0 | 3,946.32 msg/s | 347.929 us | 554.600 us | 842.485 us |
| Reliable with schema | reliable | 500 | 256 B | unpaced | 500 | 0 | 5,506.81 msg/s | 198.977 us | 274.831 us | 500.277 us |
| UDP burst | best-effort | 500 | 256 B | unpaced | 450 | 50 | 427.73 msg/s | 17.105 ms | 29.266 ms | 30.534 ms |
| UDP paced | best-effort | 500 | 256 B | 1,000 msg/s | 500 | 0 | 863.89 msg/s | 371.473 us | 1.773 ms | 3.045 ms |
| UDP paced higher | best-effort | 500 | 256 B | 2,000 msg/s | 500 | 0 | 1,221.34 msg/s | 237.449 us | 491.771 us | 832.616 us |
| UDP large payload paced | best-effort | 200 | 4 KiB | 500 msg/s | 200 | 0 | 498.24 msg/s | 476.492 us | 812.068 us | 1.081 ms |

## Commands Used For The Sweep

Reliable burst:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench \
  --broker 127.0.0.1:17447 \
  --topic bench.reliable.unpaced.500 \
  --qos reliable \
  --messages 500 \
  --size 256 \
  --timeout 30s \
  --settle 1s \
  --output json
```

Reliable paced:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench \
  --broker 127.0.0.1:17447 \
  --topic bench.reliable.paced1000 \
  --qos reliable \
  --messages 500 \
  --size 256 \
  --rate 1000 \
  --timeout 30s \
  --settle 1s \
  --output json
```

Reliable large payload:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench \
  --broker 127.0.0.1:17447 \
  --topic bench.reliable.4k \
  --qos reliable \
  --messages 200 \
  --size 4096 \
  --timeout 30s \
  --settle 1s \
  --output json
```

UDP burst:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench \
  --broker 127.0.0.1:17447 \
  --topic bench.udp.burst500 \
  --qos best-effort \
  --messages 500 \
  --size 256 \
  --timeout 30s \
  --settle 1s \
  --output json
```

UDP paced:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench \
  --broker 127.0.0.1:17447 \
  --topic bench.udp.paced2000 \
  --qos best-effort \
  --messages 500 \
  --size 256 \
  --rate 2000 \
  --timeout 30s \
  --settle 1s \
  --output json
```

Schema registration for the schema-enabled reliable run:

```sh
curl -X POST 'http://127.0.0.1:18080/api/schema?topic=bench.reliable.schema' \
  -H 'Content-Type: application/json' \
  --data '{"schema":{"type":"object","properties":{"seq":{"type":"integer"},"sent_unix_nano":{"type":"integer"},"pad":{"type":"string"}},"required":["seq","sent_unix_nano"]}}'
```

Schema-enabled reliable benchmark:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench \
  --broker 127.0.0.1:17447 \
  --topic bench.reliable.schema \
  --qos reliable \
  --messages 500 \
  --size 256 \
  --timeout 30s \
  --settle 1s \
  --output json
```

## Backpressure And DLQ Demo

Restart the broker with intentionally harsh reliable delivery settings:

```sh
GOCACHE=/home/santosh/hermes/.cache/go-build \
GOMODCACHE=/home/santosh/hermes/.cache/go-mod \
/usr/local/go/bin/go run ./cmd/hermes-broker \
  --tcp 127.0.0.1:17447 \
  --udp 127.0.0.1:17447 \
  --http 127.0.0.1:18080 \
  --redis 127.0.0.1:16379 \
  --log-dir /tmp/hermes-bench-logs-slow \
  --subscriber-queue-size 4 \
  --ack-timeout 100ms
```

Run a slow reliable subscriber benchmark:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench \
  --broker 127.0.0.1:17447 \
  --topic bench.slow.queue4 \
  --qos reliable \
  --messages 50 \
  --size 256 \
  --subscriber-delay 200ms \
  --timeout 15s \
  --settle 1s \
  --output json
```

Latest result:

```json
{
  "qos": "reliable",
  "sent": 50,
  "received": 5,
  "dropped": 45,
  "elapsed": "1.813561399s",
  "throughput_msg_sec": 2.75700618835238,
  "p50": "401.408334ms",
  "p95": "802.536798ms",
  "p99": "802.536798ms",
  "min": "9.399495ms",
  "max": "802.536798ms"
}
```

Broker-side topic counters afterward:

```text
bench.slow.queue4 schema=false published=50 subscribers=0 rate=5.04/s reliable_delivered=1 reliable_dropped=49 dead_letters=49 udp_forwarded=0 udp_dropped=0 queue=0/0 last=1781777495391-0
```

Important nuance: the benchmark counts a message as received when the callback starts. The broker counts reliable delivery only after the subscriber sends an ACK. With `--subscriber-delay 200ms` and `--ack-timeout 100ms`, callbacks can start while the broker still records delivery failure and appends to the DLQ.

This is a good demo because it proves Hermes does not create unbounded goroutines or silently hide slow consumers. It exposes pressure through drops, queue metrics, and DLQ entries.

## Dashboard Checks

While the broker is running, open:

```text
http://127.0.0.1:18080
```

Useful API checks:

```sh
curl http://127.0.0.1:18080/api/topics
curl http://127.0.0.1:18080/api/metrics
curl http://127.0.0.1:18080/metrics
curl http://127.0.0.1:18080/api/nodes
curl http://127.0.0.1:18080/api/schemas
curl 'http://127.0.0.1:18080/api/replay?topic=bench.reliable.unpaced.500&from=0'
```

The dashboard reads these endpoints for topic counters, node discovery, replay, schema registration, and DLQ inspection.

Topic rows show both:

- `Live/sec`: current recent-window message rate.
- `Avg/sec`: lifetime average since the topic was created in the broker.


`bench-suite`:

```text
Reliable burst received=500 dropped=0 p99=471.723us
Reliable paced 1000/s received=500 dropped=0 p99=414.194us
Reliable 4 KiB payload received=200 dropped=0 p99=857.423us
Reliable with schema received=500 dropped=0 p99=392.533us
UDP burst received=422 dropped=78 p99=30.82451ms
UDP paced 1000/s received=500 dropped=0 p99=450.393us
UDP paced 2000/s received=500 dropped=0 p99=542.156us
UDP 4 KiB paced 500/s received=200 dropped=0 p99=893.913us
```

`bench-sim --robots 2 --duration 3s`:

```text
Scenario: autonomous warehouse fleet
Topics: 8
Publisher nodes: 8
Subscriber sessions: 15
Total broker published count after suite+sim: 3766
Broker Redis append avg: 82.335us
Broker log write avg: 41.464us
Broker accept avg: 128.382us
```

The two-robot simulation delivered all expected messages in the smoke run.

## Warehouse Simulation Stress Results

```sh
redis-server --port 16380 --save '' --appendonly no --dir /tmp
```

```sh
/usr/local/go/bin/go run ./cmd/hermes-broker \
  --tcp 127.0.0.1:18447 \
  --udp 127.0.0.1:18447 \
  --http 127.0.0.1:19080 \
  --redis 127.0.0.1:16380 \
  --log-dir /tmp/hermes-warehouse-logs \
  --subscriber-queue-size 2048 \
  --ack-timeout 2s
```

`bench-sim` models an autonomous warehouse fleet:

- One shared reliable task-assignment topic fans out to every robot.
- One shared best-effort occupancy-grid topic fans out to every robot plus the fleet dashboard.
- Each robot publishes:
  - reliable pose at 20 Hz, 256 B, consumed by traffic control and dashboard
  - best-effort lidar at 10 Hz, 4 KiB, consumed by local obstacle avoidance
  - reliable battery telemetry at 2 Hz, 160 B, consumed by dashboard and maintenance
- The built-in message sizes intentionally mix small control/health payloads with larger sensor/map payloads.

Baseline command shape:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-sim \
  --broker 127.0.0.1:18447 \
  --http http://127.0.0.1:19080 \
  --robots 8 \
  --duration 10s \
  --format markdown \
  --out /tmp/hermes-warehouse-8robots.md
```

The stress ladder increased robot count beyond normal demo scale. High robot counts used shorter durations so the test stayed bounded while still creating thousands of topics, publishers, and subscriber sessions.

| Robots | Duration | Topics | Publisher nodes | Subscriber sessions | Published | Expected deliveries | Received | Dropped | Reliable received/dropped | Best-effort received/dropped |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 | 10s | 26 | 26 | 57 | 2,660 | 5,170 | 5,170 | 0 | 3,920 / 0 | 1,250 / 0 |
| 16 | 10s | 50 | 50 | 113 | 5,220 | 10,290 | 10,290 | 0 | 7,840 / 0 | 2,450 / 0 |
| 32 | 10s | 98 | 98 | 225 | 10,340 | 20,530 | 20,530 | 0 | 15,680 / 0 | 4,850 / 0 |
| 64 | 10s | 194 | 194 | 449 | 20,580 | 41,010 | 39,357 | 1,653 | 31,360 / 0 | 7,997 / 1,653 |
| 128 | 8s | 386 | 386 | 897 | 32,848 | 65,576 | 58,751 | 6,825 | 50,176 / 0 | 8,575 / 6,825 |
| 256 | 5s | 770 | 770 | 1,793 | 41,010 | 81,945 | 69,961 | 11,984 | 62,720 / 0 | 7,241 / 11,984 |
| 512 | 3s | 1,538 | 1,538 | 3,585 | 49,356 | 98,667 | 79,805 | 18,862 | 75,612 / 0 | 4,193 / 18,862 |
| 1,024 | 2s | 3,074 | 3,074 | 7,169 | 48,604 | 97,214 | 66,583 | 30,631 | 66,520 / 0 | 63 / 30,631 |
| 2,048 | 1s | 6,146 | 6,146 | 14,337 | 29,211 | 54,663 | 24,356 | 30,307 | 24,286 / 0 | 70 / 30,307 |

Shared fan-out topics show the QoS split clearly:

| Robots | Topic | QoS | Sent | Expected | Received | Dropped | p50 | p95 | p99 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 | `/warehouse/tasks/assignments` | reliable | 50 | 400 | 400 | 0 | 1.199429ms | 2.85419ms | 3.162844ms |
| 8 | `/warehouse/traffic/occupancy_grid` | best-effort | 50 | 450 | 450 | 0 | 2.398698ms | 3.849202ms | 4.604551ms |
| 32 | `/warehouse/tasks/assignments` | reliable | 50 | 1,600 | 1,600 | 0 | 2.804767ms | 5.318622ms | 6.787731ms |
| 32 | `/warehouse/traffic/occupancy_grid` | best-effort | 50 | 1,650 | 1,650 | 0 | 6.559761ms | 12.335477ms | 16.270412ms |
| 64 | `/warehouse/tasks/assignments` | reliable | 50 | 3,200 | 3,200 | 0 | 4.715161ms | 10.298263ms | 11.947092ms |
| 64 | `/warehouse/traffic/occupancy_grid` | best-effort | 50 | 3,250 | 2,925 | 325 | 13.051352ms | 18.702342ms | 24.947518ms |
| 128 | `/warehouse/tasks/assignments` | reliable | 40 | 5,120 | 5,120 | 0 | 7.819714ms | 14.732552ms | 19.686514ms |
| 128 | `/warehouse/traffic/occupancy_grid` | best-effort | 40 | 5,160 | 4,515 | 645 | 18.566826ms | 26.791777ms | 28.668527ms |
| 256 | `/warehouse/tasks/assignments` | reliable | 25 | 6,400 | 6,400 | 0 | 13.892482ms | 23.700839ms | 28.312624ms |
| 256 | `/warehouse/traffic/occupancy_grid` | best-effort | 25 | 6,425 | 4,675 | 1,750 | 29.829764ms | 43.72415ms | 48.034224ms |
| 512 | `/warehouse/tasks/assignments` | reliable | 15 | 7,680 | 7,680 | 0 | 26.483202ms | 43.840931ms | 48.196812ms |
| 512 | `/warehouse/traffic/occupancy_grid` | best-effort | 15 | 7,695 | 3,109 | 4,586 | 106.14363ms | 159.200276ms | 160.615413ms |
| 1,024 | `/warehouse/tasks/assignments` | reliable | 10 | 10,240 | 10,240 | 0 | 90.649376ms | 168.588457ms | 341.43995ms |
| 1,024 | `/warehouse/traffic/occupancy_grid` | best-effort | 10 | 10,250 | 5 | 10,245 | 349.476374ms | 2.129304083s | 2.129304083s |
| 2,048 | `/warehouse/tasks/assignments` | reliable | 3 | 6,144 | 6,144 | 0 | 223.085037ms | 868.157069ms | 896.540246ms |
| 2,048 | `/warehouse/traffic/occupancy_grid` | best-effort | 5 | 10,245 | 4 | 10,241 | 1.218826759s | 1.405360137s | 1.405360137s |

Final broker metrics after the full warehouse ladder:

```text
topics=5897 nodes=8363 published=167206 dead_letters=0
redis_append_avg=9.991653ms log_write_avg=11.668433ms accept_total_avg=24.674296ms
```

Interpretation:

- Hermes handled realistic 8, 16, and 32 robot simulations without drops.
- The first failure signal appeared at 64 robots: best-effort lidar/map traffic began dropping, while reliable topics remained lossless.
- Reliable delivery stayed lossless through the extreme 2,048-robot probe: `24,286/24,286` reliable deliveries at that point, with zero DLQ entries.
- The system degraded according to QoS: best-effort sensor/map streams dropped under pressure; reliable control/health streams slowed down but preserved delivery.
- At 512+ robots, reliable latency becomes the practical limit for control-path traffic. At 1,024 robots, task-assignment p99 reached `341.43995ms`; at 2,048 robots, it reached `896.540246ms`.
- The extreme 1,024 and 2,048 robot runs are not recommended operating points for a single localhost broker. They are stress probes showing the failure mode: latency and best-effort loss, not broker crash or reliable data loss.

## Fan-Out Stress Results

```sh
/usr/local/go/bin/go run ./cmd/hermes-broker \
  --tcp 127.0.0.1:17447 \
  --udp 127.0.0.1:17447 \
  --http 0.0.0.0:18080 \
  --redis 127.0.0.1:16379 \
  --log-dir /tmp/hermes-observability-logs
```

Prometheus scraped:

```text
http://host.docker.internal:18080/metrics
```

The main stress sweep used:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-fanout \
  --broker 127.0.0.1:17447 \
  --qos reliable \
  --subscribers 1,2,4,8,16,32,64 \
  --messages 2000 \
  --size 256 \
  --format markdown \
  --out /tmp/hermes-fanout-stress-64.md \
  --timeout 60s \
  --settle 2s
```

Results:

| Subscribers | Messages Published | Expected Deliveries | Received | Dropped | Throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,000 | 2,000 | 2,000 | 0 | 5,341.27 msg/s | 204.557 us | 289.808 us | 480.659 us |
| 2 | 2,000 | 4,000 | 4,000 | 0 | 10,110.37 msg/s | 214.136 us | 305.849 us | 639.781 us |
| 4 | 2,000 | 8,000 | 8,000 | 0 | 17,447.28 msg/s | 250.614 us | 383.635 us | 926.393 us |
| 8 | 2,000 | 16,000 | 16,000 | 0 | 27,116.49 msg/s | 321.067 us | 571.772 us | 1.000954 ms |
| 16 | 2,000 | 32,000 | 32,000 | 0 | 36,630.22 msg/s | 480.118 us | 1.003519 ms | 1.794575 ms |
| 32 | 2,000 | 64,000 | 64,000 | 0 | 55,794.66 msg/s | 678.153 us | 1.336038 ms | 2.071339 ms |
| 64 | 2,000 | 128,000 | 128,000 | 0 | 66,520.07 msg/s | 1.15763 ms | 2.492676 ms | 3.904648 ms |

Because the 64-subscriber sweep delivered every expected message, two additional stress points were tested:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-fanout \
  --broker 127.0.0.1:17447 \
  --qos reliable \
  --subscribers 128 \
  --messages 1000 \
  --size 256 \
  --format markdown \
  --out /tmp/hermes-fanout-stress-128.md \
  --timeout 90s \
  --settle 3s
```

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-fanout \
  --broker 127.0.0.1:17447 \
  --qos reliable \
  --subscribers 256 \
  --messages 500 \
  --size 256 \
  --format markdown \
  --out /tmp/hermes-fanout-stress-256.md \
  --timeout 120s \
  --settle 4s
```

Results:

| Subscribers | Messages Published | Expected Deliveries | Received | Dropped | Throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | 1,000 | 128,000 | 128,000 | 0 | 59,994.88 msg/s | 2.421571 ms | 7.004411 ms | 10.396528 ms |
| 256 | 500 | 128,000 | 128,000 | 0 | 65,616.05 msg/s | 4.830388 ms | 13.692193 ms | 19.937227 ms |

Interpretation:

- Reliable fan-out delivered every expected message through 256 subscribers in this local run.
- Tail latency scales with subscriber count, which is expected because one published message creates more reliable delivery work.
- The 64-subscriber case is the cleanest headline number: 128,000 reliable deliveries, zero drops, p99 under 4 ms.
- The 256-subscriber case is the stress edge tested here: 128,000 reliable deliveries, zero drops, p99 just under 20 ms.
- Throughput in this table is delivery throughput, not publish-call throughput. A single publish to 256 subscribers counts as 256 expected deliveries.

Useful PromQL while running fan-out:

```promql
sum(rate(hermes_topic_reliable_delivered_total[30s]))
```

```promql
sum by (topic) (hermes_topic_reliable_delivered_total)
```

```promql
sum by (topic) (hermes_topic_reliable_dropped_total)
```

```promql
hermes_accept_latency_seconds{stat="avg"}
```

## Fan-Out Stress Rerun

### 1 KiB Payload Sweep

Command:

```sh
/usr/local/go/bin/go run ./cmd/hermes bench-fanout \
  --broker 127.0.0.1:17447 \
  --qos reliable \
  --subscribers 1,2,4,8,16,32,64,128,256,512 \
  --messages 500 \
  --size 1024 \
  --format markdown \
  --out /tmp/hermes-fanout-clean-1k-512.md \
  --timeout 180s \
  --settle 5s
```

Results:

| Subscribers | Expected Deliveries | Received | Dropped | Throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 500 | 500 | 0 | 4,398.27 msg/s | 233.702 us | 460.051 us | 772.842 us |
| 2 | 1,000 | 1,000 | 0 | 9,039.75 msg/s | 243.581 us | 392.453 us | 787.429 us |
| 4 | 2,000 | 2,000 | 0 | 14,939.26 msg/s | 270.351 us | 463.396 us | 1.351357 ms |
| 8 | 4,000 | 4,000 | 0 | 23,244.90 msg/s | 366.453 us | 874.605 us | 1.354813 ms |
| 16 | 8,000 | 8,000 | 0 | 33,314.06 msg/s | 565.269 us | 1.399788 ms | 2.462649 ms |
| 32 | 16,000 | 16,000 | 0 | 42,747.73 msg/s | 867.811 us | 2.865692 ms | 4.341133 ms |
| 64 | 32,000 | 32,000 | 0 | 50,578.80 msg/s | 1.492904 ms | 4.759083 ms | 9.137616 ms |
| 128 | 64,000 | 64,000 | 0 | 55,424.51 msg/s | 2.911769 ms | 8.774700 ms | 13.834402 ms |
| 256 | 128,000 | 128,000 | 0 | 58,759.23 msg/s | 5.990553 ms | 22.009106 ms | 38.051064 ms |
| 512 | 256,000 | 256,000 | 0 | 66,929.06 msg/s | 9.093412 ms | 30.095944 ms | 48.248143 ms |

### High Fan-Out Probes

Additional probes pushed subscriber count and payload size further:

| Subscribers | Messages | Payload | Expected Deliveries | Received | Dropped | Throughput | p50 | p95 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,024 | 250 | 1 KiB | 256,000 | 256,000 | 0 | 66,787.97 msg/s | 30.602753 ms | 150.405621 ms | 227.205086 ms |
| 512 | 250 | 2 KiB | 128,000 | 128,000 | 0 | 42,924.41 msg/s | 21.287370 ms | 101.391368 ms | 171.395087 ms |
| 1,024 | 100 | 2 KiB | 102,400 | 102,400 | 0 | 47,719.47 msg/s | 78.753783 ms | 295.472161 ms | 440.282617 ms |
| 2,048 | 50 | 1 KiB | 102,400 | 102,400 | 0 | 65,032.73 msg/s | 39.621214 ms | 189.802290 ms | 253.256699 ms |
| 1,024 | 50 | 4 KiB | 51,200 | 51,200 | 0 | 31,196.55 msg/s | 67.291248 ms | 259.835285 ms | 368.015525 ms |

Final broker metrics after the clean stress run:

```text
topics=14 nodes=2049 published=5650 dead_letters=0
redis_append_avg=504.042us log_write_avg=68.649us accept_total_avg=579.847us
```

Interpretation:

- Hermes did not hit a drop/resource-failure boundary in this run.
- 512 reliable subscribers with 1 KiB payloads is still clean: 256,000/256,000 deliveries, zero drops, p99 about 48 ms.
- 1,024+ subscribers is where p99 latency becomes too high for low-latency robotics/control traffic.
- The clearest practical failure criterion from this run is latency, not reliability: `1,024 subscribers + 2 KiB payload` reached p99 about 440 ms.
- The broker still preserved reliable delivery semantics under stress, but high fan-out should be treated as a throughput/durability workload rather than a real-time control path.
