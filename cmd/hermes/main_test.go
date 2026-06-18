package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	values := []time.Duration{time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond, 4 * time.Millisecond}
	if got := percentile(values, 50); got != 2*time.Millisecond {
		t.Fatalf("p50 = %s", got)
	}
	if got := percentile(values, 95); got != 4*time.Millisecond {
		t.Fatalf("p95 = %s", got)
	}
}

func TestMakeBenchPayloadAtLeastRequestedSize(t *testing.T) {
	raw, err := makeBenchPayload(1, 256)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < 256 {
		t.Fatalf("payload length = %d, want at least 256", len(raw))
	}
}

func TestCollectBenchLatenciesStopsAfterSettle(t *testing.T) {
	ch := make(chan time.Duration, 2)
	ch <- time.Millisecond
	ch <- 2 * time.Millisecond

	start := time.Now()
	got := collectBenchLatencies(context.Background(), ch, 3, 10*time.Millisecond)
	if len(got) != 2 {
		t.Fatalf("latency count = %d, want 2", len(got))
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("collectBenchLatencies did not stop after settle period")
	}
}

func TestWriteBenchResultJSON(t *testing.T) {
	result := newBenchResult(2, []time.Duration{time.Millisecond, 2 * time.Millisecond}, 10*time.Millisecond, "reliable")
	var buf bytes.Buffer
	if err := writeBenchResult(&buf, result, "json"); err != nil {
		t.Fatal(err)
	}
	var decoded benchResult
	if err := json.Unmarshal(buf.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Sent != 2 || decoded.Received != 2 || decoded.P50Nanos != int64(time.Millisecond) {
		t.Fatalf("unexpected json result: %#v", decoded)
	}
}

func TestWriteBenchResultCSV(t *testing.T) {
	result := newBenchResult(1, []time.Duration{time.Millisecond}, 10*time.Millisecond, "best-effort")
	var buf bytes.Buffer
	if err := writeBenchResult(&buf, result, "csv"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "qos,sent,received") || !strings.Contains(buf.String(), "best-effort,1,1") {
		t.Fatalf("unexpected csv output: %q", buf.String())
	}
}

func TestParseFanoutCounts(t *testing.T) {
	got, err := parseFanoutCounts("1, 2,4")
	if err != nil {
		t.Fatal(err)
	}
	want := []int{1, 2, 4}
	if len(got) != len(want) {
		t.Fatalf("count length = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("count[%d] = %d, want %d", i, got[i], want[i])
		}
	}
	if _, err := parseFanoutCounts("1,0"); err == nil {
		t.Fatal("expected zero subscriber count to fail")
	}
}
