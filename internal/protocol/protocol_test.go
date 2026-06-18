package protocol

import "testing"

func TestNormalizeQoS(t *testing.T) {
	cases := map[string]QoS{
		"":            QoSReliable,
		"reliable":    QoSReliable,
		"best-effort": QoSBestEffort,
		"besteffort":  QoSBestEffort,
		"udp":         QoSBestEffort,
	}
	for input, want := range cases {
		if got := NormalizeQoS(input); got != want {
			t.Fatalf("NormalizeQoS(%q) = %q, want %q", input, got, want)
		}
	}
}
