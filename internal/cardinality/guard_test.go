package cardinality

import (
	"fmt"
	"testing"
)

func TestCardinalityGuardEnforcesCapAndOverflow(t *testing.T) {
	g := NewGuard(3)
	for i := 0; i < 3; i++ {
		labels, ov := g.Sanitize("http_requests_total", map[string]string{"user_id": fmt.Sprintf("u%d", i)})
		if ov || labels["user_id"] != fmt.Sprintf("u%d", i) {
			t.Fatalf("expected series %d accepted cleanly", i)
		}
	}
	// Existing series stays allowed without overflow.
	labels, ov := g.Sanitize("http_requests_total", map[string]string{"user_id": "u1"})
	if ov || labels["user_id"] != "u1" {
		t.Fatal("existing known series should not trigger overflow")
	}
	// 4th distinct series must collapse to __overflow__.
	labels, ov = g.Sanitize("http_requests_total", map[string]string{"user_id": "u999"})
	if !ov || labels["user_id"] != OverflowLabelValue {
		t.Fatalf("expected __overflow__ rewrite, got %v ov=%v", labels, ov)
	}
	if g.OverflowTotal() != 1 {
		t.Fatalf("expected overflow count 1, got %d", g.OverflowTotal())
	}
}
