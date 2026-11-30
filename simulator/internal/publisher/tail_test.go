package publisher

import (
	"strings"
	"testing"
)

func TestTailBounded(t *testing.T) {
	var tl tail
	for i := 0; i < 80; i++ {
		tl.add(string(rune('a'+i%26)) + strings.Repeat("x", 599))
	}
	got := tl.snapshot()
	if len(got) != 50 {
		t.Fatalf("lines = %d, want 50", len(got))
	}
	for _, l := range got {
		if len(l) != 512 {
			t.Fatalf("line len %d, want 512", len(l))
		}
	}
	if got[49][0] != byte('a'+79%26) {
		t.Errorf("newest line not last: %q", got[49][:1])
	}
	if got[0][0] != byte('a'+30%26) {
		t.Errorf("oldest kept line wrong: %q", got[0][:1])
	}
}
