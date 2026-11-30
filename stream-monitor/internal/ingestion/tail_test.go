package ingestion

import (
	"fmt"
	"strings"
	"testing"
)

func TestTailBounded(t *testing.T) {
	var tl tail
	for i := 0; i < 60; i++ {
		tl.add(fmt.Sprintf("%02d", i) + strings.Repeat("x", 598))
	}
	got := tl.snapshot()
	if len(got) != 50 {
		t.Fatalf("%d lines, want 50", len(got))
	}
	for _, l := range got {
		if len(l) > 512 {
			t.Fatalf("line of %d bytes, want <= 512", len(l))
		}
	}
	if !strings.HasPrefix(got[0], "10") || !strings.HasPrefix(got[49], "59") {
		t.Fatalf("kept %q .. %q, want lines 10..59", got[0][:2], got[49][:2])
	}
}

func TestTailLast(t *testing.T) {
	var tl tail
	if tl.last() != "" {
		t.Fatal("empty tail must give empty last line")
	}
	tl.add("first")
	tl.add("second")
	tl.add("")
	if got := tl.last(); got != "second" {
		t.Fatalf("last = %q, want last non-empty line", got)
	}
}
