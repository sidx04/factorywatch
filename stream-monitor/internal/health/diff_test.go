package health

import "testing"

func TestDiff(t *testing.T) {
	if d := Diff(frame(10), frame(10)); d != 0 {
		t.Errorf("identical = %v, want 0", d)
	}
	if d := Diff(frame(10), frame(20)); d != 10 {
		t.Errorf("10 vs 20 = %v, want 10", d)
	}
	if d := Diff(frame(20), frame(10)); d != 10 {
		t.Errorf("20 vs 10 = %v, want 10 (absolute)", d)
	}
	if d := Diff([]byte{0, 0, 0, 0}, []byte{4, 0, 0, 0}); d != 1 {
		t.Errorf("one pixel off by 4 of 4 = %v, want 1", d)
	}
}

func TestDiffLengthMismatchPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("want panic on length mismatch")
		}
	}()
	Diff([]byte{1, 2}, []byte{1})
}
