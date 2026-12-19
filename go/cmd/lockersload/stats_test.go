package main

import (
	"testing"
	"time"
)

func TestSummarizePercentiles(t *testing.T) {
	var ds []time.Duration
	for i := 1; i <= 100; i++ {
		ds = append(ds, time.Duration(i)*time.Millisecond)
	}
	s := summarize(ds)
	if s.Count != 100 || s.P50 != 50 || s.P95 != 95 || s.P99 != 99 || s.Max != 100 {
		t.Fatalf("unexpected summary %+v", s)
	}
	if got := summarize(nil); got.Count != 0 {
		t.Fatalf("empty summary %+v", got)
	}
}

func TestParseCPU(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"0:01.50":    1500 * time.Millisecond,
		"1:02:03.00": time.Hour + 2*time.Minute + 3*time.Second,
		"1-00:00:10": 24*time.Hour + 10*time.Second,
	} {
		if got := parseCPU(in); got != want {
			t.Errorf("parseCPU(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestIsTxControl(t *testing.T) {
	for q, want := range map[string]bool{"BEGIN": true, "commit": true, "SET x = 1": true, "SELECT 1": false, "INSERT INTO t": false} {
		if isTxControl(q) != want {
			t.Errorf("isTxControl(%q) != %v", q, want)
		}
	}
}
