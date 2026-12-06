package latency

import (
	"testing"
)

func TestLatencyWindowRecordAndPercentile(t *testing.T) {
	f := NewLatencyWindow()
	f.Record(100)
	got := f.PercentileMs(50)
	if got != 100 {
		t.Errorf("Expected 100 for 50th percentile, got: %d", got)
	}
}

func TestLatencyWindowPercentileWithNoDataReturnsZero(t *testing.T) {
	f := NewLatencyWindow()
	got := f.PercentileMs(99)
	if got != 0 {
		t.Errorf("Expected 0 for percentile with no data, got: %d", got)
	}
}

func TestLatencyWindowRecordMultipleValues(t *testing.T) {
	f := NewLatencyWindow()
	f.Record(10)
	f.Record(100)
	got := f.PercentileMs(99)
	if got != 100 {
		t.Errorf("Expected 100 for 99th percentile, got: %d", got)
	}
}

func TestLatencyWindowRecordNegativeValueReturnsError(t *testing.T) {
	f := NewLatencyWindow()
	err := f.Record(-1)
	if err == nil {
		t.Errorf("Expected error when recording a negative latency, got nil")
	}
}
