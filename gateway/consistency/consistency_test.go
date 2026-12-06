package consistency

import (
	"context"
	"gateway/latency"
	"testing"
)

func TestHandleHeartBeatSwitchesToEventualWhenLatencyHigh(t *testing.T) {
	window := latency.NewLatencyWindow()
	window.Record(1000)
	c := NewConsistency(window, 50, 10)

	c.handleHeartBeat(context.Background())

	got := c.Consistency.Load()
	if got != Eventual {
		t.Errorf("Expected consistency to be eventual, got: %d", got)
	}
}

func TestHandleHeartBeatSwitchesToStrongWhenLatencyLow(t *testing.T) {
	window := latency.NewLatencyWindow()
	window.Record(5)
	c := NewConsistency(window, 50, 10)

	c.handleHeartBeat(context.Background())

	got := c.Consistency.Load()
	if got != Strong {
		t.Errorf("Expected consistency to be strong, got: %d", got)
	}
}

func TestNewConsistencyDefaultsToStrong(t *testing.T) {
	c := NewConsistency(latency.NewLatencyWindow(), 50, 10)

	got := c.Consistency.Load()
	if got != Strong {
		t.Errorf("Expected a new consistency to default to strong, got: %d", got)
	}
}

func TestHandleHeartBeatMidRangeLatencyDoesNotChangeState(t *testing.T) {
	window := latency.NewLatencyWindow()
	window.Record(30)
	c := NewConsistency(window, 50, 10)
	c.Consistency.Store(Eventual)

	c.handleHeartBeat(context.Background())

	got := c.Consistency.Load()
	if got != Eventual {
		t.Errorf("Expected consistency to stay eventual for mid-range latency (10 < 30 < 50), got: %d", got)
	}
}
