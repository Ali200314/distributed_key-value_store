package gateway

import (
	"context"
	"testing"
)

func TestHandleHeartBeatSwitchesToEventualWhenLatencyHigh(t *testing.T) {
	window := NewLatencyWindow()
	window.Record(1000)
	c := NewConsistency(window, 50, 10)

	c.handleHeartBeat(context.Background())

	got := c.consistency.Load()
	if got != eventual {
		t.Errorf("Expected consistency to be eventual, got: %d", got)
	}
}

func TestHandleHeartBeatSwitchesToStrongWhenLatencyLow(t *testing.T) {
	window := NewLatencyWindow()
	window.Record(5)
	c := NewConsistency(window, 50, 10)

	c.handleHeartBeat(context.Background())

	got := c.consistency.Load()
	if got != strong {
		t.Errorf("Expected consistency to be strong, got: %d", got)
	}
}

func TestNewConsistencyDefaultsToStrong(t *testing.T) {
	c := NewConsistency(NewLatencyWindow(), 50, 10)

	got := c.consistency.Load()
	if got != strong {
		t.Errorf("Expected a new consistency to default to strong, got: %d", got)
	}
}

func TestHandleHeartBeatMidRangeLatencyDoesNotChangeState(t *testing.T) {
	window := NewLatencyWindow()
	window.Record(30)
	c := NewConsistency(window, 50, 10)
	c.consistency.Store(eventual)

	c.handleHeartBeat(context.Background())

	got := c.consistency.Load()
	if got != eventual {
		t.Errorf("Expected consistency to stay eventual for mid-range latency (10 < 30 < 50), got: %d", got)
	}
}
