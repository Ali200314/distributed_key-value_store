package consistency

import (
	"context"
	"fmt"
	"gateway/latency"
	"sync/atomic"
	"time"
)

const (
	Strong   int64 = 0
	Eventual int64 = 1
)

type Consistency struct {
	latencyWindow  *latency.LatencyWindow
	shutdown       chan bool
	latencyUpperTH int64
	latencyLowerTH int64
	Consistency    atomic.Int64
}

func NewConsistency(
	latencyWindow *latency.LatencyWindow,
	latencyUpperTH int64,
	latencyLowerTH int64,
) *Consistency {
	return &Consistency{
		latencyWindow:  latencyWindow,
		shutdown:       make(chan bool, 1),
		latencyUpperTH: latencyUpperTH,
		latencyLowerTH: latencyLowerTH,
	}
}

func (s *Consistency) StartHeartbeat(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				s.handleHeartBeat(ctx)
			case <-s.shutdown:
				return
			}
		}
	}()
}

func (s *Consistency) StopHeartbeat() {
	s.shutdown <- true
}

func (s *Consistency) handleHeartBeat(ctx context.Context) {

	p99 := s.latencyWindow.PercentileMs(99.0)

	fmt.Printf("p99 latency: %d", p99)
	fmt.Println()
	cons := s.Consistency.Load()

	if p99 > s.latencyUpperTH {
		if cons != Eventual {
			fmt.Println("consistency changed to eventual")
			s.Consistency.Store(Eventual)
		}
		return
	}

	if p99 < s.latencyLowerTH {
		if cons != Strong {
			fmt.Println("consistency changed to strong")
			s.Consistency.Store(Strong)
		}
	}
}
