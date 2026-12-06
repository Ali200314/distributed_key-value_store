package gateway

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

const (
	strong   int64 = 0
	eventual int64 = 1
)

type consistency struct {
	latencyWindow  *latencyWindow
	shutdown       chan bool
	latencyUpperTH int64
	latencyLowerTH int64
	consistency    atomic.Int64
}

func NewConsistency(
	latencyWindow *latencyWindow,
	latencyUpperTH int64,
	latencyLowerTH int64,
) *consistency {
	return &consistency{
		latencyWindow:  latencyWindow,
		shutdown:       make(chan bool, 1),
		latencyUpperTH: latencyUpperTH,
		latencyLowerTH: latencyLowerTH,
	}
}

func (s *consistency) StartHeartbeat(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(3 * time.Second)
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

func (s *consistency) StopHeartbeat() {
	s.shutdown <- true
}

func (s *consistency) handleHeartBeat(ctx context.Context) {

	p99 := s.latencyWindow.PercentileMs(99.0)

	fmt.Printf("p99 latency: %d", p99)
	fmt.Println()
	cons := s.consistency.Load()

	if p99 > s.latencyUpperTH {
		if cons != eventual {
			fmt.Println("consistency changed to eventual")
			s.consistency.Store(eventual)
		}
		return
	}

	if p99 < s.latencyLowerTH {
		if cons != strong {
			fmt.Println("consistency changed to strong")
			s.consistency.Store(strong)
		}
	}
}
