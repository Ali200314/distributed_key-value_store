package gateway

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

const (
	LeaderRead  int64 = 0
	AnyNodeRead int64 = 1
)

type consistency struct {
	latencyWindow      *Window
	shutdown           chan bool
	latencyUpperTH     int64
	stabilizationCount int
	latencyLowerTH     int64
	readMode           atomic.Int64
}

func NewConsistency(
	latencyWindow *Window,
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
				s.HandleHeartBeat(ctx)
			case <-s.shutdown:
				return
			}
		}
	}()
}

func (s *consistency) StopHeartbeat() {
	s.shutdown <- true
}

func (s *consistency) HandleHeartBeat(ctx context.Context) {

	p99 := s.latencyWindow.PercentileMs(99.0)

	fmt.Printf("p99 latency: %d", p99)
	fmt.Println()

	if p99 > s.latencyUpperTH {
		s.stabilizationCount = 0
		s.readMode.Store(AnyNodeRead)
		return
	}

	if p99 < s.latencyLowerTH {
		s.stabilizationCount++
		if s.stabilizationCount >= 8 { // e.g., 8
			s.stabilizationCount = 0
			s.readMode.Store(LeaderRead)
		}
	} else {
		s.stabilizationCount = 0
	}
}
