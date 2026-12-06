package api_test

import (
	"context"
	"gateway/api"
	"gateway/consistency"
	"gateway/latency"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestGatewayComponentsSwitchToEventualOnHighLatency(t *testing.T) {
	var leaderHits, followerHits int

	leaderBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaderHits++
		time.Sleep(100 * time.Millisecond) // simulate a slow leader
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("value1"))
	}))
	defer leaderBackend.Close()

	followerBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		followerHits++
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("value1"))
	}))
	defer followerBackend.Close()

	leaderAddr := strings.TrimPrefix(leaderBackend.URL, "http://")
	followerAddr := strings.TrimPrefix(followerBackend.URL, "http://")

	window := latency.NewLatencyWindow()
	c := consistency.NewConsistency(window, 50, 10) // switches to eventual above 50ms
	h := api.NewHTTPServer(window, &http.Client{}, c, []string{followerAddr}, leaderAddr)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	req.SetPathValue("key", "key1")
	rec := httptest.NewRecorder()
	h.Read(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("Expected status 200, got: %d", rec.Code)
	}
	if leaderHits != 1 {
		t.Fatalf("Expected the leader to be hit while consistency is strong, got %d hits", leaderHits)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.StartHeartbeat(ctx)
	t.Cleanup(c.StopHeartbeat)

	waitForConsistency(t, c, consistency.Eventual)

	req = httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	req.SetPathValue("key", "key1")
	rec = httptest.NewRecorder()
	h.Read(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("Expected status 200, got: %d", rec.Code)
	}
	if followerHits != 1 {
		t.Errorf("Expected the follower to be hit once consistency switched to eventual, got %d hits", followerHits)
	}
	if leaderHits != 1 {
		t.Errorf("Expected the leader to not be hit again, got %d hits", leaderHits)
	}
}

func TestGatewayComponentsSwitchBackToStrongOnLowLatency(t *testing.T) {
	var leaderHits, followerHits int

	leaderBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaderHits++
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("value1"))
	}))
	defer leaderBackend.Close()

	followerBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		followerHits++
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("value1"))
	}))
	defer followerBackend.Close()

	leaderAddr := strings.TrimPrefix(leaderBackend.URL, "http://")
	followerAddr := strings.TrimPrefix(followerBackend.URL, "http://")

	window := latency.NewLatencyWindow()
	c := consistency.NewConsistency(window, 50, 10)
	c.Consistency.Store(consistency.Eventual)

	h := api.NewHTTPServer(window, &http.Client{}, c, []string{followerAddr}, leaderAddr)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	req.SetPathValue("key", "key1")
	rec := httptest.NewRecorder()
	h.Read(rec, req)

	if followerHits != 1 {
		t.Fatalf("Expected the follower to be hit while consistency is eventual, got %d hits", followerHits)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.StartHeartbeat(ctx)
	t.Cleanup(c.StopHeartbeat)

	waitForConsistency(t, c, consistency.Strong)

	req = httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	req.SetPathValue("key", "key1")
	rec = httptest.NewRecorder()
	h.Read(rec, req)

	if leaderHits != 1 {
		t.Errorf("Expected the leader to be hit once consistency switched back to strong, got %d hits", leaderHits)
	}
}

func waitForConsistency(t *testing.T, c *consistency.Consistency, want int64) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if c.Consistency.Load() == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("consistency never reached %d within timeout", want)
}
