package integration

import (
	"bytes"
	"distributedkvstore/api"
	"distributedkvstore/store"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func newTestNode(t *testing.T) *httptest.Server {
	t.Helper()

	fsm := store.NewFSM()

	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID("node1")
	cfg.HeartbeatTimeout = 50 * time.Millisecond
	cfg.ElectionTimeout = 50 * time.Millisecond
	cfg.LeaderLeaseTimeout = 50 * time.Millisecond
	cfg.CommitTimeout = 5 * time.Millisecond

	addr, transport := raft.NewInmemTransport(raft.ServerAddress("127.0.0.1:18081"))
	logStore := raft.NewInmemStore()
	snapshotStore := raft.NewInmemSnapshotStore()

	r, err := raft.NewRaft(cfg, fsm, logStore, logStore, snapshotStore, transport)
	if err != nil {
		t.Fatalf("unable to create raft: %v", err)
	}
	s := store.New(fsm, r)

	bootstrapCfg := raft.Configuration{Servers: []raft.Server{
		{ID: cfg.LocalID, Address: addr},
	}}
	if err := r.BootstrapCluster(bootstrapCfg).Error(); err != nil {
		t.Fatalf("unable to bootstrap: %v", err)
	}
	waitForLeader(t, r)

	serv := api.NewHTTPServer(s)
	ts := httptest.NewServer(serv.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func waitForLeader(t *testing.T, r *raft.Raft) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if r.State() == raft.Leader {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("raft never became leader")
}

func TestCreateThenReadReturnsValue(t *testing.T) {
	ts := newTestNode(t)

	createBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value1"})
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/values", bytes.NewReader(createBody))
	resp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("create request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("Expected create status 204, got: %d", resp.StatusCode)
	}

	resp, err = http.Get(ts.URL + "/values/key1?consistency=strong")
	if err != nil {
		t.Fatalf("read request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Expected read status 200, got: %d", resp.StatusCode)
	}
	var got string
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got != "value1" {
		t.Errorf("Expected value %q, got %q", "value1", got)
	}
}

func TestDeleteRemovesValue(t *testing.T) {
	ts := newTestNode(t)

	createBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value1"})
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/values", bytes.NewReader(createBody))
	resp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("create request failed: %v", err)
	}
	resp.Body.Close()

	req, _ := http.NewRequest(http.MethodDelete, ts.URL+"/values?key=key1", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("delete request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Expected delete status 200, got: %d", resp.StatusCode)
	}

	resp, err = http.Get(ts.URL + "/values/key1?consistency=strong")
	if err != nil {
		t.Fatalf("read request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("Expected read status 404 after delete, got: %d", resp.StatusCode)
	}
}

func TestReadMissingKeyReturns404(t *testing.T) {
	ts := newTestNode(t)

	resp, err := http.Get(ts.URL + "/values/missing?consistency=strong")
	if err != nil {
		t.Fatalf("read request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("Expected status 404, got: %d", resp.StatusCode)
	}
}
