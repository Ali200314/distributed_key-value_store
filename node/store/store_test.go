package store

import (
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func newTestStore(t *testing.T) Store {
	t.Helper()

	fsm := NewFSM()

	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID("node1")
	cfg.HeartbeatTimeout = 50 * time.Millisecond
	cfg.ElectionTimeout = 50 * time.Millisecond
	cfg.LeaderLeaseTimeout = 50 * time.Millisecond
	cfg.CommitTimeout = 5 * time.Millisecond

	addr, transport := raft.NewInmemTransport(raft.ServerAddress("127.0.0.1:18082"))
	logStore := raft.NewInmemStore()
	snapshotStore := raft.NewInmemSnapshotStore()

	r, err := raft.NewRaft(cfg, fsm, logStore, logStore, snapshotStore, transport)
	if err != nil {
		t.Fatalf("unable to create raft: %v", err)
	}
	s := New(fsm, r)

	bootstrapCfg := raft.Configuration{Servers: []raft.Server{
		{ID: cfg.LocalID, Address: addr},
	}}
	if err := r.BootstrapCluster(bootstrapCfg).Error(); err != nil {
		t.Fatalf("unable to bootstrap: %v", err)
	}
	waitForLeader(t, r)

	return s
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

func TestStorePutThenRead(t *testing.T) {
	s := newTestStore(t)

	if err := s.Put("key1", "value1"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	got, err := s.Read("key1", ConsistencyStrong)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if got != "value1" {
		t.Errorf("Expected %q, got %q", "value1", got)
	}
}

func TestStoreDeleteRemovesValue(t *testing.T) {
	s := newTestStore(t)
	if err := s.Put("key1", "value1"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	if err := s.Delete("key1"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	got, err := s.Read("key1", ConsistencyStrong)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if got != "" {
		t.Errorf("Expected empty string after delete, got %q", got)
	}
}

func TestStoreNodeAddressesReturnsOwnAddress(t *testing.T) {
	s := newTestStore(t)

	addresses := s.NodeAddresses()

	if len(addresses) != 1 {
		t.Errorf("Expected 1 node address, got %d", len(addresses))
	}
}
