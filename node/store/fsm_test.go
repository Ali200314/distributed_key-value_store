package store

import (
	"io"
	"strings"
	"testing"

	"github.com/hashicorp/raft"
)

func TestFsmReadMissingKeyReturnsEmptyString(t *testing.T) {
	f := NewFSM()
	got := f.Read("missing")
	if got != "" {
		t.Errorf("Expected empty string for missing key, got: %s", got)
	}
}

func TestFsmApplySetStoresValue(t *testing.T) {
	f := NewFSM()
	f.Apply(&raft.Log{Data: []byte(`{"Operation":"put","Key":"read","Value":"Testing"}`)})
	got := f.Read("read")
	if got != "Testing" {
		t.Errorf("Expected 'Testing' for key 'read', got: %s", got)
	}
}

func TestFsmApplyDeleteRemovesValue(t *testing.T) {
	f := NewFSM()
	f.Apply(&raft.Log{Data: []byte(`{"Operation":"put","Key":"read","Value":"Testing"}`)})
	f.Apply(&raft.Log{Data: []byte(`{"Operation":"delete","Key":"read"}`)})
	got := f.Read("read")
	if got != "" {
		t.Errorf("Expected empty string for deleted key 'read', got: %s", got)
	}
}

func TestFsmRestoreSetsValues(t *testing.T) {
	f := NewFSM()
	err := f.Restore(io.NopCloser(strings.NewReader(`{"read":"Testing"}`)))
	if err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	got := f.Read("read")
	if got != "Testing" {
		t.Errorf("Expected 'Testing' for key 'read', got: %s", got)
	}
}

func TestFsmRestoreWithInvalidJSONReturnsError(t *testing.T) {
	f := NewFSM()
	err := f.Restore(io.NopCloser(strings.NewReader("not json")))
	if err == nil {
		t.Errorf("Expected error for invalid JSON, got nil")
	}
}
