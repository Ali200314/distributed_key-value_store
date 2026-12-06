package api

import (
	"bytes"
	"encoding/json"
	"gateway/consistency"
	"gateway/latency"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestGatewayServer(leaderAddr string, nodeAddrs []string, cons int64) *HTTPServer {
	window := latency.NewLatencyWindow()
	c := consistency.NewConsistency(window, 500, 100)
	c.Consistency.Store(cons)
	return NewHTTPServer(window, &http.Client{}, c, nodeAddrs, leaderAddr)
}

func TestReadStrongConsistencyForwardsToLeader(t *testing.T) {
	var gotPath string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.RequestURI()
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("value1"))
	}))
	defer backend.Close()
	leaderAddr := strings.TrimPrefix(backend.URL, "http://")

	h := newTestGatewayServer(leaderAddr, nil, consistency.Strong)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	req.SetPathValue("key", "key1")
	rec := httptest.NewRecorder()
	h.Read(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected status 200, got: %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Body)
	if string(body) != "value1" {
		t.Errorf("Expected body %q, got %q", "value1", body)
	}
	if gotPath != "/values/key1?consistency=strong" {
		t.Errorf("Expected backend request %q, got %q", "/values/key1?consistency=strong", gotPath)
	}
}

func TestReadEventualConsistencyForwardsToNextNodeWithoutConsistencyParam(t *testing.T) {
	var gotPath string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.RequestURI()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()
	nodeAddr := strings.TrimPrefix(backend.URL, "http://")

	h := newTestGatewayServer("a0", []string{nodeAddr}, consistency.Eventual)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	req.SetPathValue("key", "key1")
	rec := httptest.NewRecorder()
	h.Read(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected status 200, got: %d", rec.Code)
	}
	if strings.Contains(gotPath, "consistency") {
		t.Errorf("Expected no consistency query param when routed to a follower, got %q", gotPath)
	}
}

func TestReadMissingKeyReturns400(t *testing.T) {
	h := newTestGatewayServer("a0", nil, consistency.Strong)

	req := httptest.NewRequest(http.MethodGet, "/values/", nil)
	req.SetPathValue("key", "")
	rec := httptest.NewRecorder()
	h.Read(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400, got: %d", rec.Code)
	}
}

func TestPutForwardsToLeader(t *testing.T) {
	var gotMethod string
	var gotBody []byte
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer backend.Close()
	leaderAddr := strings.TrimPrefix(backend.URL, "http://")

	h := newTestGatewayServer(leaderAddr, nil, consistency.Strong)

	reqBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value1"})
	req := httptest.NewRequest(http.MethodPut, "/values", bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	h.Put(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Errorf("Expected status 204, got: %d", rec.Code)
	}
	if gotMethod != http.MethodPut {
		t.Errorf("Expected backend to receive PUT, got %s", gotMethod)
	}
	var got body
	json.Unmarshal(gotBody, &got)
	if got.Key != "key1" || got.Value != "value1" {
		t.Errorf("Expected backend body (%q, %q), got (%q, %q)", "key1", "value1", got.Key, got.Value)
	}
}

func TestPutMissingKeyReturns400(t *testing.T) {
	h := newTestGatewayServer("a0", nil, consistency.Strong)

	reqBody, _ := json.Marshal(map[string]string{"key": "", "value": "value1"})
	req := httptest.NewRequest(http.MethodPut, "/values", bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	h.Put(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400, got: %d", rec.Code)
	}
}

func TestDeleteForwardsToLeader(t *testing.T) {
	var gotPath string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()
	leaderAddr := strings.TrimPrefix(backend.URL, "http://")

	h := newTestGatewayServer(leaderAddr, nil, consistency.Strong)

	req := httptest.NewRequest(http.MethodDelete, "/values/key1", nil)
	req.SetPathValue("key", "key1")
	rec := httptest.NewRecorder()
	h.Delete(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected status 200, got: %d", rec.Code)
	}
	if gotPath != "/values/key1" {
		t.Errorf("Expected backend path %q, got %q", "/values/key1", gotPath)
	}
}

func TestDeleteMissingKeyReturns400(t *testing.T) {
	h := newTestGatewayServer("a0", nil, consistency.Strong)

	req := httptest.NewRequest(http.MethodDelete, "/values/", nil)
	req.SetPathValue("key", "")
	rec := httptest.NewRecorder()
	h.Delete(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400, got: %d", rec.Code)
	}
}

func TestNextRoundRobinsAcrossAddresses(t *testing.T) {
	h := newTestGatewayServer("a0", []string{"a1", "a2", "a3"}, consistency.Eventual)

	got := []string{h.next(), h.next(), h.next(), h.next()}
	want := []string{"a2", "a3", "a1", "a2"}

	for i := range want {
		if got[i] != want[i] {
			t.Errorf("call %d: expected %q, got %q", i, want[i], got[i])
		}
	}
}
