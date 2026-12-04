package api

import (
	"bytes"
	"distributedkvstore/store"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hashicorp/raft"
)

type fakeStore struct {
	readVal        string
	readErr        error
	createErr      error
	deleteErr      error
	updateErr      error
	addVoterErr    error
	addresses      []string
	leaderAddr     string
	gotKey         string
	gotValue       string
	gotConsistency string
}

func (f *fakeStore) Create(key, val string) error {
	f.gotKey = key
	f.gotValue = val
	return f.createErr
}

func (f *fakeStore) Read(key string, cons string) (string, error) {
	f.gotKey = key
	f.gotConsistency = cons
	return f.readVal, f.readErr
}

func (f *fakeStore) Delete(key string) error {
	f.gotKey = key
	return f.deleteErr
}

func (f *fakeStore) Update(key, val string) error {
	f.gotKey = key
	f.gotValue = val
	return f.updateErr
}

func (f *fakeStore) NodeAddresses() []string        { return f.addresses }
func (f *fakeStore) LeaderAddress() string          { return f.leaderAddr }
func (f *fakeStore) SetRaft(r *raft.Raft)           {}
func (f *fakeStore) AddVoter(id, addr string) error { return f.addVoterErr }

func TestReadReturnsValue(t *testing.T) {
	fs := &fakeStore{readVal: "value1"}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected status 200, got: %d", rec.Code)
	}
	var got string
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got != "value1" {
		t.Errorf("Expected body %q, got %q", "value1", got)
	}
	if fs.gotKey != "key1" {
		t.Errorf("Expected store.Read called with key %q, got %q", "key1", fs.gotKey)
	}
}

func TestReadDefaultsToEventualConsistency(t *testing.T) {
	fs := &fakeStore{readVal: "value1"}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if fs.gotConsistency != store.ConsistencyEventual {
		t.Errorf("Expected default consistency %q, got %q", store.ConsistencyEventual, fs.gotConsistency)
	}
}

func TestReadHonorsConsistencyQueryParam(t *testing.T) {
	fs := &fakeStore{readVal: "value1"}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodGet, "/values/key1?consistency=strong", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if fs.gotConsistency != store.ConsistencyStrong {
		t.Errorf("Expected consistency %q, got %q", store.ConsistencyStrong, fs.gotConsistency)
	}
}

func TestReadValueNotFoundReturns404(t *testing.T) {
	fs := &fakeStore{readVal: ""}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf("Expected status 404, got: %d", rec.Code)
	}
}

func TestReadStoreErrorReturns500(t *testing.T) {
	fs := &fakeStore{readErr: errors.New("err1")}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("Expected status 500, got: %d", rec.Code)
	}
}

func TestCreateSuccessReturns204(t *testing.T) {
	fs := &fakeStore{}
	h := NewHTTPServer(fs)

	reqBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value1"})
	req := httptest.NewRequest(http.MethodPost, "/values", bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Errorf("Expected status 204, got: %d", rec.Code)
	}
	if fs.gotKey != "key1" || fs.gotValue != "value1" {
		t.Errorf("Expected store.Create called with (%q, %q), got (%q, %q)", "key1", "value1", fs.gotKey, fs.gotValue)
	}
}

func TestCreateInvalidJSONReturns400(t *testing.T) {
	fs := &fakeStore{}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodPost, "/values", bytes.NewReader([]byte("not json")))
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400, got: %d", rec.Code)
	}
}

func TestCreateStoreErrorReturns500(t *testing.T) {
	fs := &fakeStore{createErr: errors.New("err1")}
	h := NewHTTPServer(fs)

	reqBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value1"})
	req := httptest.NewRequest(http.MethodPost, "/values", bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("Expected status 500, got: %d", rec.Code)
	}
}

func TestUpdateSuccessReturns204(t *testing.T) {
	fs := &fakeStore{}
	h := NewHTTPServer(fs)

	reqBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value2"})
	req := httptest.NewRequest(http.MethodPut, "/values", bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	h.Update(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Errorf("Expected status 204, got: %d", rec.Code)
	}
	if fs.gotKey != "key1" || fs.gotValue != "value2" {
		t.Errorf("Expected store.Update called with (%q, %q), got (%q, %q)", "key1", "value2", fs.gotKey, fs.gotValue)
	}
}

func TestDeleteSuccessReturns200(t *testing.T) {
	fs := &fakeStore{}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodDelete, "/values?key=key1", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("Expected status 200, got: %d", rec.Code)
	}
	if fs.gotKey != "key1" {
		t.Errorf("Expected store.Delete called with key %q, got %q", "key1", fs.gotKey)
	}
}

func TestDeleteMissingKeyReturns400(t *testing.T) {
	fs := &fakeStore{}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodDelete, "/values", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400, got: %d", rec.Code)
	}
}

func TestGetNodesReturnsAddresses(t *testing.T) {
	fs := &fakeStore{addresses: []string{"a1", "a2"}}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodGet, "/nodes", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	var got []string
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(got) != 2 || got[0] != "a1" || got[1] != "a2" {
		t.Errorf("Expected [a1 a2], got %v", got)
	}
}

func TestGetLeaderReturnsAddress(t *testing.T) {
	fs := &fakeStore{leaderAddr: "a1"}
	h := NewHTTPServer(fs)

	req := httptest.NewRequest(http.MethodGet, "/leader", nil)
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	var got string
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got != "a1" {
		t.Errorf("Expected %q, got %q", "a1", got)
	}
}

func TestAddVoterSuccessReturns204(t *testing.T) {
	fs := &fakeStore{}
	h := NewHTTPServer(fs)

	reqBody, _ := json.Marshal(map[string]string{"id": "1", "addr": "a1"})
	req := httptest.NewRequest(http.MethodPost, "/voter", bytes.NewReader(reqBody))
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Errorf("Expected status 204, got: %d", rec.Code)
	}
}
