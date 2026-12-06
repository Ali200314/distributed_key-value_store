package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"gateway/api"
	"gateway/consistency"
	"gateway/latency"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func buildNodeBinary(t *testing.T) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), "node")

	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/node")
	cmd.Dir = "../../node"
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building node binary failed: %v\n%s", err, out)
	}
	return binPath
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to find a free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func startTestNode(t *testing.T, binPath string) (httpAddr string) {
	t.Helper()
	httpPort := freePort(t)
	grpcPort := freePort(t)

	cmd := exec.Command(binPath,
		"-id", "1",
		"-raft-addr", fmt.Sprintf("127.0.0.1:%d", grpcPort),
		"-http-port", strconv.Itoa(httpPort),
		"-bootstrap",
	)
	cmd.Dir = t.TempDir()
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output

	if err := cmd.Start(); err != nil {
		t.Fatalf("failed to start node: %v", err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
		if t.Failed() {
			t.Logf("node output:\n%s", output.String())
		}
	})

	return fmt.Sprintf("127.0.0.1:%d", httpPort)
}

func retryUntilStatus(attempt func() int, want int, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	var last int
	for time.Now().Before(deadline) {
		last = attempt()
		if last == want {
			return last
		}
		time.Sleep(100 * time.Millisecond)
	}
	return last
}

func TestGatewayRoutesPutAndReadToRealNode(t *testing.T) {
	binPath := buildNodeBinary(t)
	nodeAddr := startTestNode(t, binPath)

	window := latency.NewLatencyWindow()
	c := consistency.NewConsistency(window, 500, 100)
	h := api.NewHTTPServer(window, &http.Client{}, c, []string{nodeAddr}, nodeAddr)

	putBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value1"})
	putStatus := retryUntilStatus(func() int {
		req := httptest.NewRequest(http.MethodPut, "/values", bytes.NewReader(putBody))
		rec := httptest.NewRecorder()
		h.Put(rec, req)
		return rec.Code
	}, http.StatusNoContent, 5*time.Second)
	if putStatus != http.StatusNoContent {
		t.Fatalf("Expected put status 204 once node became leader, got: %d", putStatus)
	}

	readReq := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	readReq.SetPathValue("key", "key1")
	readRec := httptest.NewRecorder()
	h.Read(readRec, readReq)

	if readRec.Code != http.StatusOK {
		t.Fatalf("Expected read status 200, got: %d (body: %s)", readRec.Code, readRec.Body)
	}
	var got string
	if err := json.Unmarshal(readRec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got != "value1" {
		t.Errorf("Expected value %q, got %q", "value1", got)
	}
}

func TestGatewayDeleteRemovesValueOnRealNode(t *testing.T) {
	binPath := buildNodeBinary(t)
	nodeAddr := startTestNode(t, binPath)

	window := latency.NewLatencyWindow()
	c := consistency.NewConsistency(window, 500, 100)
	h := api.NewHTTPServer(window, &http.Client{}, c, []string{nodeAddr}, nodeAddr)

	putBody, _ := json.Marshal(map[string]string{"key": "key1", "value": "value1"})
	putStatus := retryUntilStatus(func() int {
		req := httptest.NewRequest(http.MethodPut, "/values", bytes.NewReader(putBody))
		rec := httptest.NewRecorder()
		h.Put(rec, req)
		return rec.Code
	}, http.StatusNoContent, 5*time.Second)
	if putStatus != http.StatusNoContent {
		t.Fatalf("Expected put status 204 once node became leader, got: %d", putStatus)
	}

	deleteReq := httptest.NewRequest(http.MethodDelete, "/values/key1", nil)
	deleteReq.SetPathValue("key", "key1")
	deleteRec := httptest.NewRecorder()
	h.Delete(deleteRec, deleteReq)
	if deleteRec.Code != http.StatusOK {
		t.Fatalf("Expected delete status 200, got: %d", deleteRec.Code)
	}

	readReq := httptest.NewRequest(http.MethodGet, "/values/key1", nil)
	readReq.SetPathValue("key", "key1")
	readRec := httptest.NewRecorder()
	h.Read(readRec, readReq)

	if readRec.Code != http.StatusNotFound {
		t.Errorf("Expected read status 404 after delete, got: %d", readRec.Code)
	}
}
