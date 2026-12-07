package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"gateway/consistency"
	"gateway/latency"
	"io"
	"maps"
	"net/http"
	"sync/atomic"
	"time"
)

type HTTPServer struct {
	latencyWindow *latency.LatencyWindow
	httpClient    *http.Client
	nodeAddresses []string
	leaderAddress string
	consistency   *consistency.Consistency
	index         atomic.Int64
}

type value struct {
	Value string `json:"value"`
}

func NewHTTPServer(latencyWindow *latency.LatencyWindow, httpClient *http.Client, consistency *consistency.Consistency, nodeAddresses []string, leaderAddress string) *HTTPServer {
	return &HTTPServer{
		latencyWindow: latencyWindow,
		httpClient:    httpClient,
		nodeAddresses: nodeAddresses,
		leaderAddress: leaderAddress,
		consistency:   consistency,
	}
}

func (h *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /values/{key}", h.Read)
	mux.HandleFunc("DELETE /values/{key}", h.Delete)
	mux.HandleFunc("PUT /values/{key}", h.Put)
	return mux
}

func (h *HTTPServer) Read(w http.ResponseWriter, req *http.Request) {
	start := time.Now()
	defer func() {
		latencyMs := time.Since(start).Milliseconds()
		h.latencyWindow.Record(latencyMs)
	}()

	key := req.PathValue("key")
	if key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	cons := h.consistency.Consistency.Load()

	switch req.URL.Query().Get("consistency") {
	case "":
	case "strong":
		cons = consistency.Strong
	case "eventual":
		cons = consistency.Eventual
	default:
		http.Error(w, "invalid consistency parameter",
			http.StatusBadRequest)
		return
	}

	addr := h.leaderAddress
	if cons == consistency.Eventual {
		addr = h.next()
	}
	url := fmt.Sprintf("http://%s/values/%s", addr, key)
	if addr == h.leaderAddress {
		if cons == consistency.Eventual {
			url += "?consistency=eventual"
		} else {
			url += "?consistency=strong"
		}
	}
	req, err := http.NewRequestWithContext(req.Context(), http.MethodGet, url, http.NoBody)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	resp, err := h.httpClient.Do(req)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	defer resp.Body.Close()
	consStr := "strong"
	if cons == consistency.Eventual {
		consStr = "eventual"
	}
	w.Header().Set("consistency", consStr)
	w.Header().Set("node-address", addr)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (h *HTTPServer) Put(w http.ResponseWriter, req *http.Request) {
	key := req.PathValue("key")
	if key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	val := &value{}
	if err := json.NewDecoder(req.Body).Decode(val); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	payload, err := json.Marshal(val)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	r, err := http.NewRequestWithContext(req.Context(), http.MethodPut, fmt.Sprintf("http://%s/values/%s", h.leaderAddress, key), bytes.NewReader(payload))
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	r.Header.Set("Content-Type", "application/json")

	resp, err := h.httpClient.Do(r)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	maps.Copy(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (h *HTTPServer) Delete(w http.ResponseWriter, req *http.Request) {
	key := req.PathValue("key")
	if key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	r, err := http.NewRequestWithContext(req.Context(), http.MethodDelete, fmt.Sprintf("http://%s/values/%s", h.leaderAddress, key), http.NoBody)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	resp, err := h.httpClient.Do(r)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	maps.Copy(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (h *HTTPServer) next() string {
	i := h.index.Add(1)
	return h.nodeAddresses[i%int64(len(h.nodeAddresses))]
}
