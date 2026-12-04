package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"sync/atomic"
	"time"
)

type HTTPServer struct {
	latencyWindow *latencyWindow
	httpClient    *http.Client
	nodeAddresses []string
	leaderAddress string
	consistency   *consistency
	index         atomic.Int64
}

func NewHTTPServer(latencyWindow *latencyWindow, httpClient *http.Client, consistency *consistency, nodeAddresses []string, leaderAddress string) *HTTPServer {
	return &HTTPServer{
		latencyWindow: latencyWindow,
		httpClient:    httpClient,
		nodeAddresses: nodeAddresses,
		leaderAddress: leaderAddress,
		consistency:   consistency,
	}
}

type body struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func (h *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /values/{key}", h.Read)
	mux.HandleFunc("DELETE /values", h.Delete)
	mux.HandleFunc("POST /values", h.Create)
	mux.HandleFunc("PUT /values", h.Update)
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

	addr := h.leaderAddress
	cons := h.consistency.consistency.Load()
	if cons == eventual {
		addr = h.next()
	}
	url := fmt.Sprintf("http://%s/values/%s", addr, key)
	if addr == h.leaderAddress {
		if cons == eventual {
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
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (h *HTTPServer) forwardJSON(w http.ResponseWriter, req *http.Request, method string) {
	b := &body{}
	if err := json.NewDecoder(req.Body).Decode(b); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if b.Key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	payload, err := json.Marshal(b)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	r, err := http.NewRequestWithContext(req.Context(), method, fmt.Sprintf("http://%s/values", h.leaderAddress), bytes.NewReader(payload))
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

func (h *HTTPServer) Create(w http.ResponseWriter, req *http.Request) {
	h.forwardJSON(w, req, http.MethodPost)
}

func (h *HTTPServer) Update(w http.ResponseWriter, req *http.Request) {
	h.forwardJSON(w, req, http.MethodPut)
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
	i := h.index.Add(1) - 1
	return h.nodeAddresses[i%int64(len(h.nodeAddresses))]
}
