package main

import (
	"context"
	"gateway/api"
	"gateway/consistency"
	"gateway/latency"
	"log"
	"net/http"
)

func main() {
	latencyWindow := latency.NewLatencyWindow()
	c := consistency.NewConsistency(latencyWindow, 100, 50)
	c.StartHeartbeat(context.Background())
	httpClient := &http.Client{}
	serv := api.NewHTTPServer(
		latencyWindow,
		httpClient,
		c,
		[]string{"127.0.0.1:8071", "127.0.0.1:8072", "127.0.0.1:8073"},
		"127.0.0.1:8071",
	)
	if err := http.ListenAndServe(":8070", serv.Handler()); err != nil {
		log.Fatal("unable to start gateway")
	}
}
