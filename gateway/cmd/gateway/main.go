package main

import (
	"context"
	"gateway"
	"log"
	"net/http"
)

func main() {
	latencyWindow := gateway.NewLatencyWindow()
	c := gateway.NewConsistency(latencyWindow, 200, 100)
	c.StartHeartbeat(context.Background())
	httpClient := &http.Client{}
	serv := gateway.NewHTTPServer(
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
