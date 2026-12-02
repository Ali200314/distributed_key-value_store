package main

import (
	"bytes"
	"context"
	"distributedkvstore/api"
	"distributedkvstore/consistency"
	"distributedkvstore/store"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	grpcTrans "github.com/Jille/raft-grpc-transport"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	flags := parseFlags()
	notifyCh := make(chan bool, 1)
	cfg := raft.DefaultConfig()
	cfg.NotifyCh = notifyCh
	//cfg.LogOutput = io.Discard
	cfg.LocalID = raft.ServerID(fmt.Sprint(flags.id))

	dataDir := filepath.Join("tmp", fmt.Sprintf("data-%d", flags.id))
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		log.Fatalf("unable to create data directory: %v", err)
	}

	snapshots, err := raft.NewFileSnapshotStore(dataDir, 3, os.Stderr)
	if err != nil {
		log.Fatal("unable to create snapshot")
	}

	logStore, err := raftboltdb.NewBoltStore(filepath.Join(dataDir, "raft.db"))
	if err != nil {
		log.Fatalf("unable to create bolt store: %v", err)
	}
	defer logStore.Close()
	latencyWindow := consistency.NewLatencyWindow()
	fsm := store.NewFSM()
	inflightCounter := &consistency.InflightCounter{}
	s := store.New(fsm)
	c := consistency.New(latencyWindow, flags.latencyTH, int64(flags.inflightTH), 500, 2, inflightCounter, s, flags.id)
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(s.SetConsistencyInterceptor),
	}
	grpcServ := grpc.NewServer(grpc.UnaryInterceptor(s.HandleConsistencyInterceptor))
	tm := grpcTrans.New(raft.ServerAddress(fmt.Sprintf("127.0.0.1:%d", flags.grpcPort)), dialOpts)
	tm.Register(grpcServ)
	defer tm.Close()
	go func() {
		for isLeader := range notifyCh {
			if isLeader {
				c.StartHeartbeat(context.Background())
			}
		}
	}()
	go func() {
		lis, err := net.Listen("tcp", fmt.Sprintf(":%d", flags.grpcPort))
		if err != nil {
			log.Fatalf("failed to listen: %v", err)
		}
		err = grpcServ.Serve(lis)
		if err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()
	hasState, err := raft.HasExistingState(logStore, logStore, snapshots)
	if err != nil {
		log.Fatalf("unable to check for existing raft state: %v", err)
	}

	r, err := raft.NewRaft(
		cfg,
		fsm,
		logStore,
		logStore,
		snapshots,
		tm.Transport(),
	)
	s.SetRaft(r)
	if err != nil {
		log.Fatalf("unable to create raft node: %v", err)
	}
	if !hasState && flags.bootstrap {
		bootstrapCfg := raft.Configuration{Servers: []raft.Server{
			{ID: cfg.LocalID, Address: raft.ServerAddress(fmt.Sprintf("127.0.0.1:%d", flags.grpcPort))},
		}}
		if err := r.BootstrapCluster(bootstrapCfg).Error(); err != nil {
			panic(err)
		}
	}
	if !hasState && flags.leaderAddr != "" {
		payload, err := json.Marshal(map[string]string{
			"id":   strconv.Itoa(flags.id),
			"addr": fmt.Sprintf("127.0.0.1:%d", flags.grpcPort),
		})
		if err != nil {
			panic(err)
		}
		client := &http.Client{}
		req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("%s/voter", flags.leaderAddr), bytes.NewReader(payload))
		if err != nil {
			panic(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			panic(err)
		}
		defer resp.Body.Close()
	}
	serv := api.NewHTTPServer(s, latencyWindow, inflightCounter)
	if err := http.ListenAndServe(fmt.Sprintf(":%d", flags.httpPort), serv.Handler()); err != nil {
		log.Fatal("unable to start server")
	}
}

func parseFlags() flags {
	id := flag.Int("id", 0, "Node ID")
	grpcPort := flag.Int("grpc-port", 0, "GRPC listening port")
	httpPort := flag.Int("http-port", 0, "HTTP listening port")
	latencyThreshold := flag.Int64("latency-threshold", 1000, "p99 latency read threshold in ms")
	inflightThreshold := flag.Float64("cpu-usage-threshold", 2, "cpu usage threshold in percent")
	leaderAddr := flag.String("leader-address", "", "leader address")
	bootstrap := flag.Bool("bootstrap", false, "bootstrap")
	flag.Parse()

	if *id == 0 {
		log.Fatal("No id specified")
	}
	if *grpcPort == 0 {
		log.Fatal("No GRPC port specified")
	}
	if *httpPort == 0 {
		log.Fatal("No HTTP port specified")
	}
	return flags{
		id:         *id,
		grpcPort:   *grpcPort,
		httpPort:   *httpPort,
		latencyTH:  *latencyThreshold,
		inflightTH: *inflightThreshold,
		leaderAddr: *leaderAddr,
		bootstrap:  *bootstrap,
	}
}

func serverAddressByID(cfg raft.Configuration, id int) (raft.ServerAddress, error) {
	targetID := raft.ServerID(strconv.Itoa(id))
	for _, srv := range cfg.Servers {
		if srv.ID == targetID {
			return srv.Address, nil
		}
	}
	return "", fmt.Errorf("server ID %q not found in configuration", targetID)
}

type flags struct {
	id         int
	grpcPort   int
	httpPort   int
	latencyTH  int64
	inflightTH float64
	leaderAddr string
	bootstrap  bool
}
