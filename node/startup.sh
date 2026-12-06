#!/bin/bash

go run ./cmd/node/main.go --id 1 --raft-addr 127.0.0.1:8081 --http-port 8071 --bootstrap  &
go run ./cmd/node/main.go --id 2 --raft-addr 127.0.0.1:8082 --http-port 8072 --leader-addr 127.0.0.1:8071  &
go run ./cmd/node/main.go --id 3 --raft-addr 127.0.0.1:8083 --http-port 8073 --leader-addr 127.0.0.1:8071  &
go run ./cmd/node/main.go --id 4 --raft-addr 127.0.0.1:8084 --http-port 8074 --leader-addr 127.0.0.1:8071  &
go run ./cmd/node/main.go --id 5 --raft-addr 127.0.0.1:8085 --http-port 8075 --leader-addr 127.0.0.1:8071  &

wait
