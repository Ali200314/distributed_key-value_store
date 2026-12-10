#!/bin/bash

NODES=(
    "http://127.0.0.1:8071"
    "http://127.0.0.1:8072"
    "http://127.0.0.1:8073"
)

while true; do
    for NODE in "${NODES[@]}"; do
        STATUS=$(curl -s -o /dev/null -w "%{http_code}" "$NODE/values/helloo")
        echo "$(date +%H:%M:%S.%N) $NODE: HTTP $STATUS"
    done

    sleep 0.1
done
