
#!/bin/bash

BASE_URL="http://localhost:8070"
REQUESTS=10000

for ((i=1; i<=REQUESTS; i++)); do
    KEY="benchmark-key-$i"
    VALUE="benchmark-value-$i"

    curl -s -o /dev/null -w "%{http_code}\n" \
        -X PUT "$BASE_URL/values/$KEY" \
        -H "Content-Type: application/json" \
        -d "{\"value\":\"$VALUE\"}"
done

echo "Finished writing $REQUESTS entries."
