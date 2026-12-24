#!/usr/bin/env bash
# Writes one metric, one log line and one span over OTLP/HTTP, then reads
# each back through the Prometheus, Loki and Jaeger APIs.
#
#   ./smoke.sh                                             # standalone
#   ./smoke.sh http://localhost:14318 http://localhost:19091   # split
#
# With tokens on, set READ_TOKEN and WRITE_TOKEN. For a private CA, set
# CURL_CA_BUNDLE to its PEM file.
set -euo pipefail
OTLP=${1:-http://localhost:4318}
READ=${2:-http://localhost:9090}
now=$(date +%s%N)
trace=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
span=${trace:0:16}
write_auth=(${WRITE_TOKEN:+-H "Authorization: Bearer $WRITE_TOKEN"})
read_auth=(${READ_TOKEN:+-H "Authorization: Bearer $READ_TOKEN"})
res='"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"smoke"}}]}'
post() {
    curl -sf -o /dev/null ${write_auth[@]+"${write_auth[@]}"} -H 'Content-Type: application/json' --data "$2" "$OTLP/v1/$1" \
        || { echo "FAIL: OTLP $1 write to $OTLP"; exit 1; }
}
post metrics "{\"resourceMetrics\":[{$res,\"scopeMetrics\":[{\"metrics\":[{\"name\":\"smoke_value\",\"gauge\":{\"dataPoints\":[{\"timeUnixNano\":\"$now\",\"asDouble\":42}]}}]}]}]}"
post logs "{\"resourceLogs\":[{$res,\"scopeLogs\":[{\"logRecords\":[{\"timeUnixNano\":\"$now\",\"severityText\":\"INFO\",\"body\":{\"stringValue\":\"hello from smoke\"},\"traceId\":\"$trace\",\"spanId\":\"$span\"}]}]}]}"
post traces "{\"resourceSpans\":[{$res,\"scopeSpans\":[{\"spans\":[{\"traceId\":\"$trace\",\"spanId\":\"$span\",\"name\":\"smoke-op\",\"kind\":2,\"startTimeUnixNano\":\"$now\",\"endTimeUnixNano\":\"$((now + 5000000))\"}]}]}]}"
echo "wrote metric, log and span (trace $trace) to $OTLP"

check() {  # name, url, expected substring
    for _ in $(seq 30); do
        if curl -sfG ${read_auth[@]+"${read_auth[@]}"} "${@:4}" "$2" 2>/dev/null | grep -q "$3"; then echo "ok   $1"; return 0; fi
        sleep 1
    done
    echo "FAIL $1: '$3' not found at $2"; return 1
}
start=$(( now / 1000000000 - 300 ))
rc=0
check "metrics (Prometheus API)" "$READ/api/v1/query" '"42"' --data-urlencode 'query=smoke_value' || rc=1
check "logs (Loki API)" "$READ/loki/api/v1/query_range" 'hello from smoke' \
    --data-urlencode 'query={service_name="smoke"}' --data-urlencode "start=${start}000000000" || rc=1
check "traces (Jaeger API)" "$READ/jaeger/api/traces/$trace" 'smoke-op' || rc=1
exit $rc
