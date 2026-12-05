#!/usr/bin/env bash
set -euo pipefail

PERF_RUN_ID="${PERF_RUN_ID:-perf-20000-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
PERF_HANDLER_DELAY_MILLIS="${PERF_HANDLER_DELAY_MILLIS:-100}"
PERF_RANDOM_SEED="${PERF_RANDOM_SEED:-20000}"
PERF_HTTP_TPS="${PERF_HTTP_TPS:-50}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-1800}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-2}"
RESUME="${PERF_RESUME:-false}"

evidence_dir="docs/tasks/evidence"
producer_log="${evidence_dir}/PERF20000-producer.log"
http_producer_log="${evidence_dir}/PERF20000-http-producer.log"
handler_log="${evidence_dir}/PERF20000-handler.log"
direct_handler_log="${evidence_dir}/PERF20000-direct-handler.log"
http_handler_log="${evidence_dir}/PERF20000-http-handler.log"
pod_a_log="${evidence_dir}/PERF20000-main-pod-a.log"
pod_b_log="${evidence_dir}/PERF20000-main-pod-b.log"
worker_log="/tmp/PERF20000-workers-${$}.log"
group_offsets_file="${evidence_dir}/PERF20000-group-offsets.txt"
summary_file="${evidence_dir}/PERF20000-summary.txt"
environment_file="${evidence_dir}/PERF20000-environment.txt"

mkdir -p "$evidence_dir"

export PERF_RUN_ID PERF_HANDLER_DELAY_MILLIS PERF_RANDOM_SEED
export DEMO_RUN_ID="${PERF_RUN_ID}-direct"
export DEMO_HANDLER_DELAY_MILLIS="$PERF_HANDLER_DELAY_MILLIS"
export DEMO_RANDOM_SEED="$PERF_RANDOM_SEED"
export MAIN_WORKER_CONCURRENCY=1
export WORKER_MAX_RETAINED_RECORDS=20
if [[ ! "$PERF_HTTP_TPS" =~ ^[0-9]+$ ]] ||
        (( PERF_HTTP_TPS < 1 || PERF_HTTP_TPS > 200 )); then
    echo "PERF_HTTP_TPS must be between 1 and 200" >&2
    exit 2
fi

if [[ "$RESUME" == "true" ]]; then
    if [[ ! -s "$producer_log" ]]; then
        echo "Cannot resume without $producer_log" >&2
        exit 1
    fi
    if [[ ! -s "$http_producer_log" ]]; then
        echo "Cannot resume without $http_producer_log" >&2
        exit 1
    fi
    if [[ ! "${PERF_QUEUE_DRAIN_START_MS:-}" =~ ^[0-9]+$ ||
          ! "${PERF_END_TO_END_START_MS:-}" =~ ^[0-9]+$ ]]; then
        echo "Resume requires PERF_QUEUE_DRAIN_START_MS and PERF_END_TO_END_START_MS" >&2
        exit 1
    fi
    queue_drain_start_ms="$PERF_QUEUE_DRAIN_START_MS"
    end_to_end_start_ms="$PERF_END_TO_END_START_MS"
else
    docker compose --profile tools build
    docker compose stop main-worker
    docker compose up -d kafka

    end_to_end_start_ms=$(date +%s%3N)
    docker compose --profile tools run --rm sample-producer \
        --load-20000 --transport direct-kafka | tee "$producer_log"
    direct_admission_ms=$(( $(date +%s%3N) - end_to_end_start_ms ))

    docker compose up -d http-api
    readiness_deadline=$((SECONDS + 60))
    until curl --fail --silent --show-error \
        "http://127.0.0.1:8080/health/ready" >/dev/null; do
        if (( SECONDS >= readiness_deadline )); then
            echo "HTTP admission API did not become ready within 60 seconds" >&2
            docker compose logs http-api >&2
            exit 1
        fi
        sleep 1
    done

    queue_drain_start_ms=$(date +%s%3N)
    docker compose up -d --scale main-worker=2 main-worker

    docker compose --profile tools run --rm \
        -e DEMO_RUN_ID="${PERF_RUN_ID}-http" \
        sample-producer --load-20000 --transport http \
        --http-tps "$PERF_HTTP_TPS" | tee "$http_producer_log"
    http_admission_ms=$(sed -n \
        's/.*HTTP load complete.*elapsedMillis=\([0-9][0-9]*\).*/\1/p' \
        "$http_producer_log" | tail -n 1)
    if [[ ! "$http_admission_ms" =~ ^[0-9]+$ ]]; then
        echo "Cannot determine HTTP admission duration from $http_producer_log" >&2
        exit 1
    fi
fi

{
    echo "Run ID: $PERF_RUN_ID"
    echo "Started UTC: $(date -u -d "@$((end_to_end_start_ms / 1000))" \
        +%Y-%m-%dT%H:%M:%SZ)"
    echo "Commit: $(git rev-parse HEAD)"
    echo "Dirty worktree: $(git status --porcelain | wc -l) entries"
    echo "Docker client: $(docker version --format '{{.Client.Version}}')"
    echo "Docker server: $(docker version --format '{{.Server.Version}}')"
    echo "CPU: $(uname -m), $(nproc) logical processors"
    echo "Memory: $(free -h | awk '/^Mem:/ {print $2}')"
    echo "OS: $(uname -srmo)"
    echo "Kafka image: apache/kafka:3.8.0"
    echo "Main workers: 2"
    echo "Initial concurrency per worker: 1"
    echo "Retained records per worker: 20"
    echo "Handler delay: ${PERF_HANDLER_DELAY_MILLIS} ms"
    echo "Kafka records: 20000"
    echo "HTTP records after Kafka preload: 20000"
    echo "HTTP target TPS: $PERF_HTTP_TPS"
    echo "Direct admission: ${direct_admission_ms:-missing from resumed run} ms"
    echo "HTTP admission: ${http_admission_ms:-missing from resumed run} ms"
    echo "Random seed: $PERF_RANDOM_SEED"
} > "$environment_file"

deadline=$((SECONDS + MAX_WAIT_SECONDS))
while (( SECONDS < deadline)); do
    docker compose logs --no-color main-worker > "$worker_log"
    handled=$( (grep "loadMode=success.*demoRunId=${PERF_RUN_ID}-" "$worker_log" || true) |
        wc -l)
    lag_rows=$( (docker compose exec -T kafka \
        /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 \
        --describe --group job-main-v1 2>/dev/null || true) |
        awk '$1 == "job-main-v1" && $6 != "0" { count++ } END { print count+0 }')
    if (( handled >= 40000 && lag_rows == 0 )); then
        break
    fi
    sleep "$POLL_INTERVAL_SECONDS"
done

completed_ms=$(date +%s%3N)
docker compose logs --no-color main-worker > "$worker_log"
grep "loadMode=success.*demoRunId=${PERF_RUN_ID}-" \
    "$worker_log" > "$handler_log" || true
grep "loadMode=success.*demoRunId=${PERF_RUN_ID}-direct" \
    "$worker_log" > "$direct_handler_log" || true
grep "loadMode=success.*demoRunId=${PERF_RUN_ID}-http" \
    "$worker_log" > "$http_handler_log" || true
mapfile -t worker_containers < <(docker compose ps -q main-worker)
if (( ${#worker_containers[@]} != 2 )); then
    echo "Expected 2 main worker containers, found ${#worker_containers[@]}" >&2
    exit 1
fi
docker logs "${worker_containers[0]}" 2>&1 |
    grep -E "Started MAIN|Adaptive limiter window|Pod load progress|SEVERE|WARNING" \
    > "$pod_a_log" || true
docker logs "${worker_containers[1]}" 2>&1 |
    grep -E "Started MAIN|Adaptive limiter window|Pod load progress|SEVERE|WARNING" \
    > "$pod_b_log" || true

handler_lines=$(wc -l < "$handler_log")
unique_sequences=$(sed -n 's/.*loadSequence=\([0-9]*\).*/\1/p' "$handler_log" |
    sort -n -u | wc -l)
direct_unique=$(sed -n 's/.*loadSequence=\([0-9]*\).*/\1/p' "$direct_handler_log" |
    sort -n -u | wc -l)
http_unique=$(sed -n 's/.*loadSequence=\([0-9]*\).*/\1/p' "$http_handler_log" |
    sort -n -u | wc -l)
duplicate_lines=$((handler_lines - direct_unique - http_unique))
peak_active_a=$(sed -n 's/.*peakActive=\([0-9]*\).*/\1/p' "$pod_a_log" |
    sort -n | tail -n 1)
peak_active_b=$(sed -n 's/.*peakActive=\([0-9]*\).*/\1/p' "$pod_b_log" |
    sort -n | tail -n 1)
peak_active_a=${peak_active_a:-0}
peak_active_b=${peak_active_b:-0}
initial_a=$(sed -n 's/.*Started MAIN worker.*concurrency=\([0-9][0-9]*\).*/\1/p' \
    "$pod_a_log" | tail -n 1)
initial_b=$(sed -n 's/.*Started MAIN worker.*concurrency=\([0-9][0-9]*\).*/\1/p' \
    "$pod_b_log" | tail -n 1)
final_limit_a=$(sed -n 's/.*Adaptive limiter window.*limitAfter=\([0-9][0-9]*\).*/\1/p' \
    "$pod_a_log" | tail -n 1)
final_limit_b=$(sed -n 's/.*Adaptive limiter window.*limitAfter=\([0-9][0-9]*\).*/\1/p' \
    "$pod_b_log" | tail -n 1)
final_limit_a=${final_limit_a:-1}
final_limit_b=${final_limit_b:-1}

docker compose exec -T kafka \
    /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group job-main-v1 > "$group_offsets_file"
lag_rows=$(awk '$1 == "job-main-v1" && $6 != "0" { count++ } END { print count+0 }' \
    "$group_offsets_file")
queue_drain_ms=$((completed_ms - queue_drain_start_ms))
end_to_end_ms=$((completed_ms - end_to_end_start_ms))

partition_counts=$(sed -n \
    's/.*loadSequence=\([0-9]*\).*partition=\([0-9]*\).*offset=.*/\1 \2/p' \
    "$handler_log" |
    awk '!seen[$1 FS $2]++ {count[$2]++} END {for(i=0;i<12;i++) print i,count[i]+0}' |
    awk '{print $2 " P"$1}' |
    paste -sd ',' -)

{
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) 20,000 Kafka + 20,000 HTTP performance run"
    echo "Run ID: $PERF_RUN_ID"
    echo "Initial concurrency pod A/B: ${initial_a:-missing}/${initial_b:-missing}"
    echo "Final adaptive limit pod A/B: $final_limit_a/$final_limit_b"
    echo "Retained records per pod: 20"
    echo "Accepted records: $(sed -n 's/.*Load complete accepted=\([0-9][0-9]*\).*/\1/p' "$producer_log" | tail -n 1)"
    echo "HTTP accepted records: $(sed -n 's/.*HTTP load complete.* accepted=\([0-9][0-9]*\).*/\1/p' "$http_producer_log" | tail -n 1)"
    echo "Direct admission: ${direct_admission_ms:-missing from resumed run} ms"
    echo "HTTP admission: ${http_admission_ms:-missing from resumed run} ms"
    echo "HTTP target TPS: $PERF_HTTP_TPS"
    echo "HTTP achieved TPS: $(sed -n 's/.*achievedTps=\([0-9.]*\).*/\1/p' "$http_producer_log" | tail -n 1)"
    echo "HTTP p50/p95/p99 ack ms: $(sed -n 's/.*ackP50Millis=\([0-9]*\).*ackP95Millis=\([0-9]*\).*ackP99Millis=\([0-9]*\).*/\1\/\2\/\3/p' "$http_producer_log" | tail -n 1)"
    echo "HTTP outcomes: $(sed -n 's/.*outcomes=\(.*\) ackP50Millis=.*/\1/p' "$http_producer_log" | tail -n 1)"
    echo "Queue drain: ${queue_drain_ms} ms"
    echo "End to end: ${end_to_end_ms} ms"
    echo "Handler log lines: $handler_lines"
    echo "Unique load sequences: $unique_sequences"
    echo "Direct/HTTP unique sequences: $direct_unique/$http_unique"
    echo "Duplicate replay lines: $duplicate_lines"
    echo "Peak active pod A/B: $peak_active_a/$peak_active_b"
    echo "Consumer-group partitions with lag: $lag_rows"
    echo "Partition counts: $partition_counts"
} > "$summary_file"

cat "$summary_file"

if [[ "$initial_a" != "1" || "$initial_b" != "1" ||
      "$direct_unique" -ne 20000 || "$http_unique" -ne 20000 ||
      "$lag_rows" -ne 0 || "$handler_lines" -lt 40000 ]]; then
    echo "Performance run did not meet P03 correctness gates" >&2
    exit 1
fi
