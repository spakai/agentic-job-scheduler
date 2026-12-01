#!/usr/bin/env bash
set -euo pipefail

PERF_RUN_ID="${PERF_RUN_ID:-perf-20000-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
PERF_HANDLER_DELAY_MILLIS="${PERF_HANDLER_DELAY_MILLIS:-100}"
PERF_RANDOM_SEED="${PERF_RANDOM_SEED:-20000}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-1800}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-2}"
RESUME="${PERF_RESUME:-false}"

evidence_dir="docs/tasks/evidence"
producer_log="${evidence_dir}/PERF20000-producer.log"
handler_log="${evidence_dir}/PERF20000-handler.log"
pod_a_log="${evidence_dir}/PERF20000-main-pod-a.log"
pod_b_log="${evidence_dir}/PERF20000-main-pod-b.log"
worker_log="/tmp/PERF20000-workers-${$}.log"
group_offsets_file="${evidence_dir}/PERF20000-group-offsets.txt"
summary_file="${evidence_dir}/PERF20000-summary.txt"
environment_file="${evidence_dir}/PERF20000-environment.txt"

mkdir -p "$evidence_dir"

export PERF_RUN_ID PERF_HANDLER_DELAY_MILLIS PERF_RANDOM_SEED
export DEMO_RUN_ID="$PERF_RUN_ID"
export DEMO_HANDLER_DELAY_MILLIS="$PERF_HANDLER_DELAY_MILLIS"
export DEMO_RANDOM_SEED="$PERF_RANDOM_SEED"
export MAIN_WORKER_A_CONCURRENCY=1
export MAIN_WORKER_B_CONCURRENCY=1
export WORKER_MAX_RETAINED_RECORDS=20

if [[ "$RESUME" == "true" ]]; then
    if [[ ! -s "$producer_log" ]]; then
        echo "Cannot resume without $producer_log" >&2
        exit 1
    fi
    queue_drain_start_ms=$(( $(stat -c %Y "$producer_log") * 1000 ))
    run_compact=${PERF_RUN_ID#perf-20000-}
    run_compact=${run_compact%%Z-*}
    run_started_utc="${run_compact:0:4}-${run_compact:4:2}-${run_compact:6:2} "
    run_started_utc+="${run_compact:9:2}:${run_compact:11:2}:${run_compact:13:2} UTC"
    end_to_end_start_ms=$(( $(date -u -d "$run_started_utc" +%s) * 1000 ))
else
    docker compose --profile tools build
    docker compose stop main-worker-a main-worker-b
    docker compose up -d kafka

    end_to_end_start_ms=$(date +%s%3N)
    docker compose --profile tools run --rm sample-producer \
        --load-20000 --transport direct-kafka | tee "$producer_log"
    queue_drain_start_ms=$(date +%s%3N)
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
    echo "Random seed: $PERF_RANDOM_SEED"
} > "$environment_file"

if [[ "$RESUME" != "true" ]]; then
    docker compose up -d main-worker-a main-worker-b
fi

deadline=$((SECONDS + MAX_WAIT_SECONDS))
while (( SECONDS < deadline)); do
    docker compose logs --no-color main-worker-a main-worker-b > "$worker_log"
    handled=$( (grep "loadMode=success.*demoRunId=${PERF_RUN_ID}" "$worker_log" || true) |
        wc -l)
    lag_rows=$( (docker compose exec -T kafka \
        /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 \
        --describe --group job-main-v1 2>/dev/null || true) |
        awk '$1 == "job-main-v1" && $6 != "0" { count++ } END { print count+0 }')
    if (( handled >= 20000 && lag_rows == 0 )); then
        break
    fi
    sleep "$POLL_INTERVAL_SECONDS"
done

completed_ms=$(date +%s%3N)
docker compose logs --no-color main-worker-a main-worker-b > "$worker_log"
grep "loadMode=success.*demoRunId=${PERF_RUN_ID}" \
    "$worker_log" > "$handler_log" || true
docker compose logs --no-color main-worker-a |
    grep -E "Started MAIN|Adaptive limiter window|Pod load progress|SEVERE|WARNING" \
    > "$pod_a_log" || true
docker compose logs --no-color main-worker-b |
    grep -E "Started MAIN|Adaptive limiter window|Pod load progress|SEVERE|WARNING" \
    > "$pod_b_log" || true

handler_lines=$(wc -l < "$handler_log")
unique_sequences=$(sed -n 's/.*loadSequence=\([0-9]*\).*/\1/p' "$handler_log" |
    sort -n -u | wc -l)
duplicate_lines=$((handler_lines - unique_sequences))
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
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) 20,000-record Kafka performance run"
    echo "Run ID: $PERF_RUN_ID"
    echo "Initial concurrency pod A/B: ${initial_a:-missing}/${initial_b:-missing}"
    echo "Final adaptive limit pod A/B: $final_limit_a/$final_limit_b"
    echo "Retained records per pod: 20"
    echo "Accepted records: $(sed -n 's/.*Load complete accepted=\([0-9][0-9]*\).*/\1/p' "$producer_log" | tail -n 1)"
    echo "Queue drain: ${queue_drain_ms} ms"
    echo "End to end: ${end_to_end_ms} ms"
    echo "Handler log lines: $handler_lines"
    echo "Unique load sequences: $unique_sequences"
    echo "Duplicate replay lines: $duplicate_lines"
    echo "Peak active pod A/B: $peak_active_a/$peak_active_b"
    echo "Consumer-group partitions with lag: $lag_rows"
    echo "Partition counts: $partition_counts"
} > "$summary_file"

cat "$summary_file"

if [[ "$initial_a" != "1" || "$initial_b" != "1" ||
      "$unique_sequences" -ne 20000 || "$lag_rows" -ne 0 ||
      "$handler_lines" -lt 20000 ]]; then
    echo "Performance run did not meet P03 correctness gates" >&2
    exit 1
fi
