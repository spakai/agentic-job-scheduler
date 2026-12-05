#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

if ! command -v mvn >/dev/null 2>&1; then
    echo "Maven is required to build the interactive demo" >&2
    exit 1
fi
if ! command -v docker >/dev/null 2>&1; then
    echo "Docker is required for the interactive demo" >&2
    exit 1
fi

mvn -B -ntp -DskipTests package dependency:copy-dependencies \
    -DincludeScope=runtime -DoutputDirectory=target/dependency

exec java -cp "target/agentic-job-scheduler-0.1.0-SNAPSHOT.jar:target/dependency/*" \
    com.example.agenticjobscheduler.demo.InteractiveDemoMain "$PROJECT_ROOT"
