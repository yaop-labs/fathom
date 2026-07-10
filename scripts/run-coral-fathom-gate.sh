#!/usr/bin/env bash
set -euo pipefail

GO_BIN="${GO_BIN:-/usr/local/go/bin/go}"
FATHOM_DIR="${FATHOM_DIR:-/home/dmedovich/work/yaop/fathom}"
CORAL_DIR="${CORAL_DIR:-/home/dmedovich/work/yaop/coral}"
ARTIFACT_DIR="${ARTIFACT_DIR:-/tmp/fathom-coral-gate}"
STORE_DIR="${STORE_DIR:-/tmp/fathom-coral-gate-store}"

FATHOM_ADDR="${FATHOM_ADDR:-127.0.0.1:8099}"
TRACE_ADDR="${TRACE_ADDR:-127.0.0.1:14318}"
METRIC_ADDR="${METRIC_ADDR:-127.0.0.1:14320}"
LOG_ADDR="${LOG_ADDR:-127.0.0.1:14322}"

TRACE_COUNT="${TRACE_COUNT:-2000}"
SPANS_PER_TRACE="${SPANS_PER_TRACE:-8}"
BATCH_SIZE="${BATCH_SIZE:-100}"
SEED="${SEED:-8801}"
SERVICE="${SERVICE:-checkout}"
METRIC="${METRIC:-latency_p99}"
LIMIT="${LIMIT:-10}"

rm -rf "$ARTIFACT_DIR" "$STORE_DIR"
mkdir -p "$ARTIFACT_DIR"

CONFIG="$ARTIFACT_DIR/coral-gate.yaml"
cat > "$CONFIG" <<YAML
pipeline:
  workers: 4
  queue_size: 4096

receivers:
  otlp_http:
    endpoint: "$TRACE_ADDR"

exporters:
  - type: cros
    endpoint: "http://$FATHOM_ADDR"
    timeout: 10s
    retry:
      max_attempts: 3
      initial_backoff: 50ms
      max_backoff: 500ms

metric_pipeline:
  receivers:
    otlp_http:
      endpoint: "$METRIC_ADDR"
  exporters:
    - type: cros
      endpoint: "http://$FATHOM_ADDR"
      timeout: 10s
      retry:
        max_attempts: 3
        initial_backoff: 50ms
        max_backoff: 500ms

log_pipeline:
  receivers:
    otlp_http:
      endpoint: "$LOG_ADDR"
  exporters:
    - type: cros
      endpoint: "http://$FATHOM_ADDR"
      timeout: 10s
      retry:
        max_attempts: 3
        initial_backoff: 50ms
        max_backoff: 500ms
YAML

FATHOM_LOG="$ARTIFACT_DIR/fathom.log"
CORAL_LOG="$ARTIFACT_DIR/coral.log"

cleanup() {
  if [[ -n "${CORAL_PID:-}" ]]; then kill "$CORAL_PID" 2>/dev/null || true; fi
  if [[ -n "${FATHOM_PID:-}" ]]; then kill "$FATHOM_PID" 2>/dev/null || true; fi
  wait "${CORAL_PID:-}" 2>/dev/null || true
  wait "${FATHOM_PID:-}" 2>/dev/null || true
}
trap cleanup EXIT

(cd "$FATHOM_DIR" && "$GO_BIN" run ./cmd/fathom -store "$STORE_DIR" -serve -addr "$FATHOM_ADDR" -summary=false >"$FATHOM_LOG" 2>&1) &
FATHOM_PID=$!

for _ in $(seq 1 100); do
  if curl -fsS "http://$FATHOM_ADDR/healthz" >/dev/null 2>&1; then break; fi
  sleep 0.1
done
curl -fsS "http://$FATHOM_ADDR/healthz" >/dev/null

(cd "$CORAL_DIR" && "$GO_BIN" run ./cmd/coral --config "$CONFIG" >"$CORAL_LOG" 2>&1) &
CORAL_PID=$!

for _ in $(seq 1 100); do
  if curl -fsS "http://$TRACE_ADDR/healthz" >/dev/null 2>&1; then break; fi
  sleep 0.1
done
curl -fsS "http://$TRACE_ADDR/healthz" >/dev/null

(cd "$FATHOM_DIR" && "$GO_BIN" run ./cmd/coral-replay \
  -traces "http://$TRACE_ADDR/v1/traces" \
  -metrics "http://$METRIC_ADDR/v1/metrics" \
  -logs "http://$LOG_ADDR/v1/logs" \
  -trace-count "$TRACE_COUNT" \
  -spans-per-trace "$SPANS_PER_TRACE" \
  -batch-size "$BATCH_SIZE" \
  -seed "$SEED" \
  -out "$ARTIFACT_DIR/replay-summary.json") | tee "$ARTIFACT_DIR/replay-summary.stdout.json"

python3 - "$ARTIFACT_DIR" "http://$FATHOM_ADDR/stats" <<'PY'
import json, pathlib, sys, time, urllib.request

root = pathlib.Path(sys.argv[1])
url = sys.argv[2]
replay = json.loads((root / "replay-summary.json").read_text())
expected_segments = replay["batches"] * 3
last = None
stable = 0
deadline = time.time() + 90

while time.time() < deadline:
    with urllib.request.urlopen(url, timeout=5) as resp:
        stats = json.loads(resp.read().decode())
    current = stats.get("segment_count", 0)
    if current >= expected_segments:
        break
    if current == last:
        stable += 1
    else:
        stable = 0
    last = current
    if stable >= 10:
        break
    time.sleep(0.5)
else:
    raise SystemExit(f"timed out waiting for fathom stats; wanted {expected_segments} segments")

with urllib.request.urlopen(url, timeout=5) as resp:
    stats = json.loads(resp.read().decode())
if stats.get("segment_count", 0) < expected_segments:
    raise SystemExit(f"fathom segment_count={stats.get('segment_count')} below expected {expected_segments}")
PY

curl -fsS "http://$FATHOM_ADDR/stats" > "$ARTIFACT_DIR/stats.json"
curl -fsS "http://$FATHOM_ADDR/readiness?service=$SERVICE&metric=$METRIC&limit=$LIMIT" > "$ARTIFACT_DIR/readiness.json"
curl -fsS "http://$FATHOM_ADDR/explain?service=$SERVICE&metric=$METRIC&limit=$LIMIT" > "$ARTIFACT_DIR/explain.json"
curl -fsS "http://$FATHOM_ADDR/explain-recall?service=$SERVICE&metric=$METRIC&limit=$LIMIT" > "$ARTIFACT_DIR/explain-recall.json"

python3 - "$ARTIFACT_DIR" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
stats = json.loads((root / "stats.json").read_text())
ready = json.loads((root / "readiness.json").read_text())
replay = json.loads((root / "replay-summary.json").read_text())
summary = {
    "artifact_dir": str(root),
    "replay": replay,
    "stats": stats,
    "ready_for_project": ready.get("ready_for_project"),
    "criteria": ready.get("criteria", []),
}
(root / "gate-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
if not ready.get("ready_for_project"):
    raise SystemExit(1)
PY
