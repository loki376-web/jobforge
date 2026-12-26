#!/usr/bin/env bash
set -euo pipefail

EXPECTED_COUNT="${1:-}"
QUEUE_NAME="${QUEUE_NAME:-benchmark}"
BASE_URL="${BASE_URL:-http://localhost:8081}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-180}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-2}"

if [[ -z "$EXPECTED_COUNT" || ! "$EXPECTED_COUNT" =~ ^[0-9]+$ ]]; then
  echo "Usage: $0 <EXPECTED_JOBS_ENQUEUED>" >&2
  echo "Optional env vars: BASE_URL (default: http://localhost:8081), QUEUE_NAME (default: benchmark), MAX_WAIT_SECONDS (default: 180)" >&2
  exit 2
fi

echo "Waiting for queue='${QUEUE_NAME}' to drain ${EXPECTED_COUNT} jobs via ${BASE_URL}/api/v1/metrics/queues ..."

start_ts="$(date +%s)"
while true; do
  response="$(curl -sf "${BASE_URL}/api/v1/metrics/queues")"
  parsed="$(
    QUEUE_NAME="$QUEUE_NAME" python3 - "$response" <<'PY'
import json
import os
import sys

queue = os.environ["QUEUE_NAME"]
rows = json.loads(sys.argv[1])
match = next((r for r in rows if r.get("queueName") == queue), None)
if match is None:
    print("0 0 0 0 0 0")
else:
    print(
        match.get("pending", 0),
        match.get("running", 0),
        match.get("completed", 0),
        match.get("dead", 0),
        match.get("cancelled", 0),
        match.get("total", 0),
    )
PY
  )"
  read -r pending running completed dead cancelled total <<< "$parsed"

  now_ts="$(date +%s)"
  elapsed="$((now_ts - start_ts))"
  echo "  [${elapsed}s] pending=${pending} running=${running} completed=${completed} dead=${dead} cancelled=${cancelled} total=${total}"

  if [[ "$pending" -eq 0 && "$running" -eq 0 && "$total" -ge "$EXPECTED_COUNT" ]]; then
    break
  fi
  if [[ "$elapsed" -ge "$MAX_WAIT_SECONDS" ]]; then
    echo "FAIL: Timed out after ${MAX_WAIT_SECONDS}s waiting for queue '${QUEUE_NAME}' to drain." >&2
    exit 1
  fi
  sleep "$POLL_INTERVAL_SECONDS"
done

if [[ "$completed" -ne "$EXPECTED_COUNT" || "$dead" -ne 0 || "$cancelled" -ne 0 || "$total" -ne "$EXPECTED_COUNT" ]]; then
  echo "FAIL: Queue count mismatch for '${QUEUE_NAME}' (expected completed=${EXPECTED_COUNT}, got completed=${completed}, dead=${dead}, cancelled=${cancelled}, total=${total})." >&2
  exit 1
fi

echo "PASS: /api/v1/metrics/queues reports ${completed}/${EXPECTED_COUNT} COMPLETED (0 pending, 0 running, 0 dead, 0 cancelled)."

# Optional DB-level exact-once verification when running via docker compose
if command -v docker >/dev/null 2>&1 && docker compose ps --status running postgres >/dev/null 2>&1; then
  dup_check="$(
    docker compose exec -T postgres psql -At -U "${POSTGRES_USER:-jobforge}" -d "${POSTGRES_DB:-jobforge}" \
      -v q="$QUEUE_NAME" <<'SQL'
SELECT COUNT(*), COUNT(DISTINCT l.job_id)
FROM job_execution_logs l
JOIN jobs j ON j.id = l.job_id
WHERE j.queue_name = :'q';
SQL
  )"
  IFS='|' read -r total_logs distinct_jobs <<< "$dup_check"
  if [[ "$total_logs" -ne "$EXPECTED_COUNT" || "$distinct_jobs" -ne "$EXPECTED_COUNT" ]]; then
    echo "FAIL: Execution log integrity check failed (total_logs=${total_logs}, distinct_jobs=${distinct_jobs}, expected=${EXPECTED_COUNT})." >&2
    exit 1
  fi
  echo "PASS: PostgreSQL confirms ${total_logs} execution logs for ${distinct_jobs} distinct jobs (ZERO duplicates)."

  echo "Worker distribution:"
  docker compose exec -T postgres psql -U "${POSTGRES_USER:-jobforge}" -d "${POSTGRES_DB:-jobforge}" \
    -v q="$QUEUE_NAME" <<'SQL'
SELECT l.worker_id, COUNT(*) AS jobs_completed
FROM job_execution_logs l
JOIN jobs j ON j.id = l.job_id
WHERE j.queue_name = :'q' AND l.status = 'SUCCESS'
GROUP BY l.worker_id
ORDER BY jobs_completed DESC;
SQL
fi
