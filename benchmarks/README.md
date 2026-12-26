# JobForge Load-Testing & Integrity Benchmarks

This directory contains a [k6](https://k6.io/) load test and a post-run integrity verification script to measure enqueue throughput, API latency (`p95` / `p99`), queue drain behavior, and **zero duplicate / zero lost job** guarantees under concurrent multi-worker load.

---

## Prerequisites

Install `k6`:

```bash
# macOS (Homebrew)
brew install k6

# Linux (Debian/Ubuntu)
# See https://grafana.com/docs/k6/latest/set-up/install-k6/
```

---

## 1. Start a Multi-Worker Cluster

```bash
docker compose up --build -d --scale app=3
```

Confirm all 3 worker replicas are active in Redis:

```bash
curl -s http://localhost:8081/api/v1/metrics/workers | jq
```

Clear any prior `benchmark` rows before re-running (or pass a fresh `QUEUE_NAME`) so `verify-integrity.sh` matches the new run's exact count:

```bash
docker compose exec -T postgres psql -U jobforge -d jobforge \
  -c "DELETE FROM jobs WHERE queue_name = 'benchmark';"
```

---

## 2. Run the k6 Load Test

Default profile: ramps to **20 virtual users**, sustains for **30 seconds** (40s total), and enqueues `EMAIL_DISPATCH` jobs with `delayMs: 10` on queue `benchmark`.

```bash
k6 run benchmarks/load-test.js
```

Override defaults with environment variables (check `docker compose ps` if Docker mapped the scaled replicas to a port other than `8081`, e.g., `8082`):

```bash
BASE_URL=http://localhost:8081 QUEUE_NAME=benchmark DELAY_MS=10 k6 run benchmarks/load-test.js
```

Record these values from the k6 summary output:
- `jobs_enqueued_counter` (count and `/s` rate)
- `http_req_duration` (`p(95)`, `p(99)`)
- `http_req_failed` (target: `0.00%`)

---

## 3. Verify Zero Lost & Zero Duplicate Jobs

Pass the exact `jobs_enqueued_counter` count printed by k6:

```bash
chmod +x benchmarks/verify-integrity.sh
./benchmarks/verify-integrity.sh <JOBS_ENQUEUED_COUNT>
```

The script:
1. Polls `GET /api/v1/metrics/queues` until `pending == 0` and `running == 0`.
2. Asserts `completed == <EXPECTED>` with `dead == 0` and `cancelled == 0`.
3. Queries PostgreSQL (when Docker Compose is running) to assert `COUNT(*) == COUNT(DISTINCT job_id) == <EXPECTED>` on `job_execution_logs` and prints how work was distributed across your worker replicas.

### Manual `curl` Check

```bash
curl -s http://localhost:8081/api/v1/metrics/queues | jq '.[] | select(.queueName == "benchmark")'
```
