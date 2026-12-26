# JobForge — Distributed Job Scheduler & Task Queue Engine

[![CI](https://github.com/loki376-web/jobforge/actions/workflows/ci.yml/badge.svg)](https://github.com/loki376-web/jobforge/actions/workflows/ci.yml)

A fault-tolerant, horizontally scalable background job scheduler and task queue engine built with **Java 21**, **Spring Boot 3.4**, **PostgreSQL 16**, and **Redis 7** (comparable in spirit to Sidekiq, Quartz, or BullMQ).

Multiple competing worker nodes safely poll, claim, and execute immediate, delayed, and recurring cron jobs with **zero duplicate execution**, **ownership-fenced state transitions**, **exponential backoff with jitter**, **Dead Letter Queue (DLQ) recovery**, and **visibility timeout crash recovery**.

---

## Live Demo

![JobForge terminal demo showing 3-worker Docker Compose cluster, curl job execution, active Redis heartbeats, and ./mvnw test passing](docs/assets/terminal-demo.png)

---

## Key Engineering Highlights

- **Atomic Job Claiming (`FOR UPDATE SKIP LOCKED`):** Workers claim batches inside a short PostgreSQL CTE transaction ordered by `priority ASC, scheduled_at ASC`, backed by a partial index (`idx_jobs_poll`) for low-contention concurrent polling.
- **ABA-Safe Ownership Fencing:** Completion, retry, release, and DLQ transitions check `WHERE id = :jobId AND status = 'RUNNING' AND locked_by = :workerId AND attempt_count = :expectedAttemptCount`, preventing stalled threads from overwriting a reclaimed attempt—even if the same `workerId` re-claims the job.
- **Crash Recovery (Visibility Timeout Reaper):** A background reaper runs every 15 seconds using `FOR UPDATE SKIP LOCKED` to recover `RUNNING` jobs whose `visibility_timeout_at` has expired, recording a `TIMED_OUT` audit log and either re-queuing (`PENDING`) or moving exhausted jobs to `DEAD`.
- **Retries, Exponential Backoff & Jitter + DLQ:** Failed attempts are rescheduled with `min(2^min(attemptCount, 10) * baseDelay + randomJitter, 3600s)`. Exhausted retries (or non-retryable failures such as `UnsupportedJobTypeException`) route straight to `DEAD` for inspection and single or bulk manual retry.
- **Idempotency Keys:** Unique partial index on `(queue_name, idempotency_key) WHERE idempotency_key IS NOT NULL` paired with `INSERT ... ON CONFLICT DO NOTHING` ensures concurrent duplicate submissions create exactly one row (`201 Created` for the winner, `200 OK` with the existing record for duplicates).
- **Distributed Cron Deduplication:** Recurring 5-field UNIX cron schedules (`cron-utils`) are locked via `FOR UPDATE SKIP LOCKED` and advance `next_run_at` atomically in the same transaction that enqueues the job.
- **Redis TTL Heartbeats & Observability:** Each worker node publishes a 30-second TTL heartbeat every 10 seconds to Redis (`jobforge:worker:<id>`). Active nodes are discovered via non-blocking `SCAN` (`GET /api/v1/metrics/workers`).
- **Graceful Shutdown:** Multi-stage Docker image uses `exec`-form `ENTRYPOINT` so `SIGTERM` triggers Spring Boot graceful shutdown, `ReentrantReadWriteLock`-coordinated worker submission drain, unstarted-claim release, and post-drain heartbeat deregistration.
- **RFC 7807 Error Handling:** Global `@RestControllerAdvice` returns standardized `ProblemDetail` payloads for validation errors, missing resources (`404`), unsupported job types (`400`), invalid cron syntax (`400`), and illegal state transitions (`409`).

---

## Architecture

```mermaid
flowchart LR
    Client["API Client / Producer"]
    Swagger["Swagger UI<br/>(/swagger-ui.html)"]

    subgraph Cluster["JobForge Node(s) (Scale with --scale app=N)"]
        API["REST API Controllers<br/>(Jobs, DLQ, Schedules, Metrics)"]
        Engine["WorkerEngine<br/>(Bounded ExecutorService + Round-Robin Queues)"]
        Reaper["VisibilityTimeoutReaper<br/>(Every 15s)"]
        Cron["CronSchedulerService<br/>(cron-utils, Every 5s)"]
        HB["WorkerHeartbeatService<br/>(10s interval, 30s TTL)"]
    end

    PG[("PostgreSQL 16<br/>jobs, job_execution_logs,<br/>cron_schedules")]
    Redis[("Redis 7<br/>Worker Heartbeats (TTL)")]

    Client --> API
    Swagger --> API
    API -->|"Enqueue / Idempotent Insert / DLQ / Schedules"| PG
    API -->|"Read Queue Depths"| PG
    API -->|"SCAN Active Workers"| Redis
    Engine -->|"1. Claim (SKIP LOCKED)<br/>2. Execute outside TX<br/>3. Fenced Update + Audit Log"| PG
    Reaper -->|"Recover expired RUNNING jobs<br/>(SKIP LOCKED)"| PG
    Cron -->|"Lock due schedules (SKIP LOCKED)<br/>& enqueue job atomically"| PG
    HB -->|"SET with 30s TTL"| Redis
```

---

## Job Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /api/v1/jobs or Cron Trigger
    PENDING --> CANCELLED: POST /api/v1/jobs/{id}/cancel
    PENDING --> RUNNING: Claimed (FOR UPDATE SKIP LOCKED)
    RUNNING --> COMPLETED: Handler Succeeds (Fenced Update)
    RUNNING --> PENDING: Handler Fails & attempt_count < max_retries (Backoff + Jitter)
    RUNNING --> PENDING: Visibility Timeout Expired & attempt_count < max_retries
    RUNNING --> PENDING: Shutdown Rejection (Release, No Attempt Burn)
    RUNNING --> DEAD: Retries Exhausted or Non-Retryable Failure
    DEAD --> PENDING: POST /api/v1/dlq/{id}/retry or /retry-all (attempt_count = 0)
    COMPLETED --> [*]
    CANCELLED --> [*]
```

---

## How Atomic Claiming Works (`SKIP LOCKED`)

```sql
WITH claimed AS (
    SELECT id
    FROM jobs
    WHERE queue_name = :queue
      AND status = 'PENDING'
      AND scheduled_at <= NOW()
    ORDER BY priority ASC, scheduled_at ASC
    LIMIT :batchSize
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET status = 'RUNNING',
    locked_by = :workerId,
    started_at = NOW(),
    visibility_timeout_at = NOW() + make_interval(secs => CAST(:visibilityTimeoutSeconds AS double precision))
FROM claimed c
WHERE j.id = c.id
RETURNING j.*;
```

- Rows already locked by another worker transaction are **skipped immediately** instead of blocking.
- The claiming transaction commits **before** any `JobHandler` executes, so database connections are never held during slow I/O or CPU work.
- The query aligns directly with the partial index:
  ```sql
  CREATE INDEX idx_jobs_poll
      ON jobs (queue_name, priority ASC, scheduled_at ASC)
      WHERE status = 'PENDING';
  ```

---

## Trade-offs & Design Decisions

| Decision | Choice | Rationale & Trade-off |
|---|---|---|
| **Queue Backing Store** | PostgreSQL `FOR UPDATE SKIP LOCKED` over Kafka / RabbitMQ | Gives transactional enqueue-with-business-data, rich filtering/inspection SQL, built-in cron deduplication, and zero extra broker ops. Trade-off: lower peak throughput than Kafka (ideal up to thousands of jobs/sec; beyond that, partition queues or adopt a dedicated streaming broker). |
| **Partial Indexes** | `WHERE status = 'PENDING'` and `WHERE status = 'RUNNING'` | Keeps polling and reaper indexes tiny regardless of how many millions of `COMPLETED`/`CANCELLED` historical rows accumulate. |
| **Connection Discipline** | Short claim TX -> handler outside TX -> short outcome TX | Prevents HikariCP pool exhaustion under slow handlers, at the cost of requiring a visibility timeout reaper if a worker dies mid-execution. |
| **Fencing Predicate** | `status = 'RUNNING' AND locked_by = :workerId AND attempt_count = :expectedAttemptCount` | Eliminates the ABA overwrite bug when a stalled worker finishes after the reaper requeues and the same node re-claims the row, without adding extra schema columns. |
| **Redis Role** | Ephemeral heartbeats with TTL (30s) | Redis handles automatic expiration of dead nodes cleanly via TTL and non-blocking `SCAN`. If Redis is temporarily unavailable, job claiming and execution keep working normally via PostgreSQL. |
| **Execution Log Ordering** | `executed_at ASC, attempt_number ASC` | Preserves chronological attempt history across manual DLQ retries where `attempt_count` resets to `0`. |
| **Graceful Shutdown** | `exec` JVM entrypoint + `ReentrantReadWriteLock` + 70s Docker grace period | Lets web requests and in-flight jobs finish (`30s + 30s + 5s`), immediately releases unstarted claims back to `PENDING`, and removes the Redis heartbeat only after draining completes. |

---

## Project Structure (Package-by-Feature)

```text
src/main/java/com/example/jobforge/
├── common/      # JobForgeProperties, GlobalExceptionHandler (ProblemDetail), OpenApiConfig, exceptions
├── job/         # Job, JobExecutionLog, JobRepository, JobService, JobController, record DTOs
├── worker/      # WorkerEngine, JobExecutionPersistenceService, VisibilityTimeoutReaper, JobHandler impls
├── scheduler/   # CronSchedule, CronScheduleRepository, CronSchedulerService, ScheduleController
├── dlq/         # DlqService, DlqController, BulkRetryResponse
└── metrics/     # WorkerHeartbeatService (Redis TTL), MetricsService, MetricsController
```

Built-in demo `JobHandler` implementations:
- `EMAIL_DISPATCH` — simulates email dispatch with configurable `delayMs` latency (default `200ms`).
- `REPORT_GENERATION` — simulates CPU/DB report generation with configurable `delayMs` (default `500ms`).
- `FLAKY_WEBHOOK` — intentionally fails while `attempt_count < failUntilAttempt` to demonstrate exponential backoff and DLQ routing.

---

## Quickstart

### 1. Run with Docker Compose (Single Node)

```bash
docker compose up --build -d
```

- **Swagger UI:** http://localhost:8081/swagger-ui.html
- **OpenAPI JSON:** http://localhost:8081/v3/api-docs
- **PostgreSQL:** `localhost:5433` (`jobforge` / `jobforge`)
- **Redis:** `localhost:6380`

### 2. Scale to Multiple Competing Workers

```bash
docker compose up --build -d --scale app=3
```

Because `app` binds host port range `8081-8085:8081` and leaves `JOBFORGE_WORKER_ID` blank, each replica automatically receives a unique worker ID (`worker-<containerId>-<uuid8>`) and competing pollers share the load without duplicate execution. Verify all 3 active nodes:

```bash
curl -s http://localhost:8081/api/v1/metrics/workers | jq
```

You can also add dedicated worker-only replicas (no host port binding) using the optional `worker` profile:

```bash
docker compose --profile worker up --build -d --scale worker=3
```

### 3. Run Locally (Development)

```bash
# Start Postgres (5433) and Redis (6380)
docker compose up -d postgres redis

# Start Spring Boot app on port 8081 (requires Java 21)
./mvnw spring-boot:run
```

### 4. Run Testcontainers Integration Tests

Requires Docker running locally (Testcontainers spins up real `postgres:16-alpine` and `redis:7-alpine` containers):

```bash
./mvnw test
```

Test suites:
- `ConcurrentWorkerClaimIntegrationTest` — 10 concurrent worker threads claiming 50 jobs exactly once.
- `RetryAndDlqIntegrationTest` — exponential backoff bounds, `DEAD` transition after `maxRetries`, and manual DLQ retry recovery.
- `VisibilityTimeoutReaperIntegrationTest` — stalled `RUNNING` job recovery (`TIMED_OUT` -> `PENDING` -> `COMPLETED`) and exhaustion to `DEAD`.
- `IdempotencyIntegrationTest` — 10-way concurrent duplicate submission deduplication (`1x 201`, `9x 200`, 1 row) and queue scoping.
- `DistributedFeaturesIntegrationTest` — ABA stale-worker fencing, cron validation/toggle/trigger, job cancellation, bulk DLQ retry, queue metrics, and Redis heartbeats.

---

## REST API Reference

| Category | Method | Endpoint | Description |
|---|---|---|---|
| **Jobs** | `POST` | `/api/v1/jobs` | Enqueue immediate/delayed job (`201 Created` or `200 OK` on idempotency hit) |
| **Jobs** | `GET` | `/api/v1/jobs/{jobId}` | Fetch job state, payload, and chronological execution logs |
| **Jobs** | `GET` | `/api/v1/jobs` | Paginated filter by `queueName`, `status`, and `jobType` |
| **Jobs** | `POST` | `/api/v1/jobs/{jobId}/cancel` | Cancel a `PENDING` job (`409` if already running/finished) |
| **DLQ** | `GET` | `/api/v1/dlq` | List `DEAD` jobs (optional `queueName` filter) |
| **DLQ** | `POST` | `/api/v1/dlq/{jobId}/retry` | Reset a `DEAD` job to `PENDING` (`attemptCount = 0`) |
| **DLQ** | `POST` | `/api/v1/dlq/retry-all` | Bulk re-enqueue `DEAD` jobs (optional `queueName` filter) |
| **Schedules** | `POST` | `/api/v1/schedules` | Register a recurring 5-field UNIX cron schedule |
| **Schedules** | `GET` | `/api/v1/schedules` | List all cron schedules with `lastRunAt` and `nextRunAt` |
| **Schedules** | `PATCH` | `/api/v1/schedules/{id}/toggle` | Pause or resume a schedule (recomputes `nextRunAt` on resume) |
| **Metrics** | `GET` | `/api/v1/metrics/queues` | Counts of `PENDING`, `RUNNING`, `COMPLETED`, `DEAD`, `CANCELLED` per queue |
| **Metrics** | `GET` | `/api/v1/metrics/workers` | Active worker nodes and remaining TTLs from Redis |

---

## Ready-to-Run `curl` Examples

### 1. Enqueue an immediate job (with idempotency key)

```bash
curl -i -X POST http://localhost:8081/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queueName": "emails",
    "jobType": "EMAIL_DISPATCH",
    "idempotencyKey": "welcome-user-42",
    "priority": 2,
    "payload": {
      "to": "alice@example.com",
      "subject": "Welcome to JobForge",
      "delayMs": 200
    }
  }'
```

Re-running the exact command returns `200 OK` with the same job `id` without creating a duplicate.

### 2. Enqueue a delayed job (runs 15 seconds later)

```bash
curl -s -X POST http://localhost:8081/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queueName": "reports",
    "jobType": "REPORT_GENERATION",
    "delaySeconds": 15,
    "payload": {
      "reportName": "daily-revenue",
      "delayMs": 500
    }
  }' | jq
```

### 3. Trigger flaky webhook retries & DLQ transition

```bash
# Fails 2 times with exponential backoff (2s+jitter, 4s+jitter), succeeds on attempt 3
curl -s -X POST http://localhost:8081/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queueName": "webhooks",
    "jobType": "FLAKY_WEBHOOK",
    "maxRetries": 3,
    "payload": {
      "url": "https://example.com/hook",
      "failUntilAttempt": 2
    }
  }' | jq

# Exhausts retries and lands in DLQ (status = DEAD)
curl -s -X POST http://localhost:8081/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queueName": "webhooks",
    "jobType": "FLAKY_WEBHOOK",
    "maxRetries": 1,
    "payload": {
      "url": "https://example.com/always-failing",
      "failUntilAttempt": 5
    }
  }' | jq
```

### 4. Inspect DLQ and retry dead jobs

```bash
# List DEAD jobs
curl -s "http://localhost:8081/api/v1/dlq?queueName=webhooks" | jq

# Retry one job
curl -s -X POST "http://localhost:8081/api/v1/dlq/<JOB_ID>/retry" | jq

# Bulk retry all DEAD jobs in a queue
curl -s -X POST "http://localhost:8081/api/v1/dlq/retry-all?queueName=webhooks" | jq
```

### 5. Register and toggle a recurring cron schedule

```bash
# Runs every minute (5-field UNIX cron)
curl -s -X POST http://localhost:8081/api/v1/schedules \
  -H "Content-Type: application/json" \
  -d '{
    "name": "minute-summary-report",
    "queueName": "reports",
    "jobType": "REPORT_GENERATION",
    "cronExpression": "* * * * *",
    "payload": {
      "reportName": "minute-summary",
      "delayMs": 100
    }
  }' | jq

# List schedules
curl -s http://localhost:8081/api/v1/schedules | jq

# Pause / resume a schedule
curl -s -X PATCH "http://localhost:8081/api/v1/schedules/<SCHEDULE_ID>/toggle" | jq
```

### 6. Check queue depth & active cluster workers

```bash
curl -s http://localhost:8081/api/v1/metrics/queues | jq
curl -s http://localhost:8081/api/v1/metrics/workers | jq
```

---

## Performance & Load Benchmarks

A [k6](https://k6.io/) load-testing suite and post-run integrity checker live under [`benchmarks/`](benchmarks/README.md) to benchmark API enqueue throughput, latency percentiles, and exact-once processing across scaled worker replicas.

### Run Against 3 Scaled Workers

```bash
# 1. Start 3 competing worker nodes
docker compose up --build -d --scale app=3

# 2. Run the k6 ramp-up load test (20 VUs, 30s sustained, EMAIL_DISPATCH delayMs=10)
k6 run benchmarks/load-test.js

# 3. Verify COMPLETED == jobs_enqueued_counter and ZERO duplicate execution logs
./benchmarks/verify-integrity.sh <JOBS_ENQUEUED_COUNT>
```

### Benchmark Results Template

| Cluster Config | Load Profile | Jobs Enqueued | Throughput (jobs/sec) | Enqueue p95 Latency | Enqueue p99 Latency | Error Rate | Lost / Duplicate Jobs |
|---|---|---|---|---|---|---|---|
| 1 node (`app=1`, 4 threads) | 20 VUs × 30s | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |
| 3 nodes (`app=3`, 12 threads) | 20 VUs × 30s | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |

---

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `SERVER_PORT` | `8081` | HTTP server port |
| `DB_URL` | `jdbc:postgresql://localhost:5433/jobforge` | PostgreSQL JDBC URL |
| `REDIS_HOST` / `REDIS_PORT` | `localhost` / `6380` | Redis host and port |
| `JOBFORGE_WORKER_ENABLED` | `true` | Enable polling worker on this node |
| `JOBFORGE_WORKER_ID` | *(auto-generated)* | Explicit node ID (leave blank for auto-scaling) |
| `JOBFORGE_WORKER_QUEUES` | *(all queues)* | Comma-separated queue allow-list |
| `JOBFORGE_WORKER_THREADS` | `4` | Concurrent handler threads per node |
| `JOBFORGE_WORKER_BATCH_SIZE` | `10` | Max jobs claimed per `SKIP LOCKED` query |
| `JOBFORGE_WORKER_POLL_INTERVAL_MS` | `1000` | Delay between poll cycles |
| `JOBFORGE_WORKER_VISIBILITY_TIMEOUT_SECONDS` | `60` | Lease duration before reaper recovery |
| `JOBFORGE_WORKER_BASE_RETRY_DELAY_SECONDS` | `2` | Exponential backoff base delay |
| `JOBFORGE_WORKER_MAX_RETRY_JITTER_SECONDS` | `2` | Max random jitter added per retry |
| `JOBFORGE_REAPER_ENABLED` / `JOBFORGE_REAPER_INTERVAL_MS` | `true` / `15000` | Crash recovery reaper toggle and interval |
| `JOBFORGE_SCHEDULER_ENABLED` / `JOBFORGE_SCHEDULER_INTERVAL_MS` | `true` / `5000` | Cron scheduler toggle and interval |

---

## Stopping & Cleanup

```bash
docker compose down        # Stop containers, keep Postgres/Redis volumes
docker compose down -v     # Stop containers and wipe volumes
```
