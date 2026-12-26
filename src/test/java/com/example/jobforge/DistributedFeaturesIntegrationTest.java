package com.example.jobforge;

import com.example.jobforge.dlq.BulkRetryResponse;
import com.example.jobforge.job.CreateJobRequest;
import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobResponse;
import com.example.jobforge.job.JobStatus;
import com.example.jobforge.metrics.QueueMetricsResponse;
import com.example.jobforge.metrics.WorkerHeartbeatResponse;
import com.example.jobforge.scheduler.CreateScheduleRequest;
import com.example.jobforge.scheduler.CronSchedulerService;
import com.example.jobforge.scheduler.ScheduleResponse;
import com.example.jobforge.worker.JobExecutionPersistenceService;
import com.example.jobforge.worker.VisibilityTimeoutReaper;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DistributedFeaturesIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private JobExecutionPersistenceService persistenceService;

    @Autowired
    private VisibilityTimeoutReaper reaper;

    @Autowired
    private CronSchedulerService schedulerService;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void staleWorkerCannotOverwriteReclaimedAttemptWithSameWorkerId() {
        CreateJobRequest request = new CreateJobRequest(
                "default",
                "EMAIL_DISPATCH",
                objectMapper.createObjectNode().put("delayMs", 0),
                null,
                0L,
                5,
                3
        );
        ResponseEntity<JobResponse> created = restTemplate.postForEntity("/api/v1/jobs", request, JobResponse.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID jobId = created.getBody().id();

        // Worker A claims attempt 0, then stalls past visibility timeout.
        Job staleClaim = persistenceService.claimBatch("default", 1, "worker-aba").getFirst();
        jdbcTemplate.update("UPDATE jobs SET visibility_timeout_at = NOW() - INTERVAL '5 seconds' WHERE id = ?", jobId);
        assertThat(reaper.reapExpiredJobsNow()).isEqualTo(1);

        // Same workerId re-claims the job as attempt 1.
        Job freshClaim = persistenceService.claimBatch("default", 1, "worker-aba").getFirst();
        assertThat(freshClaim.getAttemptCount()).isEqualTo(1);

        // Stale thread presenting attempt_count = 0 must be rejected by the fencing predicate.
        assertThat(persistenceService.recordSuccess(staleClaim, "worker-aba", 0, 5L)).isFalse();
        assertThat(jobRepository.findById(jobId).orElseThrow().getStatus()).isEqualTo(JobStatus.RUNNING);

        // Live thread presenting attempt_count = 1 succeeds cleanly.
        assertThat(persistenceService.recordSuccess(freshClaim, "worker-aba", 1, 5L)).isTrue();
        assertThat(jobRepository.findById(jobId).orElseThrow().getStatus()).isEqualTo(JobStatus.COMPLETED);
    }

    @Test
    void cronScheduleValidatesTogglesTriggersOnceAndAdvancesNextRunAt() {
        CreateScheduleRequest invalid = new CreateScheduleRequest(
                "invalid", "reports", "REPORT_GENERATION", null, "not-a-cron"
        );
        ResponseEntity<String> badResp = restTemplate.postForEntity("/api/v1/schedules", invalid, String.class);
        assertThat(badResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        CreateScheduleRequest valid = new CreateScheduleRequest(
                "hourly-billing",
                "reports",
                "REPORT_GENERATION",
                objectMapper.createObjectNode().put("reportName", "billing"),
                "0 * * * *"
        );
        ResponseEntity<ScheduleResponse> createResp = restTemplate.postForEntity(
                "/api/v1/schedules", valid, ScheduleResponse.class
        );
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(createResp.getBody()).isNotNull();
        UUID scheduleId = createResp.getBody().id();

        ResponseEntity<String> dupResp = restTemplate.postForEntity("/api/v1/schedules", valid, String.class);
        assertThat(dupResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        ResponseEntity<ScheduleResponse> paused = restTemplate.exchange(
                "/api/v1/schedules/" + scheduleId + "/toggle",
                HttpMethod.PATCH,
                null,
                ScheduleResponse.class
        );
        assertThat(paused.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(paused.getBody()).isNotNull();
        assertThat(paused.getBody().active()).isFalse();

        // Paused schedule must not fire even if next_run_at is in the past.
        jdbcTemplate.update(
                "UPDATE cron_schedules SET next_run_at = NOW() - INTERVAL '10 seconds' WHERE id = ?",
                scheduleId
        );
        assertThat(schedulerService.triggerDueSchedulesNow()).isZero();

        // Re-enable, make due, and confirm it triggers exactly once.
        ResponseEntity<ScheduleResponse> resumed = restTemplate.exchange(
                "/api/v1/schedules/" + scheduleId + "/toggle",
                HttpMethod.PATCH,
                null,
                ScheduleResponse.class
        );
        assertThat(resumed.getBody()).isNotNull();
        assertThat(resumed.getBody().active()).isTrue();

        jdbcTemplate.update(
                "UPDATE cron_schedules SET next_run_at = NOW() - INTERVAL '1 second' WHERE id = ?",
                scheduleId
        );
        assertThat(schedulerService.triggerDueSchedulesNow()).isEqualTo(1);
        assertThat(schedulerService.triggerDueSchedulesNow()).isZero();
        assertThat(jobRepository.count()).isEqualTo(1);
    }

    @Test
    void cancelDlqBulkRetryAndMetricsEndpointsWorkEndToEnd() {
        UUID pendingId = restTemplate.postForEntity(
                "/api/v1/jobs",
                new CreateJobRequest("emails", "EMAIL_DISPATCH", null, null, 0L, 5, 3),
                JobResponse.class
        ).getBody().id();

        ResponseEntity<JobResponse> cancelled = restTemplate.postForEntity(
                "/api/v1/jobs/" + pendingId + "/cancel", null, JobResponse.class
        );
        assertThat(cancelled.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cancelled.getBody()).isNotNull();
        assertThat(cancelled.getBody().status()).isEqualTo(JobStatus.CANCELLED);

        ResponseEntity<String> doubleCancel = restTemplate.postForEntity(
                "/api/v1/jobs/" + pendingId + "/cancel", null, String.class
        );
        assertThat(doubleCancel.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Seed 2 DEAD jobs in queue-a and 1 DEAD job in queue-b.
        jdbcTemplate.update("""
                INSERT INTO jobs (id, queue_name, job_type, payload, status, priority, attempt_count, max_retries, last_error)
                VALUES
                    (?, 'queue-a', 'FLAKY_WEBHOOK', '{}'::jsonb, 'DEAD', 5, 3, 3, 'err-1'),
                    (?, 'queue-a', 'FLAKY_WEBHOOK', '{}'::jsonb, 'DEAD', 5, 3, 3, 'err-2'),
                    (?, 'queue-b', 'FLAKY_WEBHOOK', '{}'::jsonb, 'DEAD', 5, 3, 3, 'err-3')
                """, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        ResponseEntity<BulkRetryResponse> retryQueueA = restTemplate.postForEntity(
                "/api/v1/dlq/retry-all?queueName=queue-a", null, BulkRetryResponse.class
        );
        assertThat(retryQueueA.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(retryQueueA.getBody()).isNotNull();
        assertThat(retryQueueA.getBody().retriedCount()).isEqualTo(2);

        ResponseEntity<List<QueueMetricsResponse>> queueMetrics = restTemplate.exchange(
                "/api/v1/metrics/queues",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(queueMetrics.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(queueMetrics.getBody()).isNotNull();
        assertThat(queueMetrics.getBody())
                .anyMatch(m -> m.queueName().equals("queue-a") && m.pending() == 2 && m.dead() == 0)
                .anyMatch(m -> m.queueName().equals("queue-b") && m.dead() == 1)
                .anyMatch(m -> m.queueName().equals("emails") && m.cancelled() == 1);

        // Verify /api/v1/metrics/workers reads live Redis TTL heartbeat entries.
        String heartbeatJson = """
                {"workerId":"node-test-1","lastHeartbeat":"%s","queues":["*"],"activeJobs":2,"maxThreads":4}
                """.formatted(Instant.now());
        redisTemplate.opsForValue().set("jobforge:worker:node-test-1", heartbeatJson.trim(), Duration.ofSeconds(30));

        ResponseEntity<List<WorkerHeartbeatResponse>> workers = restTemplate.exchange(
                "/api/v1/metrics/workers",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(workers.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(workers.getBody()).isNotNull();
        assertThat(workers.getBody()).hasSize(1);
        assertThat(workers.getBody().getFirst().workerId()).isEqualTo("node-test-1");
        assertThat(workers.getBody().getFirst().activeJobs()).isEqualTo(2);
        assertThat(workers.getBody().getFirst().ttlSeconds()).isPositive();
    }
}
