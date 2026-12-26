package com.example.jobforge;

import com.example.jobforge.common.PageResponse;
import com.example.jobforge.job.CreateJobRequest;
import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobDetailResponse;
import com.example.jobforge.job.JobExecutionLogResponse;
import com.example.jobforge.job.JobExecutionStatus;
import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobResponse;
import com.example.jobforge.job.JobStatus;
import com.example.jobforge.worker.JobExecutionContext;
import com.example.jobforge.worker.JobExecutionPersistenceService;
import com.example.jobforge.worker.JobHandler;
import com.example.jobforge.worker.JobHandlerRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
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

class RetryAndDlqIntegrationTest extends AbstractIntegrationTest {

    private static final Duration TIMING_TOLERANCE = Duration.ofMillis(250);

    @Autowired
    private JobExecutionPersistenceService persistenceService;

    @Autowired
    private JobHandlerRegistry handlerRegistry;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void flakyWebhookBacksOffExponentiallyMovesToDlqAndRecoversOnManualRetry() {
        ObjectNode payload = objectMapper.createObjectNode()
                .put("url", "https://example.com/webhook")
                .put("failUntilAttempt", 3);

        CreateJobRequest request = new CreateJobRequest(
                "webhooks",
                "FLAKY_WEBHOOK",
                payload,
                null,
                0L,
                5,
                2
        );
        ResponseEntity<JobResponse> createResp = restTemplate.postForEntity("/api/v1/jobs", request, JobResponse.class);
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(createResp.getBody()).isNotNull();
        UUID jobId = createResp.getBody().id();

        // Attempt 1 (attempt_count = 0): fails -> PENDING, attempt_count = 1, backoff = 2^0 * 1s = 1s
        Instant beforeAttempt1 = Instant.now();
        runOneAttempt("webhooks", "worker-dlq-test");
        Instant afterAttempt1 = Instant.now();

        Job afterAttempt1Job = jobRepository.findById(jobId).orElseThrow();
        assertThat(afterAttempt1Job.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(afterAttempt1Job.getAttemptCount()).isEqualTo(1);
        assertThat(afterAttempt1Job.getLastError()).contains("attempt_count=0 < failUntilAttempt=3");
        assertThat(afterAttempt1Job.getScheduledAt())
                .isBetween(
                        beforeAttempt1.plusSeconds(1).minus(TIMING_TOLERANCE),
                        afterAttempt1.plusSeconds(1).plus(TIMING_TOLERANCE)
                );

        // Attempt 2 (attempt_count = 1): fails -> PENDING, attempt_count = 2, backoff = 2^1 * 1s = 2s
        makeJobDueNow(jobId);
        Instant beforeAttempt2 = Instant.now();
        runOneAttempt("webhooks", "worker-dlq-test");
        Instant afterAttempt2 = Instant.now();

        Job afterAttempt2Job = jobRepository.findById(jobId).orElseThrow();
        assertThat(afterAttempt2Job.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(afterAttempt2Job.getAttemptCount()).isEqualTo(2);
        assertThat(afterAttempt2Job.getLastError()).contains("attempt_count=1 < failUntilAttempt=3");
        assertThat(afterAttempt2Job.getScheduledAt())
                .isBetween(
                        beforeAttempt2.plusSeconds(2).minus(TIMING_TOLERANCE),
                        afterAttempt2.plusSeconds(2).plus(TIMING_TOLERANCE)
                );

        // Attempt 3 (attempt_count = 2 == maxRetries): fails -> DEAD (DLQ)
        makeJobDueNow(jobId);
        runOneAttempt("webhooks", "worker-dlq-test");
        Job afterAttempt3 = jobRepository.findById(jobId).orElseThrow();
        assertThat(afterAttempt3.getStatus()).isEqualTo(JobStatus.DEAD);
        assertThat(afterAttempt3.getCompletedAt()).isNotNull();
        assertThat(afterAttempt3.getLockedBy()).isNull();
        assertThat(afterAttempt3.getVisibilityTimeoutAt()).isNull();

        // Confirm job appears in DLQ endpoint
        ResponseEntity<PageResponse<JobResponse>> dlqResp = restTemplate.exchange(
                "/api/v1/dlq?queueName=webhooks",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(dlqResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(dlqResp.getBody()).isNotNull();
        assertThat(dlqResp.getBody().content())
                .extracting(JobResponse::id)
                .containsExactly(jobId);

        // Confirm all 3 FAILED execution logs are recorded
        JobDetailResponse detailBeforeRetry = fetchJobDetail(jobId);
        assertThat(detailBeforeRetry.executionLogs()).hasSize(3);
        assertThat(detailBeforeRetry.executionLogs())
                .extracting(JobExecutionLogResponse::attemptNumber)
                .containsExactly(1, 2, 3);
        assertThat(detailBeforeRetry.executionLogs())
                .extracting(JobExecutionLogResponse::status)
                .containsOnly(JobExecutionStatus.FAILED);

        // Simulate manual operator retry via DLQ API
        ResponseEntity<JobResponse> retryResp = restTemplate.postForEntity(
                "/api/v1/dlq/" + jobId + "/retry",
                null,
                JobResponse.class
        );
        assertThat(retryResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(retryResp.getBody()).isNotNull();
        assertThat(retryResp.getBody().status()).isEqualTo(JobStatus.PENDING);
        assertThat(retryResp.getBody().attemptCount()).isZero();
        assertThat(retryResp.getBody().startedAt()).isNull();
        assertThat(retryResp.getBody().completedAt()).isNull();
        assertThat(retryResp.getBody().lockedBy()).isNull();
        assertThat(retryResp.getBody().visibilityTimeoutAt()).isNull();
        assertThat(retryResp.getBody().lastError()).isNull();

        // Simulate downstream webhook recovering before executing the retried job
        jdbcTemplate.update(
                "UPDATE jobs SET payload = '{\"url\":\"https://example.com/webhook\",\"failUntilAttempt\":0}'::jsonb WHERE id = ?",
                jobId
        );
        runOneAttempt("webhooks", "worker-dlq-recovery");

        JobDetailResponse detailAfterRecovery = fetchJobDetail(jobId);
        assertThat(detailAfterRecovery.status()).isEqualTo(JobStatus.COMPLETED);
        assertThat(detailAfterRecovery.executionLogs())
                .extracting(JobExecutionLogResponse::status)
                .containsExactly(
                        JobExecutionStatus.FAILED,
                        JobExecutionStatus.FAILED,
                        JobExecutionStatus.FAILED,
                        JobExecutionStatus.SUCCESS
                );
        assertThat(detailAfterRecovery.executionLogs())
                .extracting(JobExecutionLogResponse::attemptNumber)
                .containsExactly(1, 2, 3, 1);
    }

    private JobDetailResponse fetchJobDetail(UUID jobId) {
        ResponseEntity<JobDetailResponse> response = restTemplate.getForEntity(
                "/api/v1/jobs/" + jobId, JobDetailResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private void runOneAttempt(String queueName, String workerId) {
        List<Job> claimed = persistenceService.claimBatch(queueName, 1, workerId);
        assertThat(claimed).hasSize(1);
        Job job = claimed.getFirst();
        JobHandler handler = handlerRegistry.getRequired(job.getJobType());
        JobExecutionContext.setCurrentAttempt(job.getAttemptCount());
        try {
            handler.execute(job.getPayload());
            boolean recorded = persistenceService.recordSuccess(job, workerId, job.getAttemptCount(), 5L);
            assertThat(recorded).isTrue();
        } catch (Exception ex) {
            boolean recorded = persistenceService.recordFailure(
                    job, workerId, job.getAttemptCount(), 5L, ex.getMessage(), true
            );
            assertThat(recorded).isTrue();
        } finally {
            JobExecutionContext.clear();
        }
    }

    private void makeJobDueNow(UUID jobId) {
        jdbcTemplate.update("UPDATE jobs SET scheduled_at = NOW() - INTERVAL '1 second' WHERE id = ?", jobId);
    }
}
