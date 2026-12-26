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
        UUID jobId = createResp.getBody().id();

        // Attempt 1 (attempt_count = 0): fails -> PENDING, attempt_count = 1, delay >= 2^0 * 1s = 1s
        Instant beforeAttempt1 = Instant.now();
        runOneAttempt("webhooks", "worker-dlq-test");
        Job afterAttempt1 = jobRepository.findById(jobId).orElseThrow();
        assertThat(afterAttempt1.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(afterAttempt1.getAttemptCount()).isEqualTo(1);
        assertThat(afterAttempt1.getLastError()).contains("attempt_count=0 < failUntilAttempt=3");
        Duration delay1 = Duration.between(beforeAttempt1, afterAttempt1.getScheduledAt());
        assertThat(delay1).isGreaterThanOrEqualTo(Duration.ofMillis(900));

        // Attempt 2 (attempt_count = 1): fails -> PENDING, attempt_count = 2, delay >= 2^1 * 1s = 2s
        makeJobDueNow(jobId);
        Instant beforeAttempt2 = Instant.now();
        runOneAttempt("webhooks", "worker-dlq-test");
        Job afterAttempt2 = jobRepository.findById(jobId).orElseThrow();
        assertThat(afterAttempt2.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(afterAttempt2.getAttemptCount()).isEqualTo(2);
        assertThat(afterAttempt2.getLastError()).contains("attempt_count=1 < failUntilAttempt=3");
        Duration delay2 = Duration.between(beforeAttempt2, afterAttempt2.getScheduledAt());
        assertThat(delay2).isGreaterThanOrEqualTo(Duration.ofMillis(1900));
        assertThat(delay2).isGreaterThan(delay1);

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
        assertThat(dlqResp.getBody().content())
                .extracting(JobResponse::id)
                .containsExactly(jobId);

        // Confirm all 3 FAILED execution logs are recorded
        JobDetailResponse detailBeforeRetry = restTemplate.getForObject(
                "/api/v1/jobs/" + jobId, JobDetailResponse.class
        );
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
        assertThat(retryResp.getBody().status()).isEqualTo(JobStatus.PENDING);
        assertThat(retryResp.getBody().attemptCount()).isZero();
        assertThat(retryResp.getBody().lastError()).isNull();

        // Simulate downstream webhook recovering before executing the retried job
        jdbcTemplate.update(
                "UPDATE jobs SET payload = '{\"url\":\"https://example.com/webhook\",\"failUntilAttempt\":0}'::jsonb WHERE id = ?",
                jobId
        );
        runOneAttempt("webhooks", "worker-dlq-recovery");

        JobDetailResponse detailAfterRecovery = restTemplate.getForObject(
                "/api/v1/jobs/" + jobId, JobDetailResponse.class
        );
        assertThat(detailAfterRecovery.status()).isEqualTo(JobStatus.COMPLETED);
        assertThat(detailAfterRecovery.executionLogs())
                .extracting(JobExecutionLogResponse::status)
                .containsExactly(
                        JobExecutionStatus.FAILED,
                        JobExecutionStatus.FAILED,
                        JobExecutionStatus.FAILED,
                        JobExecutionStatus.SUCCESS
                );
    }

    private void runOneAttempt(String queueName, String workerId) {
        List<Job> claimed = persistenceService.claimBatch(queueName, 1, workerId);
        assertThat(claimed).hasSize(1);
        Job job = claimed.getFirst();
        JobHandler handler = handlerRegistry.getRequired(job.getJobType());
        JobExecutionContext.setCurrentAttempt(job.getAttemptCount());
        try {
            handler.execute(job.getPayload());
            persistenceService.recordSuccess(job, workerId, job.getAttemptCount(), 5L);
        } catch (Exception ex) {
            persistenceService.recordFailure(job, workerId, job.getAttemptCount(), 5L, ex.getMessage(), true);
        } finally {
            JobExecutionContext.clear();
        }
    }

    private void makeJobDueNow(UUID jobId) {
        jdbcTemplate.update("UPDATE jobs SET scheduled_at = NOW() - INTERVAL '1 second' WHERE id = ?", jobId);
    }
}
