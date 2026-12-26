package com.example.jobforge;

import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobDetailResponse;
import com.example.jobforge.job.JobExecutionLogResponse;
import com.example.jobforge.job.JobExecutionStatus;
import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobStatus;
import com.example.jobforge.worker.JobExecutionContext;
import com.example.jobforge.worker.JobExecutionPersistenceService;
import com.example.jobforge.worker.JobHandler;
import com.example.jobforge.worker.JobHandlerRegistry;
import com.example.jobforge.worker.VisibilityTimeoutReaper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class VisibilityTimeoutReaperIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private VisibilityTimeoutReaper reaper;

    @Autowired
    private JobExecutionPersistenceService persistenceService;

    @Autowired
    private JobHandlerRegistry handlerRegistry;

    @Autowired
    private JobRepository jobRepository;

    @Test
    void reapsExpiredRunningJobRequeuesItAndWorkerCompletesIt() {
        UUID expiredJobId = UUID.randomUUID();
        UUID activeJobId = UUID.randomUUID();

        // Simulate a crashed worker whose visibility timeout has expired
        jdbcTemplate.update("""
                INSERT INTO jobs (
                    id, queue_name, job_type, payload, status, priority, attempt_count, max_retries,
                    scheduled_at, started_at, visibility_timeout_at, locked_by
                ) VALUES (
                    ?, 'default', 'EMAIL_DISPATCH', '{"delayMs":0}'::jsonb, 'RUNNING', 5, 0, 3,
                    NOW() - INTERVAL '2 minutes', NOW() - INTERVAL '90 seconds',
                    NOW() - INTERVAL '15 seconds', 'crashed-worker-1'
                )
                """, expiredJobId);

        // Simulate a healthy in-flight job that must NOT be reaped
        jdbcTemplate.update("""
                INSERT INTO jobs (
                    id, queue_name, job_type, payload, status, priority, attempt_count, max_retries,
                    scheduled_at, started_at, visibility_timeout_at, locked_by
                ) VALUES (
                    ?, 'default', 'EMAIL_DISPATCH', '{"delayMs":0}'::jsonb, 'RUNNING', 5, 0, 3,
                    NOW() - INTERVAL '5 seconds', NOW() - INTERVAL '4 seconds',
                    NOW() + INTERVAL '60 seconds', 'healthy-worker-1'
                )
                """, activeJobId);

        int reaped = reaper.reapExpiredJobsNow();
        assertThat(reaped).isEqualTo(1);

        Job reapedJob = jobRepository.findById(expiredJobId).orElseThrow();
        assertThat(reapedJob.getStatus()).isEqualTo(JobStatus.PENDING);
        assertThat(reapedJob.getAttemptCount()).isEqualTo(1);
        assertThat(reapedJob.getLockedBy()).isNull();
        assertThat(reapedJob.getVisibilityTimeoutAt()).isNull();
        assertThat(reapedJob.getLastError()).contains("crashed-worker-1");

        Job untouchedJob = jobRepository.findById(activeJobId).orElseThrow();
        assertThat(untouchedJob.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(untouchedJob.getLockedBy()).isEqualTo("healthy-worker-1");

        // Reclaimed job is picked up by a healthy worker and completed
        List<Job> claimed = persistenceService.claimBatch("default", 5, "healthy-worker-2");
        assertThat(claimed).extracting(Job::getId).containsExactly(expiredJobId);

        Job job = claimed.getFirst();
        JobHandler handler = handlerRegistry.getRequired(job.getJobType());
        JobExecutionContext.setCurrentAttempt(job.getAttemptCount());
        try {
            handler.execute(job.getPayload());
        } finally {
            JobExecutionContext.clear();
        }
        assertThat(persistenceService.recordSuccess(job, "healthy-worker-2", job.getAttemptCount(), 3L)).isTrue();

        JobDetailResponse detail = fetchJobDetail(expiredJobId);
        assertThat(detail.status()).isEqualTo(JobStatus.COMPLETED);
        assertThat(detail.executionLogs())
                .extracting(JobExecutionLogResponse::status)
                .containsExactly(JobExecutionStatus.TIMED_OUT, JobExecutionStatus.SUCCESS);
        assertThat(detail.executionLogs())
                .extracting(JobExecutionLogResponse::attemptNumber)
                .containsExactly(1, 2);
        assertThat(detail.executionLogs().getFirst().workerId()).isEqualTo("crashed-worker-1");
        assertThat(detail.executionLogs().getFirst().durationMs()).isGreaterThan(0L);
        assertThat(detail.executionLogs().getLast().workerId()).isEqualTo("healthy-worker-2");
    }

    @Test
    void movesExpiredRunningJobToDeadWhenRetriesAreExhausted() {
        UUID exhaustedJobId = UUID.randomUUID();

        jdbcTemplate.update("""
                INSERT INTO jobs (
                    id, queue_name, job_type, payload, status, priority, attempt_count, max_retries,
                    scheduled_at, started_at, visibility_timeout_at, locked_by
                ) VALUES (
                    ?, 'default', 'REPORT_GENERATION', '{"delayMs":0}'::jsonb, 'RUNNING', 5, 3, 3,
                    NOW() - INTERVAL '5 minutes', NOW() - INTERVAL '2 minutes',
                    NOW() - INTERVAL '20 seconds', 'crashed-worker-2'
                )
                """, exhaustedJobId);

        int reaped = reaper.reapExpiredJobsNow();
        assertThat(reaped).isEqualTo(1);

        JobDetailResponse detail = fetchJobDetail(exhaustedJobId);
        assertThat(detail.status()).isEqualTo(JobStatus.DEAD);
        assertThat(detail.completedAt()).isNotNull();
        assertThat(detail.lockedBy()).isNull();
        assertThat(detail.visibilityTimeoutAt()).isNull();
        assertThat(detail.lastError()).contains("crashed-worker-2");
        assertThat(detail.executionLogs()).hasSize(1);
        JobExecutionLogResponse log = detail.executionLogs().getFirst();
        assertThat(log.status()).isEqualTo(JobExecutionStatus.TIMED_OUT);
        assertThat(log.attemptNumber()).isEqualTo(4);
        assertThat(log.workerId()).isEqualTo("crashed-worker-2");
    }

    private JobDetailResponse fetchJobDetail(UUID jobId) {
        ResponseEntity<JobDetailResponse> response = restTemplate.getForEntity(
                "/api/v1/jobs/" + jobId, JobDetailResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }
}
