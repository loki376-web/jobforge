package com.example.jobforge.worker;

import com.example.jobforge.common.JobForgeProperties;
import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobExecutionLog;
import com.example.jobforge.job.JobExecutionLogRepository;
import com.example.jobforge.job.JobExecutionStatus;
import com.example.jobforge.job.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class JobExecutionPersistenceService {

    private static final int MAX_EXPONENT = 10;
    private static final long MAX_RETRY_DELAY_SECONDS = 3600L;
    private static final Logger log = LoggerFactory.getLogger(JobExecutionPersistenceService.class);

    private final JobRepository jobRepository;
    private final JobExecutionLogRepository executionLogRepository;
    private final JobForgeProperties properties;

    public JobExecutionPersistenceService(
            JobRepository jobRepository,
            JobExecutionLogRepository executionLogRepository,
            JobForgeProperties properties
    ) {
        this.jobRepository = jobRepository;
        this.executionLogRepository = executionLogRepository;
        this.properties = properties;
    }

    @Transactional(readOnly = true)
    public List<String> findDueQueueNames() {
        return jobRepository.findDueQueueNames();
    }

    @Transactional
    public List<Job> claimBatch(String queueName, int batchSize, String workerId) {
        if (batchSize <= 0) {
            return List.of();
        }
        return jobRepository.claimBatch(
                queueName,
                batchSize,
                workerId,
                properties.worker().visibilityTimeoutSeconds()
        );
    }

    @Transactional
    public boolean releaseClaimedJob(UUID jobId, String workerId, int expectedAttemptCount) {
        int updated = jobRepository.releaseClaimedJob(jobId, workerId, expectedAttemptCount);
        if (updated == 1) {
            log.info("Released unstarted job={} back to PENDING (workerId={})", jobId, workerId);
        }
        return updated == 1;
    }

    @Transactional
    public boolean recordSuccess(Job job, String workerId, int expectedAttemptCount, long durationMs) {
        Instant now = Instant.now();
        int updated = jobRepository.markCompleted(job.getId(), workerId, expectedAttemptCount, now);
        if (updated == 0) {
            log.warn("Skipped marking job={} COMPLETED because lock ownership changed (workerId={}, attempt={})",
                    job.getId(), workerId, expectedAttemptCount);
            return false;
        }
        Job jobRef = jobRepository.getReferenceById(job.getId());
        executionLogRepository.save(new JobExecutionLog(
                UUID.randomUUID(),
                jobRef,
                expectedAttemptCount + 1,
                workerId,
                JobExecutionStatus.SUCCESS,
                Math.max(0L, durationMs),
                null,
                now
        ));
        return true;
    }

    @Transactional
    public boolean recordFailure(
            Job job,
            String workerId,
            int attemptCount,
            long durationMs,
            String errorMessage,
            boolean retryable
    ) {
        Instant now = Instant.now();
        int attemptNumber = attemptCount + 1;
        boolean moveToDead = !retryable || attemptCount >= job.getMaxRetries();

        int updated;
        if (moveToDead) {
            updated = jobRepository.markDead(job.getId(), workerId, attemptCount, now, errorMessage);
        } else {
            long backoffSeconds = calculateBackoffDelaySeconds(attemptCount);
            int nextAttemptCount = attemptCount + 1;
            Instant nextScheduledAt = now.plusSeconds(backoffSeconds);
            updated = jobRepository.markFailedForRetry(
                    job.getId(),
                    workerId,
                    attemptCount,
                    nextAttemptCount,
                    nextScheduledAt,
                    errorMessage
            );
            if (updated == 1) {
                log.info("Scheduled retry for job={} queue={} attempt={}/{} in {}s (at {})",
                        job.getId(), job.getQueueName(), nextAttemptCount, job.getMaxRetries(),
                        backoffSeconds, nextScheduledAt);
            }
        }

        if (updated == 0) {
            log.warn("Skipped recording failure for job={} because lock ownership changed (workerId={}, attempt={})",
                    job.getId(), workerId, attemptCount);
            return false;
        }

        if (moveToDead) {
            log.error("Job moved to DLQ (DEAD): job={} queue={} attemptCount={} maxRetries={} retryable={}",
                    job.getId(), job.getQueueName(), attemptCount, job.getMaxRetries(), retryable);
        }

        Job jobRef = jobRepository.getReferenceById(job.getId());
        executionLogRepository.save(new JobExecutionLog(
                UUID.randomUUID(),
                jobRef,
                attemptNumber,
                workerId,
                JobExecutionStatus.FAILED,
                Math.max(0L, durationMs),
                errorMessage,
                now
        ));
        return true;
    }

    /**
     * Computes exponential backoff delay: min(2^attemptCount * baseDelaySeconds + jitter, MAX_RETRY_DELAY_SECONDS).
     */
    public long calculateBackoffDelaySeconds(int attemptCount) {
        long baseDelay = Math.min(properties.worker().baseRetryDelaySeconds(), MAX_RETRY_DELAY_SECONDS);
        long maxJitter = Math.min(properties.worker().maxRetryJitterSeconds(), MAX_RETRY_DELAY_SECONDS);
        int exponent = Math.min(Math.max(attemptCount, 0), MAX_EXPONENT);

        long factor = 1L << exponent;
        long exponentialDelay;
        if (baseDelay > 0 && factor > MAX_RETRY_DELAY_SECONDS / baseDelay) {
            exponentialDelay = MAX_RETRY_DELAY_SECONDS;
        } else {
            exponentialDelay = factor * baseDelay;
        }

        long jitter = maxJitter > 0 ? ThreadLocalRandom.current().nextLong(maxJitter + 1) : 0L;
        return Math.min(exponentialDelay + jitter, MAX_RETRY_DELAY_SECONDS);
    }
}
