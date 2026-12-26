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

    @Transactional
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
    public boolean recordSuccess(Job job, String workerId, int attemptNumber, long durationMs) {
        Instant now = Instant.now();
        int updated = jobRepository.markCompleted(job.getId(), workerId, now);
        if (updated == 0) {
            log.warn("Skipped marking job={} COMPLETED because lock ownership changed (workerId={})",
                    job.getId(), workerId);
            return false;
        }
        Job jobRef = jobRepository.getReferenceById(job.getId());
        executionLogRepository.save(new JobExecutionLog(
                UUID.randomUUID(),
                jobRef,
                attemptNumber,
                workerId,
                JobExecutionStatus.SUCCESS,
                Math.max(0L, durationMs),
                null,
                now
        ));
        return true;
    }

    @Transactional
    public boolean recordFailure(Job job, String workerId, int attemptCount, long durationMs, String errorMessage) {
        Instant now = Instant.now();
        int attemptNumber = attemptCount + 1;
        boolean exhausted = attemptCount >= job.getMaxRetries();

        int updated;
        if (exhausted) {
            updated = jobRepository.markDead(job.getId(), workerId, now, errorMessage);
        } else {
            int nextAttemptCount = attemptCount + 1;
            long backoffSeconds = calculateBackoffDelaySeconds(nextAttemptCount);
            Instant nextScheduledAt = now.plusSeconds(backoffSeconds);
            updated = jobRepository.markFailedForRetry(
                    job.getId(),
                    workerId,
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
            log.warn("Skipped recording failure for job={} because lock ownership changed (workerId={})",
                    job.getId(), workerId);
            return false;
        }

        if (exhausted) {
            log.error("Job exhausted retries and moved to DLQ (DEAD): job={} queue={} attemptCount={} maxRetries={}",
                    job.getId(), job.getQueueName(), attemptCount, job.getMaxRetries());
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

    public long calculateBackoffDelaySeconds(int attemptCount) {
        long baseDelay = properties.worker().baseRetryDelaySeconds();
        long maxJitter = properties.worker().maxRetryJitterSeconds();
        int exponent = Math.min(Math.max(attemptCount, 0), MAX_EXPONENT);
        long exponentialDelay = (1L << exponent) * baseDelay;
        long jitter = maxJitter > 0 ? ThreadLocalRandom.current().nextLong(maxJitter + 1) : 0L;
        return exponentialDelay + jitter;
    }
}
