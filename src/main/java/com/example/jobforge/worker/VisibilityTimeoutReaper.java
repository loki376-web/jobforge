package com.example.jobforge.worker;

import com.example.jobforge.common.JobForgeProperties;
import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobExecutionLog;
import com.example.jobforge.job.JobExecutionLogRepository;
import com.example.jobforge.job.JobExecutionStatus;
import com.example.jobforge.job.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
public class VisibilityTimeoutReaper {

    private static final Logger log = LoggerFactory.getLogger(VisibilityTimeoutReaper.class);

    private final JobRepository jobRepository;
    private final JobExecutionLogRepository executionLogRepository;
    private final JobForgeProperties properties;
    private final TransactionTemplate transactionTemplate;

    public VisibilityTimeoutReaper(
            JobRepository jobRepository,
            JobExecutionLogRepository executionLogRepository,
            JobForgeProperties properties,
            TransactionTemplate transactionTemplate
    ) {
        this.jobRepository = jobRepository;
        this.executionLogRepository = executionLogRepository;
        this.properties = properties;
        this.transactionTemplate = transactionTemplate;
    }

    @Scheduled(fixedDelayString = "${jobforge.reaper.interval-ms:15000}")
    public int reapStalledJobs() {
        if (!properties.reaper().enabled()) {
            return 0;
        }
        return reapExpiredJobsNow();
    }

    public int reapExpiredJobsNow() {
        Integer reaped = transactionTemplate.execute(status -> {
            List<Job> stalledJobs = jobRepository.lockExpiredRunningJobs(properties.reaper().batchSize());
            if (stalledJobs.isEmpty()) {
                return 0;
            }

            Instant now = Instant.now();
            for (Job job : stalledJobs) {
                String previousWorker = job.getLockedBy() != null ? job.getLockedBy() : "unknown";
                int attemptNumber = job.getAttemptCount() + 1;
                long durationMs = job.getStartedAt() != null
                        ? Math.max(0L, Duration.between(job.getStartedAt(), now).toMillis())
                        : 0L;
                String errorMessage = "Job execution timed out (visibility timeout expired while locked by "
                        + previousWorker + ")";

                executionLogRepository.save(new JobExecutionLog(
                        UUID.randomUUID(),
                        job,
                        attemptNumber,
                        previousWorker,
                        JobExecutionStatus.TIMED_OUT,
                        durationMs,
                        errorMessage,
                        now
                ));

                if (job.getAttemptCount() >= job.getMaxRetries()) {
                    job.markDeadAfterTimeout(now, errorMessage);
                    log.warn("Reaped stalled job={} queue={} previousWorker={} -> DEAD (retries exhausted: {}/{})",
                            job.getId(), job.getQueueName(), previousWorker, job.getAttemptCount(), job.getMaxRetries());
                } else {
                    job.requeueAfterTimeout(now, errorMessage);
                    log.warn("Reaped stalled job={} queue={} previousWorker={} -> PENDING (attempt {}/{})",
                            job.getId(), job.getQueueName(), previousWorker, job.getAttemptCount(), job.getMaxRetries());
                }
            }
            return stalledJobs.size();
        });
        return reaped != null ? reaped : 0;
    }
}
