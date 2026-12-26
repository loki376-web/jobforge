package com.example.jobforge.job;

import java.time.Instant;
import java.util.UUID;

public record JobExecutionLogResponse(
        UUID id,
        int attemptNumber,
        String workerId,
        JobExecutionStatus status,
        long durationMs,
        String errorMessage,
        Instant executedAt
) {
    public static JobExecutionLogResponse from(JobExecutionLog log) {
        return new JobExecutionLogResponse(
                log.getId(),
                log.getAttemptNumber(),
                log.getWorkerId(),
                log.getStatus(),
                log.getDurationMs(),
                log.getErrorMessage(),
                log.getExecutedAt()
        );
    }
}
