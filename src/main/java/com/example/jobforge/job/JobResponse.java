package com.example.jobforge.job;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.UUID;

public record JobResponse(
        UUID id,
        String queueName,
        String jobType,
        JsonNode payload,
        String idempotencyKey,
        JobStatus status,
        int priority,
        int attemptCount,
        int maxRetries,
        Instant scheduledAt,
        Instant startedAt,
        Instant completedAt,
        Instant visibilityTimeoutAt,
        String lockedBy,
        String lastError,
        Instant createdAt
) {
    public static JobResponse from(Job job) {
        return new JobResponse(
                job.getId(),
                job.getQueueName(),
                job.getJobType(),
                job.getPayload(),
                job.getIdempotencyKey(),
                job.getStatus(),
                job.getPriority(),
                job.getAttemptCount(),
                job.getMaxRetries(),
                job.getScheduledAt(),
                job.getStartedAt(),
                job.getCompletedAt(),
                job.getVisibilityTimeoutAt(),
                job.getLockedBy(),
                job.getLastError(),
                job.getCreatedAt()
        );
    }
}
