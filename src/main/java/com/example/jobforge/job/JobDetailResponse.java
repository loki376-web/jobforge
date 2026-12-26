package com.example.jobforge.job;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record JobDetailResponse(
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
        Instant createdAt,
        List<JobExecutionLogResponse> executionLogs
) {
    public static JobDetailResponse from(Job job, List<JobExecutionLog> logs) {
        return new JobDetailResponse(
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
                job.getCreatedAt(),
                logs.stream().map(JobExecutionLogResponse::from).toList()
        );
    }
}
