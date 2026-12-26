package com.example.jobforge.job;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "jobs")
public class Job {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "queue_name", nullable = false)
    private String queueName;

    @Column(name = "job_type", nullable = false)
    private String jobType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private JsonNode payload;

    @Column(name = "idempotency_key")
    private String idempotencyKey;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private JobStatus status;

    @Column(name = "priority", nullable = false)
    private int priority;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries;

    @Column(name = "scheduled_at", nullable = false)
    private Instant scheduledAt;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "visibility_timeout_at")
    private Instant visibilityTimeoutAt;

    @Column(name = "locked_by")
    private String lockedBy;

    @Column(name = "last_error", columnDefinition = "text")
    private String lastError;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected Job() {
    }

    public Job(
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
            Instant createdAt
    ) {
        this.id = id;
        this.queueName = queueName;
        this.jobType = jobType;
        this.payload = payload;
        this.idempotencyKey = idempotencyKey;
        this.status = status;
        this.priority = priority;
        this.attemptCount = attemptCount;
        this.maxRetries = maxRetries;
        this.scheduledAt = scheduledAt;
        this.createdAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public String getQueueName() {
        return queueName;
    }

    public String getJobType() {
        return jobType;
    }

    public JsonNode getPayload() {
        return payload;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public JobStatus getStatus() {
        return status;
    }

    public int getPriority() {
        return priority;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public Instant getVisibilityTimeoutAt() {
        return visibilityTimeoutAt;
    }

    public String getLockedBy() {
        return lockedBy;
    }

    public String getLastError() {
        return lastError;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void requeueAfterTimeout(Instant scheduledAt, String errorMessage) {
        this.status = JobStatus.PENDING;
        this.attemptCount = this.attemptCount + 1;
        this.scheduledAt = scheduledAt;
        this.visibilityTimeoutAt = null;
        this.lockedBy = null;
        this.lastError = errorMessage;
    }

    public void markDeadAfterTimeout(Instant completedAt, String errorMessage) {
        this.status = JobStatus.DEAD;
        this.completedAt = completedAt;
        this.visibilityTimeoutAt = null;
        this.lockedBy = null;
        this.lastError = errorMessage;
    }
}
