package com.example.jobforge.scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "cron_schedules")
public class CronSchedule {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "name", nullable = false, unique = true)
    private String name;

    @Column(name = "queue_name", nullable = false)
    private String queueName;

    @Column(name = "job_type", nullable = false)
    private String jobType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private JsonNode payload;

    @Column(name = "cron_expression", nullable = false)
    private String cronExpression;

    @Column(name = "is_active", nullable = false)
    private boolean active;

    @Column(name = "last_run_at")
    private Instant lastRunAt;

    @Column(name = "next_run_at", nullable = false)
    private Instant nextRunAt;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected CronSchedule() {
    }

    public CronSchedule(
            UUID id,
            String name,
            String queueName,
            String jobType,
            JsonNode payload,
            String cronExpression,
            boolean active,
            Instant nextRunAt,
            Instant createdAt
    ) {
        this.id = id;
        this.name = name;
        this.queueName = queueName;
        this.jobType = jobType;
        this.payload = payload;
        this.cronExpression = cronExpression;
        this.active = active;
        this.nextRunAt = nextRunAt;
        this.createdAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public String getName() {
        return name;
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

    public String getCronExpression() {
        return cronExpression;
    }

    public boolean isActive() {
        return active;
    }

    public Instant getLastRunAt() {
        return lastRunAt;
    }

    public Instant getNextRunAt() {
        return nextRunAt;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void markTriggered(Instant lastRunAt, Instant nextRunAt) {
        this.lastRunAt = lastRunAt;
        this.nextRunAt = nextRunAt;
    }

    public void setActive(boolean active) {
        this.active = active;
    }

    public void setNextRunAt(Instant nextRunAt) {
        this.nextRunAt = nextRunAt;
    }
}
