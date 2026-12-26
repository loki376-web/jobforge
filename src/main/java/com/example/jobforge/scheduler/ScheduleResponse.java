package com.example.jobforge.scheduler;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.UUID;

public record ScheduleResponse(
        UUID id,
        String name,
        String queueName,
        String jobType,
        JsonNode payload,
        String cronExpression,
        boolean active,
        Instant lastRunAt,
        Instant nextRunAt,
        Instant createdAt
) {
    public static ScheduleResponse from(CronSchedule schedule) {
        return new ScheduleResponse(
                schedule.getId(),
                schedule.getName(),
                schedule.getQueueName(),
                schedule.getJobType(),
                schedule.getPayload(),
                schedule.getCronExpression(),
                schedule.isActive(),
                schedule.getLastRunAt(),
                schedule.getNextRunAt(),
                schedule.getCreatedAt()
        );
    }
}
