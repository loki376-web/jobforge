package com.example.jobforge.scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateScheduleRequest(
        @NotBlank(message = "name is required")
        @Size(max = 255, message = "name must not exceed 255 characters")
        String name,

        @Size(max = 255, message = "queueName must not exceed 255 characters")
        String queueName,

        @NotBlank(message = "jobType is required")
        @Size(max = 255, message = "jobType must not exceed 255 characters")
        String jobType,

        JsonNode payload,

        @NotBlank(message = "cronExpression is required")
        @Size(max = 255, message = "cronExpression must not exceed 255 characters")
        String cronExpression
) {
}
