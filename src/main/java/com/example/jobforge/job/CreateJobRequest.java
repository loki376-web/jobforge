package com.example.jobforge.job;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateJobRequest(
        @Size(max = 255, message = "queueName must not exceed 255 characters")
        String queueName,

        @NotBlank(message = "jobType is required")
        @Size(max = 255, message = "jobType must not exceed 255 characters")
        String jobType,

        JsonNode payload,

        @Size(max = 255, message = "idempotencyKey must not exceed 255 characters")
        String idempotencyKey,

        @Min(value = 0, message = "delaySeconds must be >= 0")
        Long delaySeconds,

        @Min(value = 1, message = "priority must be between 1 and 10")
        @Max(value = 10, message = "priority must be between 1 and 10")
        Integer priority,

        @Min(value = 0, message = "maxRetries must be >= 0")
        Integer maxRetries
) {
}
