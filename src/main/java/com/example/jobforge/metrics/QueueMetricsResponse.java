package com.example.jobforge.metrics;

public record QueueMetricsResponse(
        String queueName,
        long pending,
        long running,
        long completed,
        long dead,
        long cancelled,
        long total
) {
}
