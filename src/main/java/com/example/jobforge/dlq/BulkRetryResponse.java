package com.example.jobforge.dlq;

public record BulkRetryResponse(String queueName, int retriedCount) {
}
