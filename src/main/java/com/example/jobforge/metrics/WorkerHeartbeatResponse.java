package com.example.jobforge.metrics;

import java.time.Instant;
import java.util.List;

public record WorkerHeartbeatResponse(
        String workerId,
        Instant lastHeartbeat,
        long ttlSeconds,
        List<String> queues,
        int activeJobs,
        int maxThreads
) {
}
