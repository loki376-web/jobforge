package com.example.jobforge.common;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties(prefix = "jobforge")
public record JobForgeProperties(
        WorkerProperties worker,
        ReaperProperties reaper,
        SchedulerProperties scheduler
) {
    public record WorkerProperties(
            boolean enabled,
            String id,
            List<String> queues,
            int threads,
            int batchSize,
            long pollIntervalMs,
            int visibilityTimeoutSeconds,
            long baseRetryDelaySeconds,
            long maxRetryJitterSeconds,
            long shutdownAwaitSeconds,
            long heartbeatIntervalMs,
            long heartbeatTtlSeconds
    ) {
        public WorkerProperties {
            queues = queues == null ? List.of() : queues.stream()
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .toList();
            if (threads <= 0) {
                threads = 4;
            }
            if (batchSize <= 0) {
                batchSize = 10;
            }
            if (visibilityTimeoutSeconds <= 0) {
                visibilityTimeoutSeconds = 60;
            }
            if (baseRetryDelaySeconds < 0) {
                baseRetryDelaySeconds = 2;
            }
            if (maxRetryJitterSeconds < 0) {
                maxRetryJitterSeconds = 2;
            }
            if (shutdownAwaitSeconds <= 0) {
                shutdownAwaitSeconds = 30;
            }
            if (heartbeatTtlSeconds <= 0) {
                heartbeatTtlSeconds = 30;
            }
        }
    }

    public record ReaperProperties(
            boolean enabled,
            long intervalMs,
            int batchSize
    ) {
        public ReaperProperties {
            if (batchSize <= 0) {
                batchSize = 50;
            }
        }
    }

    public record SchedulerProperties(
            boolean enabled,
            long intervalMs,
            int batchSize
    ) {
        public SchedulerProperties {
            if (batchSize <= 0) {
                batchSize = 20;
            }
        }
    }
}
