package com.example.jobforge.metrics;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/metrics")
@Tag(name = "Observability", description = "Queue depths and active worker heartbeats")
public class MetricsController {

    private final MetricsService metricsService;

    public MetricsController(MetricsService metricsService) {
        this.metricsService = metricsService;
    }

    @GetMapping("/queues")
    @Operation(summary = "Return job counts grouped by queue name and status")
    public List<QueueMetricsResponse> getQueueMetrics() {
        return metricsService.getQueueMetrics();
    }

    @GetMapping("/workers")
    @Operation(summary = "List active worker nodes from Redis TTL heartbeats")
    public List<WorkerHeartbeatResponse> getActiveWorkers() {
        return metricsService.getActiveWorkers();
    }
}
