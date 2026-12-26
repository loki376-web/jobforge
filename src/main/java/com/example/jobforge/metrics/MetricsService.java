package com.example.jobforge.metrics;

import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class MetricsService {

    private final JobRepository jobRepository;
    private final WorkerHeartbeatService heartbeatService;

    public MetricsService(JobRepository jobRepository, WorkerHeartbeatService heartbeatService) {
        this.jobRepository = jobRepository;
        this.heartbeatService = heartbeatService;
    }

    @Transactional(readOnly = true)
    public List<QueueMetricsResponse> getQueueMetrics() {
        List<Object[]> rows = jobRepository.countGroupedByQueueAndStatus();
        Map<String, MutableCounts> byQueue = new LinkedHashMap<>();

        for (Object[] row : rows) {
            String queueName = (String) row[0];
            JobStatus status = JobStatus.valueOf((String) row[1]);
            long count = ((Number) row[2]).longValue();
            byQueue.computeIfAbsent(queueName, ignored -> new MutableCounts()).add(status, count);
        }

        List<QueueMetricsResponse> result = new ArrayList<>(byQueue.size());
        for (Map.Entry<String, MutableCounts> entry : byQueue.entrySet()) {
            MutableCounts c = entry.getValue();
            result.add(new QueueMetricsResponse(
                    entry.getKey(),
                    c.pending,
                    c.running,
                    c.completed,
                    c.dead,
                    c.cancelled,
                    c.pending + c.running + c.completed + c.dead + c.cancelled
            ));
        }
        return result;
    }

    public List<WorkerHeartbeatResponse> getActiveWorkers() {
        return heartbeatService.listActiveWorkers();
    }

    private static final class MutableCounts {
        long pending;
        long running;
        long completed;
        long dead;
        long cancelled;

        void add(JobStatus status, long count) {
            switch (status) {
                case PENDING -> pending += count;
                case RUNNING -> running += count;
                case COMPLETED -> completed += count;
                case DEAD -> dead += count;
                case CANCELLED -> cancelled += count;
            }
        }
    }
}
