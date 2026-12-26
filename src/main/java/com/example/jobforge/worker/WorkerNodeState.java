package com.example.jobforge.worker;

import com.example.jobforge.common.JobForgeProperties;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class WorkerNodeState {

    private final String workerId;
    private final List<String> configuredQueues;
    private final int maxThreads;
    private final AtomicInteger activeJobs = new AtomicInteger(0);

    public WorkerNodeState(JobForgeProperties properties) {
        String configuredId = properties.worker().id();
        this.workerId = (configuredId != null && !configuredId.isBlank())
                ? configuredId.trim()
                : generateWorkerId();
        this.configuredQueues = properties.worker().queues();
        this.maxThreads = properties.worker().threads();
    }

    public String getWorkerId() {
        return workerId;
    }

    public List<String> getConfiguredQueues() {
        return configuredQueues;
    }

    public int getMaxThreads() {
        return maxThreads;
    }

    public int getActiveJobs() {
        return activeJobs.get();
    }

    public void incrementActiveJobs() {
        activeJobs.incrementAndGet();
    }

    public void decrementActiveJobs() {
        activeJobs.decrementAndGet();
    }

    private static String generateWorkerId() {
        String host = "unknown";
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException ignored) {
            // Fall back to "unknown"
        }
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        return "worker-" + host + "-" + suffix;
    }
}
