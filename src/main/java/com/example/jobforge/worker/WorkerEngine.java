package com.example.jobforge.worker;

import com.example.jobforge.common.JobForgeProperties;
import com.example.jobforge.job.Job;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class WorkerEngine {

    private static final int MAX_ERROR_LENGTH = 4000;
    private static final Logger log = LoggerFactory.getLogger(WorkerEngine.class);

    private final JobForgeProperties properties;
    private final WorkerNodeState nodeState;
    private final JobExecutionPersistenceService persistenceService;
    private final JobHandlerRegistry handlerRegistry;
    private final ExecutorService executorService;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public WorkerEngine(
            JobForgeProperties properties,
            WorkerNodeState nodeState,
            JobExecutionPersistenceService persistenceService,
            JobHandlerRegistry handlerRegistry
    ) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.persistenceService = persistenceService;
        this.handlerRegistry = handlerRegistry;

        int threads = properties.worker().threads();
        AtomicInteger threadIndex = new AtomicInteger(1);
        this.executorService = Executors.newFixedThreadPool(threads, runnable -> {
            Thread thread = new Thread(runnable, "jobforge-worker-" + threadIndex.getAndIncrement());
            thread.setDaemon(false);
            return thread;
        });

        log.info("Initialized WorkerEngine workerId={} enabled={} threads={} batchSize={} queues={}",
                nodeState.getWorkerId(),
                properties.worker().enabled(),
                threads,
                properties.worker().batchSize(),
                nodeState.getConfiguredQueues().isEmpty() ? "ALL" : nodeState.getConfiguredQueues());
    }

    @Scheduled(fixedDelayString = "${jobforge.worker.poll-interval-ms:1000}")
    public void pollAndDispatch() {
        if (!properties.worker().enabled() || !running.get()) {
            return;
        }

        int availableSlots = nodeState.getMaxThreads() - nodeState.getActiveJobs();
        if (availableSlots <= 0) {
            return;
        }

        List<String> queues = resolveQueuesToPoll();
        for (String queue : queues) {
            if (!running.get() || availableSlots <= 0) {
                break;
            }
            int limit = Math.min(properties.worker().batchSize(), availableSlots);
            List<Job> claimedJobs = persistenceService.claimBatch(queue, limit, nodeState.getWorkerId());
            for (Job job : claimedJobs) {
                nodeState.incrementActiveJobs();
                availableSlots--;
                try {
                    executorService.execute(() -> executeClaimedJob(job));
                } catch (RuntimeException ex) {
                    nodeState.decrementActiveJobs();
                    log.error("Failed to submit claimed job={} to worker pool", job.getId(), ex);
                }
            }
        }
    }

    private List<String> resolveQueuesToPoll() {
        List<String> configured = nodeState.getConfiguredQueues();
        if (!configured.isEmpty()) {
            return configured;
        }
        return persistenceService.findDueQueueNames();
    }

    private void executeClaimedJob(Job job) {
        String workerId = nodeState.getWorkerId();
        int attemptCount = job.getAttemptCount();
        int attemptNumber = attemptCount + 1;
        long startNanos = System.nanoTime();

        try {
            log.info("Executing job={} type={} queue={} attempt={} (worker={})",
                    job.getId(), job.getJobType(), job.getQueueName(), attemptNumber, workerId);

            JobHandler handler = handlerRegistry.getRequired(job.getJobType());
            JobExecutionContext.setCurrentAttempt(attemptCount);
            handler.execute(job.getPayload());

            long durationMs = elapsedMillis(startNanos);
            persistenceService.recordSuccess(job, workerId, attemptNumber, durationMs);
            log.info("Completed job={} type={} queue={} attempt={} durationMs={}",
                    job.getId(), job.getJobType(), job.getQueueName(), attemptNumber, durationMs);
        } catch (Throwable ex) {
            long durationMs = elapsedMillis(startNanos);
            String errorMessage = formatError(ex);
            log.warn("Failed job={} type={} queue={} attempt={} durationMs={} error={}",
                    job.getId(), job.getJobType(), job.getQueueName(), attemptNumber, durationMs, ex.getMessage());
            persistenceService.recordFailure(job, workerId, attemptCount, durationMs, errorMessage);
        } finally {
            JobExecutionContext.clear();
            nodeState.decrementActiveJobs();
        }
    }

    @PreDestroy
    public void shutdown() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        long awaitSeconds = properties.worker().shutdownAwaitSeconds();
        log.info("Shutting down WorkerEngine workerId={} (waiting up to {}s for {} active jobs)",
                nodeState.getWorkerId(), awaitSeconds, nodeState.getActiveJobs());
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(awaitSeconds, TimeUnit.SECONDS)) {
                log.warn("Forcing shutdown of WorkerEngine workerId={} after {}s timeout",
                        nodeState.getWorkerId(), awaitSeconds);
                executorService.shutdownNow();
            } else {
                log.info("WorkerEngine workerId={} shut down cleanly", nodeState.getWorkerId());
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            executorService.shutdownNow();
        }
    }

    private static long elapsedMillis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    private static String formatError(Throwable ex) {
        StringWriter sw = new StringWriter();
        ex.printStackTrace(new PrintWriter(sw));
        String full = sw.toString();
        return full.length() > MAX_ERROR_LENGTH ? full.substring(0, MAX_ERROR_LENGTH) : full;
    }
}
