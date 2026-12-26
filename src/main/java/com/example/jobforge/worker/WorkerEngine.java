package com.example.jobforge.worker;

import com.example.jobforge.common.JobForgeProperties;
import com.example.jobforge.common.UnsupportedJobTypeException;
import com.example.jobforge.job.Job;
import com.example.jobforge.metrics.WorkerHeartbeatService;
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
import java.util.concurrent.locks.ReentrantReadWriteLock;

@Component
public class WorkerEngine {

    private static final int MAX_ERROR_LENGTH = 4000;
    private static final long FORCED_SHUTDOWN_GRACE_SECONDS = 5L;
    private static final Logger log = LoggerFactory.getLogger(WorkerEngine.class);

    private final JobForgeProperties properties;
    private final WorkerNodeState nodeState;
    private final JobExecutionPersistenceService persistenceService;
    private final JobHandlerRegistry handlerRegistry;
    private final WorkerHeartbeatService heartbeatService;
    private final ExecutorService executorService;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicInteger queueCursor = new AtomicInteger(0);
    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();

    public WorkerEngine(
            JobForgeProperties properties,
            WorkerNodeState nodeState,
            JobExecutionPersistenceService persistenceService,
            JobHandlerRegistry handlerRegistry,
            WorkerHeartbeatService heartbeatService
    ) {
        this.properties = properties;
        this.nodeState = nodeState;
        this.persistenceService = persistenceService;
        this.handlerRegistry = handlerRegistry;
        this.heartbeatService = heartbeatService;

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
        if (queues.isEmpty()) {
            return;
        }

        int startOffset = Math.floorMod(queueCursor.getAndIncrement(), queues.size());
        for (int i = 0; i < queues.size(); i++) {
            if (!running.get() || availableSlots <= 0) {
                break;
            }
            String queue = queues.get((startOffset + i) % queues.size());
            int limit = Math.min(properties.worker().batchSize(), availableSlots);
            List<Job> claimedJobs = persistenceService.claimBatch(queue, limit, nodeState.getWorkerId());
            for (Job job : claimedJobs) {
                if (submitClaimedJob(job)) {
                    availableSlots--;
                }
            }
        }
    }

    private boolean submitClaimedJob(Job job) {
        lifecycleLock.readLock().lock();
        boolean submitted = false;
        try {
            if (!running.get()) {
                return false;
            }
            nodeState.incrementActiveJobs();
            try {
                executorService.execute(() -> executeClaimedJob(job));
                submitted = true;
                return true;
            } catch (Throwable ex) {
                nodeState.decrementActiveJobs();
                throw ex;
            }
        } catch (RuntimeException ex) {
            log.warn("Failed to submit claimed job={} to worker pool: {}", job.getId(), ex.getMessage());
            return false;
        } finally {
            lifecycleLock.readLock().unlock();
            if (!submitted) {
                safeReleaseClaimedJob(job);
            }
        }
    }

    private void safeReleaseClaimedJob(Job job) {
        try {
            persistenceService.releaseClaimedJob(job.getId(), nodeState.getWorkerId(), job.getAttemptCount());
        } catch (RuntimeException ex) {
            log.error("Failed to release unsubmitted job={} back to PENDING", job.getId(), ex);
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
        boolean succeeded = false;
        Exception handlerFailure = null;

        try {
            log.info("Executing job={} type={} queue={} attempt={} (worker={})",
                    job.getId(), job.getJobType(), job.getQueueName(), attemptNumber, workerId);

            JobHandler handler = handlerRegistry.getRequired(job.getJobType());
            JobExecutionContext.setCurrentAttempt(attemptCount);
            handler.execute(job.getPayload());
            succeeded = true;
        } catch (Exception ex) {
            handlerFailure = ex;
        } finally {
            JobExecutionContext.clear();
        }

        long durationMs = elapsedMillis(startNanos);
        try {
            if (succeeded) {
                try {
                    persistenceService.recordSuccess(job, workerId, attemptCount, durationMs);
                    log.info("Completed job={} type={} queue={} attempt={} durationMs={}",
                            job.getId(), job.getJobType(), job.getQueueName(), attemptNumber, durationMs);
                } catch (RuntimeException ex) {
                    log.error("Handler succeeded for job={} but failed to persist COMPLETED state; "
                                    + "skipping retry recording so visibility timeout reaper can handle recovery",
                            job.getId(), ex);
                }
            } else {
                boolean retryable = !(handlerFailure instanceof UnsupportedJobTypeException);
                String errorMessage = formatError(handlerFailure);
                log.warn("Failed job={} type={} queue={} attempt={} durationMs={} retryable={} error={}",
                        job.getId(), job.getJobType(), job.getQueueName(), attemptNumber,
                        durationMs, retryable, handlerFailure.getMessage());
                try {
                    persistenceService.recordFailure(job, workerId, attemptCount, durationMs, errorMessage, retryable);
                } catch (RuntimeException ex) {
                    log.error("Failed to persist failure outcome for job={}", job.getId(), ex);
                }
            }
        } finally {
            nodeState.decrementActiveJobs();
        }
    }

    @PreDestroy
    public void shutdown() {
        lifecycleLock.writeLock().lock();
        try {
            if (!running.compareAndSet(true, false)) {
                return;
            }
            executorService.shutdown();
        } finally {
            lifecycleLock.writeLock().unlock();
        }

        long awaitSeconds = properties.worker().shutdownAwaitSeconds();
        log.info("Shutting down WorkerEngine workerId={} (waiting up to {}s for {} active jobs)",
                nodeState.getWorkerId(), awaitSeconds, nodeState.getActiveJobs());
        try {
            if (!executorService.awaitTermination(awaitSeconds, TimeUnit.SECONDS)) {
                log.warn("Forcing shutdown of WorkerEngine workerId={} after {}s timeout",
                        nodeState.getWorkerId(), awaitSeconds);
                executorService.shutdownNow();
                executorService.awaitTermination(FORCED_SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS);
            } else {
                log.info("WorkerEngine workerId={} shut down cleanly", nodeState.getWorkerId());
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            executorService.shutdownNow();
        } finally {
            heartbeatService.stopAndDeregister();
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
