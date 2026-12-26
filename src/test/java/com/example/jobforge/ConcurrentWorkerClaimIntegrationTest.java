package com.example.jobforge;

import com.example.jobforge.job.CreateJobRequest;
import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobExecutionLog;
import com.example.jobforge.job.JobExecutionLogRepository;
import com.example.jobforge.job.JobExecutionStatus;
import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobResponse;
import com.example.jobforge.job.JobStatus;
import com.example.jobforge.worker.JobExecutionContext;
import com.example.jobforge.worker.JobExecutionPersistenceService;
import com.example.jobforge.worker.JobHandler;
import com.example.jobforge.worker.JobHandlerRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class ConcurrentWorkerClaimIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private JobExecutionPersistenceService persistenceService;

    @Autowired
    private JobHandlerRegistry handlerRegistry;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobExecutionLogRepository executionLogRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void tenConcurrentWorkersClaimAndExecuteFiftyJobsExactlyOnce() throws Exception {
        final int totalJobs = 50;
        final int workerCount = 10;

        // Verify Redis Testcontainer is wired and reachable alongside PostgreSQL.
        redisTemplate.opsForValue().set("jobforge:test:ping", "ok");
        assertThat(redisTemplate.opsForValue().get("jobforge:test:ping")).isEqualTo("ok");

        for (int i = 0; i < totalJobs; i++) {
            ObjectNode payload = objectMapper.createObjectNode()
                    .put("to", "user-" + i + "@example.com")
                    .put("subject", "Concurrency test " + i)
                    .put("delayMs", 0);
            CreateJobRequest request = new CreateJobRequest(
                    "default",
                    "EMAIL_DISPATCH",
                    payload,
                    null,
                    0L,
                    (i % 10) + 1,
                    3
            );
            ResponseEntity<JobResponse> response = restTemplate.postForEntity("/api/v1/jobs", request, JobResponse.class);
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        }

        ConcurrentHashMap<UUID, AtomicInteger> claimCounts = new ConcurrentHashMap<>();
        AtomicInteger totalClaims = new AtomicInteger(0);
        CountDownLatch ready = new CountDownLatch(workerCount);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(workerCount);

        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        try {
            for (int w = 0; w < workerCount; w++) {
                final String workerId = "test-worker-" + w;
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        while (true) {
                            List<Job> claimed = persistenceService.claimBatch("default", 5, workerId);
                            if (claimed.isEmpty()) {
                                break;
                            }
                            for (Job job : claimed) {
                                claimCounts.computeIfAbsent(job.getId(), ignored -> new AtomicInteger(0))
                                        .incrementAndGet();
                                totalClaims.incrementAndGet();

                                JobHandler handler = handlerRegistry.getRequired(job.getJobType());
                                JobExecutionContext.setCurrentAttempt(job.getAttemptCount());
                                try {
                                    handler.execute(job.getPayload());
                                } finally {
                                    JobExecutionContext.clear();
                                }
                                boolean completed = persistenceService.recordSuccess(
                                        job, workerId, job.getAttemptCount(), 1L
                                );
                                assertThat(completed).isTrue();
                            }
                        }
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }

            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            pool.shutdownNow();
        }

        assertThat(totalClaims.get()).isEqualTo(totalJobs);
        assertThat(claimCounts).hasSize(totalJobs);
        assertThat(claimCounts.values())
                .allSatisfy(count -> assertThat(count.get()).isEqualTo(1));

        List<Job> allJobs = jobRepository.findAll();
        assertThat(allJobs).hasSize(totalJobs);
        assertThat(allJobs).allSatisfy(job -> assertThat(job.getStatus()).isEqualTo(JobStatus.COMPLETED));

        List<JobExecutionLog> logs = executionLogRepository.findAll();
        assertThat(logs).hasSize(totalJobs);
        assertThat(logs).allSatisfy(log -> assertThat(log.getStatus()).isEqualTo(JobExecutionStatus.SUCCESS));

        Set<UUID> loggedJobIds = logs.stream()
                .map(log -> log.getJob().getId())
                .collect(Collectors.toSet());
        assertThat(loggedJobIds).hasSize(totalJobs);
    }
}
