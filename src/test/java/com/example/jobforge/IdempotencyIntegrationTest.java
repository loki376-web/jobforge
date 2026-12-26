package com.example.jobforge;

import com.example.jobforge.job.CreateJobRequest;
import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class IdempotencyIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void concurrentDuplicateSubmissionsCreateExactlyOneJobRow() throws Exception {
        final int requestCount = 10;
        CreateJobRequest request = new CreateJobRequest(
                "emails",
                "EMAIL_DISPATCH",
                objectMapper.createObjectNode().put("to", "idem@example.com").put("delayMs", 0),
                "order-confirmation-12345",
                0L,
                5,
                3
        );

        CountDownLatch ready = new CountDownLatch(requestCount);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<JobResponse>>> futures = new ArrayList<>();
        UUID firstJobId;

        ExecutorService pool = Executors.newFixedThreadPool(requestCount);
        try {
            for (int i = 0; i < requestCount; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return restTemplate.postForEntity("/api/v1/jobs", request, JobResponse.class);
                }));
            }

            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<ResponseEntity<JobResponse>> responses = new ArrayList<>();
            for (Future<ResponseEntity<JobResponse>> future : futures) {
                ResponseEntity<JobResponse> response = future.get(15, TimeUnit.SECONDS);
                assertThat(response.getStatusCode()).isIn(HttpStatus.CREATED, HttpStatus.OK);
                assertThat(response.getBody()).isNotNull();
                responses.add(response);
            }

            long createdCount = responses.stream()
                    .filter(r -> r.getStatusCode() == HttpStatus.CREATED)
                    .count();
            long okCount = responses.stream()
                    .filter(r -> r.getStatusCode() == HttpStatus.OK)
                    .count();
            Set<UUID> returnedIds = responses.stream()
                    .map(r -> r.getBody().id())
                    .collect(Collectors.toSet());

            assertThat(createdCount).isEqualTo(1);
            assertThat(okCount).isEqualTo(requestCount - 1);
            assertThat(returnedIds).hasSize(1);
            firstJobId = returnedIds.iterator().next();
            assertThat(jobRepository.count()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }

        // Same idempotency key on a different queue creates a distinct job
        CreateJobRequest otherQueueRequest = new CreateJobRequest(
                "priority-emails",
                "EMAIL_DISPATCH",
                objectMapper.createObjectNode().put("to", "idem@example.com").put("delayMs", 0),
                "order-confirmation-12345",
                0L,
                5,
                3
        );
        ResponseEntity<JobResponse> otherQueueResp = restTemplate.postForEntity(
                "/api/v1/jobs", otherQueueRequest, JobResponse.class
        );
        assertThat(otherQueueResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(otherQueueResp.getBody()).isNotNull();
        assertThat(otherQueueResp.getBody().id()).isNotEqualTo(firstJobId);
        assertThat(jobRepository.count()).isEqualTo(2);
    }
}
