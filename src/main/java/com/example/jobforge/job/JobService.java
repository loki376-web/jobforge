package com.example.jobforge.job;

import com.example.jobforge.common.InvalidJobStateException;
import com.example.jobforge.common.PageResponse;
import com.example.jobforge.common.ResourceNotFoundException;
import com.example.jobforge.worker.JobHandlerRegistry;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.persistence.criteria.Predicate;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class JobService {

    private static final String DEFAULT_QUEUE = "default";
    private static final int DEFAULT_PRIORITY = 5;
    private static final int DEFAULT_MAX_RETRIES = 3;

    private final JobRepository jobRepository;
    private final JobExecutionLogRepository executionLogRepository;
    private final JobHandlerRegistry handlerRegistry;
    private final ObjectMapper objectMapper;

    public JobService(
            JobRepository jobRepository,
            JobExecutionLogRepository executionLogRepository,
            JobHandlerRegistry handlerRegistry,
            ObjectMapper objectMapper
    ) {
        this.jobRepository = jobRepository;
        this.executionLogRepository = executionLogRepository;
        this.handlerRegistry = handlerRegistry;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public JobEnqueueResult enqueue(CreateJobRequest request) {
        String jobType = request.jobType().trim();
        handlerRegistry.getRequired(jobType);

        String queueName = normalizeOrDefault(request.queueName(), DEFAULT_QUEUE);
        String idempotencyKey = normalizeNullable(request.idempotencyKey());
        JsonNode payload = request.payload() != null ? request.payload() : objectMapper.createObjectNode();
        int priority = request.priority() != null ? request.priority() : DEFAULT_PRIORITY;
        int maxRetries = request.maxRetries() != null ? request.maxRetries() : DEFAULT_MAX_RETRIES;
        long delaySeconds = request.delaySeconds() != null ? request.delaySeconds() : 0L;

        // Use PostgreSQL's clock so immediate jobs are never delayed past claimBatch's NOW()
        // due to host/container clock skew.
        Instant now = jobRepository.currentDbTime();
        Instant scheduledAt = now.plusSeconds(delaySeconds);
        UUID id = UUID.randomUUID();

        if (idempotencyKey == null) {
            Job saved = jobRepository.save(new Job(
                    id,
                    queueName,
                    jobType,
                    payload,
                    null,
                    JobStatus.PENDING,
                    priority,
                    0,
                    maxRetries,
                    scheduledAt,
                    now
            ));
            return new JobEnqueueResult(JobResponse.from(saved), true);
        }

        String payloadJson = serializePayload(payload);
        int inserted = jobRepository.insertIfAbsent(
                id,
                queueName,
                jobType,
                payloadJson,
                idempotencyKey,
                priority,
                maxRetries,
                scheduledAt,
                now
        );

        if (inserted == 1) {
            Job created = jobRepository.findById(id)
                    .orElseThrow(() -> new IllegalStateException("Newly inserted job not found: " + id));
            return new JobEnqueueResult(JobResponse.from(created), true);
        }

        Job existing = jobRepository.findByQueueNameAndIdempotencyKey(queueName, idempotencyKey)
                .orElseThrow(() -> new IllegalStateException(
                        "Existing job not found after idempotency conflict for queue='"
                                + queueName + "', key='" + idempotencyKey + "'"
                ));
        return new JobEnqueueResult(JobResponse.from(existing), false);
    }

    @Transactional(readOnly = true)
    public JobDetailResponse getJobDetail(UUID jobId) {
        Job job = jobRepository.findById(jobId)
                .orElseThrow(() -> new ResourceNotFoundException("Job not found: " + jobId));
        List<JobExecutionLog> logs = executionLogRepository.findByJobIdOrderByExecutedAtAscAttemptNumberAsc(jobId);
        return JobDetailResponse.from(job, logs);
    }

    @Transactional(readOnly = true)
    public PageResponse<JobResponse> listJobs(String queueName, JobStatus status, String jobType, Pageable pageable) {
        String normalizedQueue = normalizeNullable(queueName);
        String normalizedType = normalizeNullable(jobType);

        Specification<Job> spec = (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (normalizedQueue != null) {
                predicates.add(cb.equal(root.get("queueName"), normalizedQueue));
            }
            if (status != null) {
                predicates.add(cb.equal(root.get("status"), status));
            }
            if (normalizedType != null) {
                predicates.add(cb.equal(root.get("jobType"), normalizedType));
            }
            return cb.and(predicates.toArray(Predicate[]::new));
        };

        Page<JobResponse> page = jobRepository.findAll(spec, pageable).map(JobResponse::from);
        return PageResponse.from(page);
    }

    @Transactional
    public JobResponse cancelJob(UUID jobId) {
        int updated = jobRepository.cancelPendingJob(jobId);
        if (updated == 1) {
            Job cancelled = jobRepository.findById(jobId)
                    .orElseThrow(() -> new ResourceNotFoundException("Job not found: " + jobId));
            return JobResponse.from(cancelled);
        }

        Job existing = jobRepository.findById(jobId)
                .orElseThrow(() -> new ResourceNotFoundException("Job not found: " + jobId));
        throw new InvalidJobStateException(
                "Job " + jobId + " cannot be cancelled because its status is " + existing.getStatus()
                        + " (only PENDING jobs can be cancelled)."
        );
    }

    private String serializePayload(JsonNode payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Failed to serialize job payload as JSON", ex);
        }
    }

    private String normalizeOrDefault(String value, String defaultValue) {
        String normalized = normalizeNullable(value);
        return normalized != null ? normalized : defaultValue;
    }

    private String normalizeNullable(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
