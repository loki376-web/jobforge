package com.example.jobforge.job;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface JobRepository extends JpaRepository<Job, UUID>, JpaSpecificationExecutor<Job> {

    Optional<Job> findByQueueNameAndIdempotencyKey(String queueName, String idempotencyKey);

    Page<Job> findByStatus(JobStatus status, Pageable pageable);

    Page<Job> findByStatusAndQueueName(JobStatus status, String queueName, Pageable pageable);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            INSERT INTO jobs (
                id, queue_name, job_type, payload, idempotency_key,
                status, priority, attempt_count, max_retries,
                scheduled_at, created_at
            ) VALUES (
                :id, :queueName, :jobType, CAST(:payload AS jsonb), :idempotencyKey,
                'PENDING', :priority, 0, :maxRetries,
                :scheduledAt, :createdAt
            )
            ON CONFLICT (queue_name, idempotency_key) WHERE idempotency_key IS NOT NULL
            DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("id") UUID id,
            @Param("queueName") String queueName,
            @Param("jobType") String jobType,
            @Param("payload") String payloadJson,
            @Param("idempotencyKey") String idempotencyKey,
            @Param("priority") int priority,
            @Param("maxRetries") int maxRetries,
            @Param("scheduledAt") Instant scheduledAt,
            @Param("createdAt") Instant createdAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'CANCELLED',
                visibility_timeout_at = NULL,
                locked_by = NULL
            WHERE id = :jobId
              AND status = 'PENDING'
            """, nativeQuery = true)
    int cancelPendingJob(@Param("jobId") UUID jobId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'PENDING',
                attempt_count = 0,
                scheduled_at = NOW(),
                started_at = NULL,
                completed_at = NULL,
                visibility_timeout_at = NULL,
                locked_by = NULL,
                last_error = NULL
            WHERE id = :jobId
              AND status = 'DEAD'
            """, nativeQuery = true)
    int retryDeadJob(@Param("jobId") UUID jobId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'PENDING',
                attempt_count = 0,
                scheduled_at = NOW(),
                started_at = NULL,
                completed_at = NULL,
                visibility_timeout_at = NULL,
                locked_by = NULL,
                last_error = NULL
            WHERE status = 'DEAD'
            """, nativeQuery = true)
    int retryAllDeadJobs();

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'PENDING',
                attempt_count = 0,
                scheduled_at = NOW(),
                started_at = NULL,
                completed_at = NULL,
                visibility_timeout_at = NULL,
                locked_by = NULL,
                last_error = NULL
            WHERE status = 'DEAD'
              AND queue_name = :queueName
            """, nativeQuery = true)
    int retryAllDeadJobsByQueue(@Param("queueName") String queueName);
}
