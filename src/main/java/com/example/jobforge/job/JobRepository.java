package com.example.jobforge.job;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobRepository extends JpaRepository<Job, UUID>, JpaSpecificationExecutor<Job> {

    Optional<Job> findByQueueNameAndIdempotencyKey(String queueName, String idempotencyKey);

    Page<Job> findByStatus(JobStatus status, Pageable pageable);

    Page<Job> findByStatusAndQueueName(JobStatus status, String queueName, Pageable pageable);

    @Query(value = """
            SELECT DISTINCT queue_name
            FROM jobs
            WHERE status = 'PENDING'
              AND scheduled_at <= NOW()
            ORDER BY queue_name ASC
            """, nativeQuery = true)
    List<String> findDueQueueNames();

    @Query(value = """
            WITH claimed AS (
                SELECT id
                FROM jobs
                WHERE queue_name = :queue
                  AND status = 'PENDING'
                  AND scheduled_at <= NOW()
                ORDER BY priority ASC, scheduled_at ASC
                LIMIT :batchSize
                FOR UPDATE SKIP LOCKED
            )
            UPDATE jobs j
            SET status = 'RUNNING',
                locked_by = :workerId,
                started_at = NOW(),
                visibility_timeout_at = NOW() + make_interval(secs => CAST(:visibilityTimeoutSeconds AS double precision))
            FROM claimed c
            WHERE j.id = c.id
            RETURNING j.*
            """, nativeQuery = true)
    List<Job> claimBatch(
            @Param("queue") String queue,
            @Param("batchSize") int batchSize,
            @Param("workerId") String workerId,
            @Param("visibilityTimeoutSeconds") double visibilityTimeoutSeconds
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'COMPLETED',
                completed_at = :completedAt,
                visibility_timeout_at = NULL,
                locked_by = NULL,
                last_error = NULL
            WHERE id = :jobId
              AND status = 'RUNNING'
              AND locked_by = :workerId
              AND attempt_count = :expectedAttemptCount
            """, nativeQuery = true)
    int markCompleted(
            @Param("jobId") UUID jobId,
            @Param("workerId") String workerId,
            @Param("expectedAttemptCount") int expectedAttemptCount,
            @Param("completedAt") Instant completedAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'PENDING',
                attempt_count = :nextAttemptCount,
                scheduled_at = :nextScheduledAt,
                visibility_timeout_at = NULL,
                locked_by = NULL,
                last_error = :lastError
            WHERE id = :jobId
              AND status = 'RUNNING'
              AND locked_by = :workerId
              AND attempt_count = :expectedAttemptCount
            """, nativeQuery = true)
    int markFailedForRetry(
            @Param("jobId") UUID jobId,
            @Param("workerId") String workerId,
            @Param("expectedAttemptCount") int expectedAttemptCount,
            @Param("nextAttemptCount") int nextAttemptCount,
            @Param("nextScheduledAt") Instant nextScheduledAt,
            @Param("lastError") String lastError
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'DEAD',
                completed_at = :completedAt,
                visibility_timeout_at = NULL,
                locked_by = NULL,
                last_error = :lastError
            WHERE id = :jobId
              AND status = 'RUNNING'
              AND locked_by = :workerId
              AND attempt_count = :expectedAttemptCount
            """, nativeQuery = true)
    int markDead(
            @Param("jobId") UUID jobId,
            @Param("workerId") String workerId,
            @Param("expectedAttemptCount") int expectedAttemptCount,
            @Param("completedAt") Instant completedAt,
            @Param("lastError") String lastError
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET status = 'PENDING',
                visibility_timeout_at = NULL,
                locked_by = NULL
            WHERE id = :jobId
              AND status = 'RUNNING'
              AND locked_by = :workerId
              AND attempt_count = :expectedAttemptCount
            """, nativeQuery = true)
    int releaseClaimedJob(
            @Param("jobId") UUID jobId,
            @Param("workerId") String workerId,
            @Param("expectedAttemptCount") int expectedAttemptCount
    );

    @Query(value = """
            SELECT *
            FROM jobs
            WHERE status = 'RUNNING'
              AND visibility_timeout_at < NOW()
            ORDER BY visibility_timeout_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Job> lockExpiredRunningJobs(@Param("batchSize") int batchSize);

    @Query(value = "SELECT NOW()", nativeQuery = true)
    Instant currentDbTime();

    @Query(value = """
            SELECT queue_name, status, COUNT(*)
            FROM jobs
            GROUP BY queue_name, status
            ORDER BY queue_name ASC
            """, nativeQuery = true)
    List<Object[]> countGroupedByQueueAndStatus();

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
