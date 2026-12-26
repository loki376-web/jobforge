package com.example.jobforge.scheduler;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface CronScheduleRepository extends JpaRepository<CronSchedule, UUID> {

    boolean existsByName(String name);

    List<CronSchedule> findAllByOrderByCreatedAtDesc();

    @Query(value = """
            SELECT *
            FROM cron_schedules
            WHERE id = :id
            FOR UPDATE
            """, nativeQuery = true)
    Optional<CronSchedule> findByIdForUpdate(@Param("id") UUID id);

    @Query(value = """
            SELECT *
            FROM cron_schedules
            WHERE is_active = TRUE
              AND next_run_at <= NOW()
            ORDER BY next_run_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<CronSchedule> lockDueSchedules(@Param("batchSize") int batchSize);
}
