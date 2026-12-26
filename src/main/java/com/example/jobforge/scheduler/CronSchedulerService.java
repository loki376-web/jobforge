package com.example.jobforge.scheduler;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import com.example.jobforge.common.DuplicateResourceException;
import com.example.jobforge.common.InvalidCronExpressionException;
import com.example.jobforge.common.JobForgeProperties;
import com.example.jobforge.common.ResourceNotFoundException;
import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobStatus;
import com.example.jobforge.worker.JobHandlerRegistry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.UUID;

@Service
public class CronSchedulerService {

    private static final String DEFAULT_QUEUE = "default";
    private static final int DEFAULT_PRIORITY = 5;
    private static final int DEFAULT_MAX_RETRIES = 3;
    private static final Logger log = LoggerFactory.getLogger(CronSchedulerService.class);

    private final CronParser cronParser = new CronParser(
            CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX)
    );

    private final CronScheduleRepository scheduleRepository;
    private final JobRepository jobRepository;
    private final JobHandlerRegistry handlerRegistry;
    private final ObjectMapper objectMapper;
    private final JobForgeProperties properties;
    private final TransactionTemplate transactionTemplate;

    public CronSchedulerService(
            CronScheduleRepository scheduleRepository,
            JobRepository jobRepository,
            JobHandlerRegistry handlerRegistry,
            ObjectMapper objectMapper,
            JobForgeProperties properties,
            TransactionTemplate transactionTemplate
    ) {
        this.scheduleRepository = scheduleRepository;
        this.jobRepository = jobRepository;
        this.handlerRegistry = handlerRegistry;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.transactionTemplate = transactionTemplate;
    }

    @Transactional
    public ScheduleResponse createSchedule(CreateScheduleRequest request) {
        String name = request.name().trim();
        if (scheduleRepository.existsByName(name)) {
            throw new DuplicateResourceException("Cron schedule already exists with name: " + name);
        }

        String jobType = request.jobType().trim();
        handlerRegistry.getRequired(jobType);

        String cronExpression = request.cronExpression().trim();
        Cron cron = parseAndValidate(cronExpression);

        String queueName = normalizeOrDefault(request.queueName(), DEFAULT_QUEUE);
        JsonNode payload = request.payload() != null ? request.payload() : objectMapper.createObjectNode();

        Instant now = Instant.now();
        Instant nextRunAt = computeNextExecution(cron, now);

        CronSchedule saved = scheduleRepository.save(new CronSchedule(
                UUID.randomUUID(),
                name,
                queueName,
                jobType,
                payload,
                cronExpression,
                true,
                nextRunAt,
                now
        ));
        log.info("Registered cron schedule name='{}' cron='{}' jobType={} queue={} nextRunAt={}",
                saved.getName(), saved.getCronExpression(), saved.getJobType(), saved.getQueueName(), saved.getNextRunAt());
        return ScheduleResponse.from(saved);
    }

    @Transactional(readOnly = true)
    public List<ScheduleResponse> listSchedules() {
        return scheduleRepository.findAllByOrderByCreatedAtDesc()
                .stream()
                .map(ScheduleResponse::from)
                .toList();
    }

    @Transactional
    public ScheduleResponse toggleSchedule(UUID id) {
        // Lock the row with FOR UPDATE to prevent lost updates against triggerDueSchedulesNow().
        CronSchedule schedule = scheduleRepository.findByIdForUpdate(id)
                .orElseThrow(() -> new ResourceNotFoundException("Cron schedule not found: " + id));
        boolean nextActive = !schedule.isActive();
        schedule.setActive(nextActive);
        if (nextActive) {
            Cron cron = parseAndValidate(schedule.getCronExpression());
            schedule.setNextRunAt(computeNextExecution(cron, Instant.now()));
        }
        log.info("Toggled cron schedule name='{}' id={} active={} nextRunAt={}",
                schedule.getName(), schedule.getId(), schedule.isActive(), schedule.getNextRunAt());
        return ScheduleResponse.from(schedule);
    }

    @Scheduled(fixedDelayString = "${jobforge.scheduler.interval-ms:5000}")
    public int triggerDueSchedules() {
        if (!properties.scheduler().enabled()) {
            return 0;
        }
        return triggerDueSchedulesNow();
    }

    public int triggerDueSchedulesNow() {
        Integer count = transactionTemplate.execute(status -> {
            List<CronSchedule> dueSchedules = scheduleRepository.lockDueSchedules(properties.scheduler().batchSize());
            if (dueSchedules.isEmpty()) {
                return 0;
            }

            Instant now = Instant.now();
            int triggered = 0;

            for (CronSchedule schedule : dueSchedules) {
                try {
                    Cron cron = parseAndValidate(schedule.getCronExpression());
                    // Guard against slight JVM-vs-DB clock lag double-firing the same slot.
                    Instant referenceTime = now.isBefore(schedule.getNextRunAt()) ? schedule.getNextRunAt() : now;
                    Instant nextRunAt = computeNextExecution(cron, referenceTime);

                    Job job = new Job(
                            UUID.randomUUID(),
                            schedule.getQueueName(),
                            schedule.getJobType(),
                            schedule.getPayload(),
                            null,
                            JobStatus.PENDING,
                            DEFAULT_PRIORITY,
                            0,
                            DEFAULT_MAX_RETRIES,
                            now,
                            now
                    );
                    jobRepository.save(job);
                    schedule.markTriggered(now, nextRunAt);
                    triggered++;

                    log.info("Triggered cron schedule name='{}' -> enqueued job={} nextRunAt={}",
                            schedule.getName(), job.getId(), nextRunAt);
                } catch (InvalidCronExpressionException ex) {
                    log.error("Deactivating cron schedule name='{}' due to invalid expression '{}': {}",
                            schedule.getName(), schedule.getCronExpression(), ex.getMessage());
                    schedule.setActive(false);
                }
            }
            return triggered;
        });
        return count != null ? count : 0;
    }

    private Cron parseAndValidate(String expression) {
        try {
            Cron cron = cronParser.parse(expression);
            cron.validate();
            return cron;
        } catch (IllegalArgumentException ex) {
            throw new InvalidCronExpressionException(
                    "Invalid cron expression '" + expression + "' (expected 5-field UNIX cron syntax): " + ex.getMessage()
            );
        }
    }

    private Instant computeNextExecution(Cron cron, Instant from) {
        ZonedDateTime base = ZonedDateTime.ofInstant(from, ZoneOffset.UTC);
        return ExecutionTime.forCron(cron)
                .nextExecution(base)
                .map(ZonedDateTime::toInstant)
                .orElseThrow(() -> new InvalidCronExpressionException(
                        "Cron expression does not produce a future execution time: " + cron.asString()
                ));
    }

    private String normalizeOrDefault(String value, String defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? defaultValue : trimmed;
    }
}
