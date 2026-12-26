package com.example.jobforge.metrics;

import com.example.jobforge.common.JobForgeProperties;
import com.example.jobforge.worker.WorkerNodeState;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class WorkerHeartbeatService {

    static final String KEY_PREFIX = "jobforge:worker:";
    private static final Logger log = LoggerFactory.getLogger(WorkerHeartbeatService.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final WorkerNodeState nodeState;
    private final JobForgeProperties properties;
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);

    public WorkerHeartbeatService(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            WorkerNodeState nodeState,
            JobForgeProperties properties
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.nodeState = nodeState;
        this.properties = properties;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        publishHeartbeat();
    }

    @Scheduled(
            initialDelayString = "${jobforge.worker.heartbeat-interval-ms:10000}",
            fixedRateString = "${jobforge.worker.heartbeat-interval-ms:10000}"
    )
    public void publishHeartbeat() {
        if (!properties.worker().enabled() || shuttingDown.get()) {
            return;
        }
        String key = KEY_PREFIX + nodeState.getWorkerId();
        HeartbeatPayload payload = new HeartbeatPayload(
                nodeState.getWorkerId(),
                Instant.now(),
                nodeState.getConfiguredQueues().isEmpty() ? List.of("*") : nodeState.getConfiguredQueues(),
                nodeState.getActiveJobs(),
                nodeState.getMaxThreads()
        );
        Duration ttl = Duration.ofSeconds(properties.worker().heartbeatTtlSeconds());
        try {
            String json = objectMapper.writeValueAsString(payload);
            redisTemplate.opsForValue().set(key, json, ttl);
            log.debug("Published heartbeat workerId={} ttl={}s activeJobs={}",
                    nodeState.getWorkerId(), ttl.toSeconds(), payload.activeJobs());
        } catch (JsonProcessingException ex) {
            log.warn("Failed to serialize worker heartbeat payload for {}", nodeState.getWorkerId(), ex);
        } catch (RuntimeException ex) {
            log.warn("Failed to publish Redis heartbeat for workerId={}: {}",
                    nodeState.getWorkerId(), ex.getMessage());
        }
    }

    public List<WorkerHeartbeatResponse> listActiveWorkers() {
        try {
            Set<String> keys = scanWorkerKeys();
            if (keys.isEmpty()) {
                return List.of();
            }

            List<WorkerHeartbeatResponse> workers = new ArrayList<>(keys.size());
            for (String key : keys) {
                String json = redisTemplate.opsForValue().get(key);
                if (json == null) {
                    continue;
                }
                Long ttl = redisTemplate.getExpire(key, TimeUnit.SECONDS);
                if (ttl != null && ttl == -2L) {
                    // Expired between GET and TTL lookup.
                    continue;
                }
                long ttlSeconds = (ttl != null && ttl > 0) ? ttl : 0L;
                try {
                    HeartbeatPayload payload = objectMapper.readValue(json, HeartbeatPayload.class);
                    workers.add(new WorkerHeartbeatResponse(
                            payload.workerId(),
                            payload.lastHeartbeat(),
                            ttlSeconds,
                            payload.queues(),
                            payload.activeJobs(),
                            payload.maxThreads()
                    ));
                } catch (JsonProcessingException ex) {
                    log.warn("Skipping malformed heartbeat entry for key={}", key, ex);
                }
            }
            workers.sort(Comparator.comparing(WorkerHeartbeatResponse::workerId));
            return workers;
        } catch (RuntimeException ex) {
            log.warn("Failed to list active workers from Redis: {}", ex.getMessage());
            return List.of();
        }
    }

    /**
     * Stops further heartbeat publications and deletes this node's Redis heartbeat key.
     * Invoked by {@code WorkerEngine.shutdown()} only after in-flight jobs finish draining.
     */
    public void stopAndDeregister() {
        if (!shuttingDown.compareAndSet(false, true) || !properties.worker().enabled()) {
            return;
        }
        String key = KEY_PREFIX + nodeState.getWorkerId();
        try {
            redisTemplate.delete(key);
            log.info("Removed heartbeat key for workerId={}", nodeState.getWorkerId());
        } catch (RuntimeException ex) {
            log.warn("Failed to remove heartbeat key for workerId={}: {}",
                    nodeState.getWorkerId(), ex.getMessage());
        }
    }

    private Set<String> scanWorkerKeys() {
        Set<String> keys = new LinkedHashSet<>();
        ScanOptions options = ScanOptions.scanOptions()
                .match(KEY_PREFIX + "*")
                .count(100)
                .build();
        redisTemplate.execute((RedisCallback<Void>) connection -> {
            try (Cursor<byte[]> cursor = connection.keyCommands().scan(options)) {
                while (cursor.hasNext()) {
                    keys.add(new String(cursor.next(), StandardCharsets.UTF_8));
                }
            }
            return null;
        });
        return keys;
    }

    private record HeartbeatPayload(
            String workerId,
            Instant lastHeartbeat,
            List<String> queues,
            int activeJobs,
            int maxThreads
    ) {
    }
}
