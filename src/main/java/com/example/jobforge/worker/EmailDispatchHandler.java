package com.example.jobforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class EmailDispatchHandler implements JobHandler {

    public static final String JOB_TYPE = "EMAIL_DISPATCH";
    private static final long DEFAULT_DELAY_MS = 200L;
    private static final long MAX_DELAY_MS = 60_000L;

    private static final Logger log = LoggerFactory.getLogger(EmailDispatchHandler.class);

    @Override
    public String getJobType() {
        return JOB_TYPE;
    }

    @Override
    public void execute(JsonNode payload) {
        String recipient = payload.path("to").asText("user@example.com");
        String subject = payload.path("subject").asText("JobForge Notification");
        long delayMs = clampDelay(payload.path("delayMs").asLong(DEFAULT_DELAY_MS));

        log.info("Sending email to={} subject='{}' (simulated latency={}ms)", recipient, subject, delayMs);
        sleep(delayMs);
        log.info("Email dispatched to={} subject='{}'", recipient, subject);
    }

    private long clampDelay(long delayMs) {
        return Math.max(0L, Math.min(delayMs, MAX_DELAY_MS));
    }

    private void sleep(long delayMs) {
        if (delayMs <= 0L) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("EMAIL_DISPATCH interrupted during simulated latency", ex);
        }
    }
}
