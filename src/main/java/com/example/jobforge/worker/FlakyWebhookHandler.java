package com.example.jobforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class FlakyWebhookHandler implements JobHandler {

    public static final String JOB_TYPE = "FLAKY_WEBHOOK";

    private static final Logger log = LoggerFactory.getLogger(FlakyWebhookHandler.class);

    @Override
    public String getJobType() {
        return JOB_TYPE;
    }

    @Override
    public void execute(JsonNode payload) {
        String url = payload.path("url").asText("https://example.com/webhook");
        int failUntilAttempt = payload.path("failUntilAttempt").asInt(0);
        int currentAttempt = JobExecutionContext.getCurrentAttempt()
                .orElseGet(() -> payload.path("attempt_count").asInt(0));

        if (currentAttempt < failUntilAttempt) {
            String message = "Simulated webhook failure for url=" + url
                    + " (attempt_count=" + currentAttempt
                    + " < failUntilAttempt=" + failUntilAttempt + ")";
            log.warn(message);
            throw new RuntimeException(message);
        }

        log.info("Webhook delivered successfully url={} (attempt_count={}, failUntilAttempt={})",
                url, currentAttempt, failUntilAttempt);
    }
}
