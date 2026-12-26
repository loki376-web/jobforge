package com.example.jobforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class ReportGenerationHandler implements JobHandler {

    public static final String JOB_TYPE = "REPORT_GENERATION";
    private static final long DEFAULT_DELAY_MS = 500L;
    private static final long MAX_DELAY_MS = 60_000L;

    private static final Logger log = LoggerFactory.getLogger(ReportGenerationHandler.class);

    @Override
    public String getJobType() {
        return JOB_TYPE;
    }

    @Override
    public void execute(JsonNode payload) {
        String reportName = payload.path("reportName").asText("monthly-summary");
        long delayMs = clampDelay(payload.path("delayMs").asLong(DEFAULT_DELAY_MS));

        log.info("Generating report='{}' (simulated work={}ms)", reportName, delayMs);
        sleep(delayMs);
        log.info("Report generated report='{}'", reportName);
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
            throw new IllegalStateException("REPORT_GENERATION interrupted during simulated work", ex);
        }
    }
}
