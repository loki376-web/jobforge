package com.example.jobforge.worker;

import java.util.OptionalInt;

/**
 * Holds per-thread execution metadata for the currently running job attempt
 * without polluting the {@link JobHandler#execute(com.fasterxml.jackson.databind.JsonNode)} contract.
 */
public final class JobExecutionContext {

    private static final ThreadLocal<Integer> CURRENT_ATTEMPT = new ThreadLocal<>();

    private JobExecutionContext() {
    }

    public static void setCurrentAttempt(int attemptCount) {
        CURRENT_ATTEMPT.set(attemptCount);
    }

    public static OptionalInt getCurrentAttempt() {
        Integer value = CURRENT_ATTEMPT.get();
        return value != null ? OptionalInt.of(value) : OptionalInt.empty();
    }

    public static void clear() {
        CURRENT_ATTEMPT.remove();
    }
}
