package com.example.jobforge.common;

import java.util.List;

public class UnsupportedJobTypeException extends RuntimeException {

    private final List<String> supportedJobTypes;

    public UnsupportedJobTypeException(String jobType, List<String> supportedJobTypes) {
        super("Unsupported job type '" + jobType + "'. Supported types: " + supportedJobTypes);
        this.supportedJobTypes = List.copyOf(supportedJobTypes);
    }

    public List<String> getSupportedJobTypes() {
        return supportedJobTypes;
    }
}
