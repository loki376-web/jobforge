package com.example.jobforge.worker;

import com.example.jobforge.common.UnsupportedJobTypeException;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
public class JobHandlerRegistry {

    private final Map<String, JobHandler> handlersByType;
    private final List<String> supportedJobTypes;

    public JobHandlerRegistry(List<JobHandler> handlers) {
        Map<String, JobHandler> map = new LinkedHashMap<>();
        for (JobHandler handler : handlers) {
            String jobType = handler.getJobType();
            if (map.put(jobType, handler) != null) {
                throw new IllegalStateException("Duplicate JobHandler registered for jobType: " + jobType);
            }
        }
        this.handlersByType = Collections.unmodifiableMap(map);
        this.supportedJobTypes = map.keySet().stream().sorted().toList();
    }

    public JobHandler getRequired(String jobType) {
        JobHandler handler = handlersByType.get(jobType);
        if (handler == null) {
            throw new UnsupportedJobTypeException(jobType, supportedJobTypes);
        }
        return handler;
    }

    public boolean supports(String jobType) {
        return handlersByType.containsKey(jobType);
    }

    public List<String> getSupportedJobTypes() {
        return supportedJobTypes;
    }
}
