package com.example.jobforge.worker;

import com.fasterxml.jackson.databind.JsonNode;

public interface JobHandler {

    String getJobType();

    void execute(JsonNode payload);
}
