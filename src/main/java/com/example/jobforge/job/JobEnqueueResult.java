package com.example.jobforge.job;

public record JobEnqueueResult(JobResponse job, boolean created) {
}
