package com.example.jobforge.dlq;

import com.example.jobforge.common.InvalidJobStateException;
import com.example.jobforge.common.PageResponse;
import com.example.jobforge.common.ResourceNotFoundException;
import com.example.jobforge.job.Job;
import com.example.jobforge.job.JobRepository;
import com.example.jobforge.job.JobResponse;
import com.example.jobforge.job.JobStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class DlqService {

    private final JobRepository jobRepository;

    public DlqService(JobRepository jobRepository) {
        this.jobRepository = jobRepository;
    }

    @Transactional(readOnly = true)
    public PageResponse<JobResponse> listDeadJobs(String queueName, Pageable pageable) {
        String normalizedQueue = normalizeNullable(queueName);
        Page<Job> page = normalizedQueue == null
                ? jobRepository.findByStatus(JobStatus.DEAD, pageable)
                : jobRepository.findByStatusAndQueueName(JobStatus.DEAD, normalizedQueue, pageable);
        return PageResponse.from(page.map(JobResponse::from));
    }

    @Transactional
    public JobResponse retryDeadJob(UUID jobId) {
        int updated = jobRepository.retryDeadJob(jobId);
        if (updated == 1) {
            Job retried = jobRepository.findById(jobId)
                    .orElseThrow(() -> new ResourceNotFoundException("Job not found: " + jobId));
            return JobResponse.from(retried);
        }

        Job existing = jobRepository.findById(jobId)
                .orElseThrow(() -> new ResourceNotFoundException("Job not found: " + jobId));
        throw new InvalidJobStateException(
                "Job " + jobId + " cannot be retried from DLQ because its status is " + existing.getStatus()
                        + " (only DEAD jobs can be retried)."
        );
    }

    @Transactional
    public BulkRetryResponse retryAllDeadJobs(String queueName) {
        String normalizedQueue = normalizeNullable(queueName);
        int retried = normalizedQueue == null
                ? jobRepository.retryAllDeadJobs()
                : jobRepository.retryAllDeadJobsByQueue(normalizedQueue);
        return new BulkRetryResponse(normalizedQueue != null ? normalizedQueue : "ALL", retried);
    }

    private String normalizeNullable(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
