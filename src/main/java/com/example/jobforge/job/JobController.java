package com.example.jobforge.job;

import com.example.jobforge.common.PageResponse;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/jobs")
@Tag(name = "Jobs", description = "Job submission, inspection, listing, and cancellation")
public class JobController {

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    @PostMapping
    @Operation(summary = "Enqueue an immediate or delayed job")
    @ApiResponses({
            @ApiResponse(responseCode = "201", description = "Job created and enqueued"),
            @ApiResponse(responseCode = "200", description = "Existing job returned due to matching idempotencyKey")
    })
    public ResponseEntity<JobResponse> enqueueJob(@Valid @RequestBody CreateJobRequest request) {
        JobEnqueueResult result = jobService.enqueue(request);
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(result.job());
    }

    @GetMapping("/{jobId}")
    @Operation(summary = "Get job details and execution attempt history")
    public JobDetailResponse getJob(@PathVariable UUID jobId) {
        return jobService.getJobDetail(jobId);
    }

    @GetMapping
    @Operation(summary = "Filter paginated jobs by queueName, status, and jobType")
    public PageResponse<JobResponse> listJobs(
            @RequestParam(required = false) String queueName,
            @RequestParam(required = false) JobStatus status,
            @RequestParam(required = false) String jobType,
            @ParameterObject
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable
    ) {
        return jobService.listJobs(queueName, status, jobType, pageable);
    }

    @PostMapping("/{jobId}/cancel")
    @Operation(summary = "Cancel a PENDING job")
    public JobResponse cancelJob(@PathVariable UUID jobId) {
        return jobService.cancelJob(jobId);
    }
}
