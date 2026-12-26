package com.example.jobforge.dlq;

import com.example.jobforge.common.PageResponse;
import com.example.jobforge.job.JobResponse;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/dlq")
@Tag(name = "Dead Letter Queue", description = "Inspect and re-enqueue DEAD jobs")
public class DlqController {

    private final DlqService dlqService;

    public DlqController(DlqService dlqService) {
        this.dlqService = dlqService;
    }

    @GetMapping
    @Operation(summary = "List DEAD jobs with failure reasons")
    public PageResponse<JobResponse> listDeadJobs(
            @RequestParam(required = false) String queueName,
            @ParameterObject
            @PageableDefault(size = 20, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable
    ) {
        return dlqService.listDeadJobs(queueName, pageable);
    }

    @PostMapping("/{jobId}/retry")
    @Operation(summary = "Reset a DEAD job back to PENDING for immediate re-execution")
    public JobResponse retryDeadJob(@PathVariable UUID jobId) {
        return dlqService.retryDeadJob(jobId);
    }

    @PostMapping("/retry-all")
    @Operation(summary = "Bulk re-enqueue all DEAD jobs, optionally filtered by queueName")
    public BulkRetryResponse retryAllDeadJobs(@RequestParam(required = false) String queueName) {
        return dlqService.retryAllDeadJobs(queueName);
    }
}
