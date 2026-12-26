package com.example.jobforge.scheduler;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/schedules")
@Tag(name = "Cron Schedules", description = "Manage recurring cron-triggered jobs")
public class ScheduleController {

    private final CronSchedulerService schedulerService;

    public ScheduleController(CronSchedulerService schedulerService) {
        this.schedulerService = schedulerService;
    }

    @PostMapping
    @Operation(summary = "Register a recurring cron job schedule (5-field UNIX cron syntax)")
    public ResponseEntity<ScheduleResponse> createSchedule(@Valid @RequestBody CreateScheduleRequest request) {
        ScheduleResponse created = schedulerService.createSchedule(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(created);
    }

    @GetMapping
    @Operation(summary = "List all cron schedules with lastRunAt and nextRunAt")
    public List<ScheduleResponse> listSchedules() {
        return schedulerService.listSchedules();
    }

    @PatchMapping("/{id}/toggle")
    @Operation(summary = "Enable or pause a recurring cron schedule")
    public ScheduleResponse toggleSchedule(@PathVariable UUID id) {
        return schedulerService.toggleSchedule(id);
    }
}
