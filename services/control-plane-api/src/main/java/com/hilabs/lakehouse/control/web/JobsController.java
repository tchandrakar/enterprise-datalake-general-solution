package com.hilabs.lakehouse.control.web;

import com.hilabs.lakehouse.control.model.JobAction;
import com.hilabs.lakehouse.control.model.JobInfo;
import com.hilabs.lakehouse.control.service.JobService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/jobs")
@RequiredArgsConstructor
public class JobsController {

    private final JobService jobs;

    @GetMapping
    public Flux<JobInfo> list() {
        return jobs.listJobs();
    }

    @GetMapping("/{id}")
    public Mono<JobInfo> get(@PathVariable String id) {
        return jobs.getJob(id);
    }

    @PostMapping("/{id}/start")
    public Mono<JobAction> start(@PathVariable String id,
                                 @RequestBody(required = false) JobAction action) {
        return jobs.act(id, withDefault(action, "start"));
    }

    @PostMapping("/{id}/stop")
    public Mono<JobAction> stop(@PathVariable String id,
                                @RequestBody(required = false) JobAction action) {
        return jobs.act(id, withDefault(action, "stop"));
    }

    @PostMapping("/{id}/pause")
    public Mono<JobAction> pause(@PathVariable String id,
                                 @RequestBody(required = false) JobAction action) {
        return jobs.act(id, withDefault(action, "pause"));
    }

    @PostMapping("/{id}/restart")
    public Mono<JobAction> restart(@PathVariable String id,
                                   @RequestBody(required = false) JobAction action) {
        return jobs.act(id, withDefault(action, "restart"));
    }

    @PostMapping("/{id}/checkpoint/reset")
    public Mono<JobAction> resetCheckpoint(@PathVariable String id,
                                           @Valid @RequestBody(required = false) JobAction action) {
        return jobs.checkpointReset(id, withDefault(action, "checkpoint-reset"));
    }

    private static JobAction withDefault(JobAction provided, String action) {
        if (provided != null && provided.action() != null && !provided.action().isBlank()) {
            return provided;
        }
        Map<String, Object> args = provided == null || provided.args() == null
                ? Map.of() : provided.args();
        return new JobAction(action,
                provided == null ? null : provided.reason(),
                provided == null ? null : provided.submittedBy(),
                args,
                null, null, null, null);
    }
}
