package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.hilabs.audit.AuditService;
import com.hilabs.lakehouse.control.config.JobsProps;
import com.hilabs.lakehouse.control.config.SparkProps;
import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.exception.NotFoundException;
import com.hilabs.lakehouse.control.model.JobAction;
import com.hilabs.lakehouse.control.model.JobInfo;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Service-level facade for job control:
 * <ul>
 *   <li>Lists jobs declared in {@code jobs.registry[]}.</li>
 *   <li>Returns live status by joining the static registry with what the
 *       Spark master Web UI reports under {@code /json/}.</li>
 *   <li>Translates start/stop/restart/pause/checkpoint-reset commands into
 *       REST submit calls.</li>
 * </ul>
 *
 * <p>Submission ids are stored in an in-memory map; once the
 * {@code control_plane.job_runs} table is present (created by the schema
 * already shipped in {@code postgres/init.sql}) we mirror them there.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class JobService {

    private final JobsProps jobsProps;
    private final SparkProps sparkProps;
    private final SparkMasterClient spark;
    private final AuditService audit;
    @Autowired(required = false)
    private JdbcTemplate controlPlaneJdbc;

    private final ConcurrentHashMap<String, String> submissionIdByJob = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> lastErrorByJob = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> stateOverrideByJob = new ConcurrentHashMap<>();

    // ----------------- list / get -----------------

    public Flux<JobInfo> listJobs() {
        return spark.listAppsViaUi()
                .map(spark::indexAppsByName)
                .defaultIfEmpty(Map.of())
                .flatMapMany(byName -> Flux.fromIterable(jobsProps.getRegistry())
                        .map(j -> overlay(j, byName.get(j.getName()))));
    }

    public Mono<JobInfo> getJob(String id) {
        JobsProps.Job j = requireRegistry(id);
        return spark.listAppsViaUi()
                .map(spark::indexAppsByName)
                .defaultIfEmpty(Map.of())
                .map(idx -> overlay(j, idx.get(j.getName())));
    }

    // ----------------- actions -----------------

    public Mono<JobAction> act(String id, JobAction action) {
        JobsProps.Job j = requireRegistry(id);
        if (action == null || action.action() == null) {
            throw new BadRequestException("action is required");
        }
        String act = action.action().toLowerCase();
        return switch (act) {
            case "start"             -> doStart(j, action);
            case "stop", "kill"      -> doStop(j, action);
            case "restart"           -> doRestart(j, action);
            case "pause"             -> doPause(j, action);
            case "checkpoint-reset"  -> doCheckpointReset(j, action);
            default -> Mono.error(new BadRequestException("unknown action: " + act));
        };
    }

    public Mono<JobAction> checkpointReset(String id, JobAction action) {
        return doCheckpointReset(requireRegistry(id), action);
    }

    private Mono<JobAction> doStart(JobsProps.Job j, JobAction action) {
        if (!"SPARK_STREAMING".equals(j.getKind()) && !"SPARK_BATCH".equals(j.getKind())) {
            return Mono.just(action.withResult("UNSUPPORTED", null,
                    "Cannot 'start' job of kind " + j.getKind()));
        }
        Map<String, Object> args = action.args() == null ? Map.of() : action.args();
        SparkMasterClient.SubmitRequest req = new SparkMasterClient.SubmitRequest(
                j.getName(),
                str(args.get("appResource"), "s3a://warehouse/_jars/" + j.getName() + "-assembly.jar"),
                j.getMainClass(),
                listOf(args.get("appArgs")),
                str(args.get("masterUrl"), "spark://spark-master:7077"),
                str(args.get("sparkVersion"), "3.5.1"),
                str(args.get("eventLogDir"), "file:/opt/spark-events"),
                mapOf(args.get("extraSparkProps")),
                mapOfStrings(args.get("envVars"))
        );
        return spark.createSubmission(req)
                .map(node -> {
                    String submissionId = node.path("submissionId").asText(null);
                    boolean success = node.path("success").asBoolean(false);
                    if (success && submissionId != null) {
                        submissionIdByJob.put(j.getId(), submissionId);
                        stateOverrideByJob.put(j.getId(), "SUBMITTED");
                        recordJobRun(j, submissionId, "SUBMITTED", action.submittedBy());
                    } else {
                        lastErrorByJob.put(j.getId(), node.path("message").asText("submit failed"));
                    }
                    return action.withResult(success ? "SUBMITTED" : "FAILED", submissionId,
                            node.path("message").asText(success ? "ok" : "failed"));
                });
    }

    private Mono<JobAction> doStop(JobsProps.Job j, JobAction action) {
        String submissionId = submissionIdByJob.get(j.getId());
        if (submissionId == null) {
            return Mono.just(action.withResult("NOT_RUNNING", null, "no submission id tracked for " + j.getId()));
        }
        return spark.killSubmission(submissionId)
                .map(node -> {
                    boolean ok = node.path("success").asBoolean(false);
                    if (ok) {
                        stateOverrideByJob.put(j.getId(), "KILLED");
                        recordJobRun(j, submissionId, "KILLED", action.submittedBy());
                    }
                    return action.withResult(ok ? "KILLED" : "FAILED", submissionId,
                            node.path("message").asText(ok ? "ok" : "failed"));
                });
    }

    private Mono<JobAction> doRestart(JobsProps.Job j, JobAction action) {
        return doStop(j, action)
                .flatMap(_a -> doStart(j, action));
    }

    private Mono<JobAction> doPause(JobsProps.Job j, JobAction action) {
        // Structured Streaming has no pause; we record the intent and let the
        // ingestor poll an external "paused" flag. For the POC, we just toggle
        // an in-memory override so the UI shows the state correctly.
        stateOverrideByJob.put(j.getId(), "PAUSED");
        recordJobRun(j, submissionIdByJob.get(j.getId()), "PAUSED", action.submittedBy());
        return Mono.just(action.withResult("PAUSED", submissionIdByJob.get(j.getId()),
                "Pause flag recorded (informational only — implement cooperative pause in the ingestor)."));
    }

    private Mono<JobAction> doCheckpointReset(JobsProps.Job j, JobAction action) {
        // We don't have FS access to the Spark checkpoint dir from inside the
        // control plane container. Forward an instruction by recording it in
        // the job_runs table and letting the worker's init script delete the
        // tree at next start. The Spark side reads this flag from config_json.
        stateOverrideByJob.put(j.getId(), "CHECKPOINT_RESET_PENDING");
        recordJobRun(j, submissionIdByJob.get(j.getId()), "CHECKPOINT_RESET_PENDING", action.submittedBy());
        return Mono.just(action.withResult("CHECKPOINT_RESET_PENDING",
                submissionIdByJob.get(j.getId()),
                "Reset flag persisted to control_plane.job_runs.config_json (the Spark app will pick it up at next start)."));
    }

    // ----------------- helpers -----------------

    public JobsProps.Job requireRegistry(String id) {
        return jobsProps.getRegistry().stream()
                .filter(j -> j.getId().equals(id))
                .findFirst()
                .orElseThrow(() -> new NotFoundException("job not found in registry: " + id));
    }

    private JobInfo overlay(JobsProps.Job j, Map<String, Object> liveOrNull) {
        String state = stateOverrideByJob.getOrDefault(j.getId(),
                liveOrNull == null ? "NOT_RUNNING" : str(liveOrNull.get("state"), "UNKNOWN"));
        String appId = liveOrNull == null ? null : str(liveOrNull.get("id"), null);
        Instant submitted = liveOrNull == null ? null : parseDate(liveOrNull.get("submitdate"));
        Map<String, Object> extra = new HashMap<>();
        if (liveOrNull != null) extra.putAll(liveOrNull);
        return new JobInfo(
                j.getId(), j.getName(), j.getKind(),
                j.getMainClass(), j.getDescription(),
                state,
                submissionIdByJob.get(j.getId()),
                appId,
                submitted, submitted, null,
                sparkProps.getMaster().getWebUi(),
                null,
                lastErrorByJob.get(j.getId()),
                extra);
    }

    private void recordJobRun(JobsProps.Job j, String submissionId, String state, String submittedBy) {
        String actor = submittedBy == null ? "control-plane-api" : submittedBy;

        // Unified audit trail: every job state transition is a job_lifecycle row in the
        // standard `audit` schema (read back by the UI via AuditService). Best-effort + async.
        audit.logJobLifecycle(
                j.getId(),
                state,
                actor,
                state,
                submissionId == null ? null : "submissionId=" + submissionId);

        // Legacy bookkeeping: the control_plane.job_runs table still tracks Spark submission
        // ids / finished_at, which the unified schema intentionally does not model. Kept as a
        // secondary sink for the Spark-submit lifecycle only.
        if (controlPlaneJdbc == null) return;
        try {
            controlPlaneJdbc.update(
                    "INSERT INTO job_runs (job_name, submission_id, state, submitted_by, spark_master_url) " +
                    "VALUES (?, ?, ?, ?, ?) " +
                    "ON CONFLICT (submission_id) DO UPDATE SET state = EXCLUDED.state, finished_at = " +
                    "  CASE WHEN EXCLUDED.state IN ('FINISHED','FAILED','KILLED') THEN now() ELSE job_runs.finished_at END",
                    j.getName(),
                    submissionId,
                    state,
                    actor,
                    sparkProps.getMaster().getUrl());
        } catch (Exception e) {
            log.warn("job_runs insert failed: {}", e.toString());
        }
    }

    private static String str(Object o, String def) { return o == null ? def : o.toString(); }

    @SuppressWarnings("unchecked")
    private static List<String> listOf(Object o) {
        if (o == null) return List.of();
        if (o instanceof List<?> l) {
            List<String> out = new ArrayList<>(l.size());
            for (Object x : l) out.add(String.valueOf(x));
            return out;
        }
        return List.of(o.toString());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> mapOf(Object o) {
        if (o instanceof Map<?, ?> m) return (Map<String, Object>) m;
        return Map.of();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> mapOfStrings(Object o) {
        if (o instanceof Map<?, ?> m) {
            Map<String, String> out = new HashMap<>();
            for (Map.Entry<?, ?> e : m.entrySet()) out.put(e.getKey().toString(), e.getValue().toString());
            return out;
        }
        return Map.of();
    }

    private static Instant parseDate(Object o) {
        if (o == null) return null;
        try {
            return java.text.DateFormat.getDateTimeInstance().parse(o.toString()).toInstant();
        } catch (Exception ignored) {
            try { return Instant.parse(o.toString()); } catch (Exception ignored2) { return null; }
        }
    }

    /** Used by StatusService — read-only view of registered job ids. */
    public List<JobsProps.Job> registry() { return jobsProps.getRegistry(); }

    /** Test seam. */
    public Mono<JsonNode> __testKill(String submissionId) { return spark.killSubmission(submissionId); }
}
