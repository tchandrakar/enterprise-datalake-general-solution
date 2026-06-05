# lakehouse-audit-java

Shared audit library for the Datalake POC **Java / Spring Boot 3** services
(`producer-svc`, `control-plane-api`). It is the Java sibling of the Scala
`com.hilabs.lakehouse.common.audit.AuditLogger` used by the Spark apps — both
write to the **same** authoritative Postgres `audit` schema (database
`audit_log`) so the control-plane UI sees one unified audit trail regardless of
which runtime produced a row.

- **Group / artifact:** `com.hilabs:lakehouse-audit-java`
- **Java:** 21
- **Packaging:** plain jar (not a Spring Boot fat-jar)

## What it provides

| Bean | Purpose |
|------|---------|
| `AuditService` | The single read/write facade every service injects. |
| `auditObjectMapper` (`ObjectMapper`) | Dedicated JSR-310 mapper for JSONB payloads, isolated from the app mapper. |
| `auditDataSource` (`DataSource`, nullable) | HikariCP pool to `audit_log`, built from `AUDIT_JDBC_URL`. |
| `auditJdbcTemplate` (`JdbcTemplate`, nullable) | `JdbcTemplate` over the audit pool. |

All four are contributed by `AuditAutoConfiguration` (registered via
`META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`),
so a consumer activates the whole stack **just by adding the dependency**. Each
bean is guarded by `@ConditionalOnMissingBean`, so a service can override any of
them.

### Tables written / read (the authoritative `audit` schema)

`audit_event`, `batch_history`, `job_lifecycle`, `replay_log`,
`schema_evolution`, `merge_metrics`, `dlq_events`. POJO shapes are documented on
`AuditEvent`, `BatchRecord`, `JobLifecycleRecord`, `ReplayRecord`,
`SchemaEvolutionRecord`, `ErrorRow`.

## API

Write side — `@Async`, **best-effort, never throws to the caller**:

```java
auditService.logEvent(serviceName, eventType, severity, datasetId, tableName, payloadMap);
auditService.logBatch(serviceName, queryName, batchId, startedAt, endedAt,
                      rowsIn, rowsOut, status, error, srcSnapshotId, committedSnapshotId);
auditService.logJobLifecycle(jobId, action, actor, outcome, detail);
auditService.logReplay(datasetId, s3Path, ingestMode, eventId, actor, outcome);
auditService.logMerge(serviceName, targetTable, batchId, rowsInserted, rowsUpdated, rowsDeleted);
auditService.logSchemaEvolution(tableName, changeType, columnName, oldType, newType, detail, detectedBy);
auditService.logDlq(serviceName, sourceBronzeTable, resourceType, naturalKey, validationErrors, rawPayload);
```

> `logBatch(...)` with a failure status (`FAILED`/`ERROR`/`FATAL`) or a non-blank
> `error` automatically also writes a `BATCH_FAILED` / `ERROR` row to
> `audit_event`, so the errors feed picks it up without a second call.

Read side — **synchronous**, used by `control-plane-api` endpoints:

```java
List<BatchRecord> recentBatches(serviceName, queryName /*nullable*/, limit);
List<ErrorRow>    recentErrors(since /*nullable -> last hour*/);
List<AuditEvent>  recentEvents(since /*nullable*/, types /*nullable*/);
```

## Configuration

The audit datasource is driven by environment variables (matching the Scala lib
and the docker-compose topology). Dotted Spring keys (`audit.jdbc.url`, …) are
accepted too.

| Env var | Default | Notes |
|---------|---------|-------|
| `AUDIT_JDBC_URL` | *(empty)* | **Required to enable persistence.** e.g. `jdbc:postgresql://postgres:5432/audit_log`. Blank ⇒ audit is a logged no-op. |
| `AUDIT_JDBC_USER` | `audit` | |
| `AUDIT_JDBC_PASSWORD` | `audit_change_me` | |
| `AUDIT_POOL_SIZE` | `2` | Hikari `maximumPoolSize`. |
| `AUDIT_CONNECT_TIMEOUT_MS` | `5000` | Hikari `connectionTimeout`. |
| `AUDIT_ENABLED` | `true` | `false`/`0`/`no`/`off` ⇒ sink disabled. |

The pool is built with `initializationFailTimeout = -1`, so **a down audit DB
never blocks application startup**. If `AUDIT_JDBC_URL` is blank, `AuditService`
is still created with a `null` template and every call becomes a logged no-op —
audit is strictly off the critical path of ingestion and job control.

### Async

`AuditAutoConfiguration` is annotated `@EnableAsync`, so the `@Async` write
methods run off-thread even if the consuming app has not enabled async itself.
(`producer-svc` already declares `@EnableAsync`; the duplicate is harmless.)

## Using it from another module in this repo

This module is **not** part of a Maven reactor (the services are independent
Boot apps), so consumers depend on it as an installed artifact. Build & install
to the local `~/.m2` once:

```bash
cd services/lakehouse-audit-java
mvn -q -DskipTests install
```

Then add to the consumer `pom.xml`:

```xml
<dependency>
  <groupId>com.hilabs</groupId>
  <artifactId>lakehouse-audit-java</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

`producer-svc` and `control-plane-api` already declare this dependency.

> The Docker images build each service in isolation; their Dockerfiles must
> `mvn install` this module into the build's local repository before packaging
> the service (or the future monorepo build installs it first). See task #18/#19.

## Test

```bash
cd services/lakehouse-audit-java
mvn -q test
```

`AuditServiceTest` covers the write side against a **mocked** `JdbcTemplate`
(asserting SQL + the `BATCH_FAILED` side-effect + the no-op-when-disabled
contract) and the read side against an in-memory **H2** database (PostgreSQL
compatibility mode) to round-trip the row mappers.
