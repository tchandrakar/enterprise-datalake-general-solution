# control-plane-api

Datalake POC **control-plane API** (Java 21 / Spring Boot 3, reactive WebFlux).
The single backend the `pipeline-status-ui` talks to. One deployable jar / image.

It exposes the whole control surface over REST:

- **Topology + DAG status** — `/api/v1/topology`, `/api/v1/status`, per-node
  batches / errors / metrics.
- **Iceberg catalog browse** — namespaces, tables, schema, sample rows,
  snapshot list (time-travel).
- **Trino query passthrough** — `POST /api/v1/query`.
- **Spark job control** — start / stop / restart via the Spark Master REST API.
- **Kafka** — topic admin / peek / lag.
- **Ingestion replay** — `POST /api/v1/ingest/replay` (delegates to producer-svc).
- **Events** — `GET /api/v1/events?since=` feed that backs the UI's browser push
  notifications.
- **Metrics ingest** — Spark drivers push `StreamingQueryProgress` to
  `/internal/metrics/progress`; the UI reads it back as live throughput / lag.

The full endpoint catalog is in `docs/02-design-3-control-plane-backend-api.md`;
the UI's expected data contract is mirrored in
`services/pipeline-status-ui/README.md`.

## Topology registry

The DAG the UI renders comes from this service's `topology.json` + `jobs[]`
registry, with one node per pipeline element (producer → Kafka topics → bronze
tables → the seven silver-fhir tables → the five gold marts → Trino). It is kept
in sync with `docker-compose.yml` so every running container has a node.

## Build & run

```bash
# Local (install the shared audit lib into ~/.m2 first — see note below):
mvn -B verify
mvn spring-boot:run

# Container (build context = this folder):
docker build -t hilabs/control-plane-api:dev services/control-plane-api
```

> **Build dependency:** depends on the unpublished sibling artifact
> `com.hilabs:lakehouse-audit-java` (`services/lakehouse-audit-java`). Install it
> once with `mvn -q -DskipTests install` in that module before building here.
> The `read` side of `AuditService` powers the batches / errors / events
> endpoints; the `write` side records job-control actions.

## Configuration

Driven by environment variables (matching `docker-compose.yml`):

| Env var | Purpose |
| --- | --- |
| `ICEBERG_JDBC_URL` / `ICEBERG_JDBC_USER` / `ICEBERG_JDBC_PASS` | Iceberg JDBC catalog (browse). |
| `TRINO_URL` | Trino coordinator for query passthrough. |
| `SPARK_MASTER_REST_URL` | Spark Master REST endpoint for job control. |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka admin / peek / lag. |
| `PRODUCER_SVC_URL` | producer-svc base URL for replay delegation. |
| `AUDIT_JDBC_URL` / `AUDIT_JDBC_USER` / `AUDIT_JDBC_PASSWORD` | Postgres audit (read+write). |

> Audit logging for job-action rows already persists to Postgres, and
> `/internal/metrics/progress` already accepts Spark driver pushes — reconcile
> with these rather than duplicating sinks.
