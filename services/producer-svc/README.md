# producer-svc

Datalake POC **pointer-message producer** (Java 21 / Spring Boot 3). Watches
`landing/incoming/` for inbound source drops (NPPES, DAC, Open Payments),
uploads each file to MinIO, emits a strongly-typed **pointer envelope** onto the
matching `ingest.events.*` Kafka topic, and exposes a REST **replay** endpoint
for the control plane / UI.

```
landing/incoming/<file>  ──▶ producer-svc ──▶ MinIO (landing bucket)
                                   └────────▶ Kafka ingest.events.{nppes,dac,openpayments}
                                                  (pointer envelope: s3_path, dataset_id, …)
```

The envelope shape is the cross-language contract in
`schemas/pointer-message.schema.json`; valid `dataset_id` values are in
`schemas/dataset-id.values.json`. It is consumed by `spark-apps/bronze-ingestor`.

## Build & run

```bash
# Local (requires the shared audit lib in ~/.m2 first — see note below):
mvn -B verify
mvn spring-boot:run

# Container (build context = this folder):
docker build -t hilabs/producer-svc:dev services/producer-svc
```

> **Build dependency:** this service depends on the unpublished sibling artifact
> `com.hilabs:lakehouse-audit-java` (`services/lakehouse-audit-java`). Install it
> once before building: `mvn -q -DskipTests install` in
> `services/lakehouse-audit-java`. The monorepo CI (`release-all` /
> `image-publish-all`) installs it first; see that module's README and the
> Dockerfile header for the in-image path.

## Audit

Every upload / publish / replay writes to the shared Postgres `audit_log` DB via
`AuditService` (`lakehouse-audit-java`), so the control-plane UI sees the
producer's activity in the unified audit trail. Audit is best-effort and off the
critical path — a down audit DB never blocks ingestion.

## Configuration

Driven by environment variables (matching `docker-compose.yml`):

| Env var | Purpose |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka cluster (pointer-event sink). |
| `MINIO_ENDPOINT` / `MINIO_ACCESS_KEY` / `MINIO_SECRET_KEY` | Landing-bucket upload target. |
| `LANDING_INCOMING_DIR` | Directory watched for inbound drops. |
| `AUDIT_JDBC_URL` / `AUDIT_JDBC_USER` / `AUDIT_JDBC_PASSWORD` | Postgres audit sink (blank ⇒ no-op). |

See `docs/02-design-4-streaming-orchestration.md` for where producer-svc sits in
the streaming topology and the replay contract used by the UI.
