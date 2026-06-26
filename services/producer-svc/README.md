# producer-svc

Datalake POC **pointer-message producer** (Scala 3 / Play Framework 3.0). Watches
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
`conf/schemas/pointer-message.schema.json`. It is consumed by
`spark-apps/bronze-ingestor`.

## Endpoints

| Method & path | Purpose |
| --- | --- |
| `POST /api/v1/replay` | Re-emit a pointer for an object already in S3 (control-plane backfill). |
| `GET /api/v1/status` | Watcher loop state + last-N published events. |
| `GET /api/v1/pending` | Pending drops (empty — the watcher processes synchronously). |
| `GET /actuator/health` | `{"status":"UP"}` health probe (compose / Makefile). |

## Build & run

Part of the sbt multi-project build at `services/` (depends on the sibling
`lakehouse-audit` module via `dependsOn`, so build from `services/`):

```bash
cd services
sbt producerSvc/run          # dev mode (default port 8090)
sbt producerSvc/test         # unit tests
sbt producerSvc/stage        # produce a runnable dist under producer-svc/target/universal/stage

# Container (build context = services/, NOT this folder):
docker build -t hilabs/producer-svc:dev -f services/producer-svc/Dockerfile services
```

## Configuration

`conf/application.conf` is HOCON with `${?ENV}` overrides. The filename→dataset
mapping (`producer.dataset-mapping`) and the dataset→topic table
(`producer.topics`) are fully config-driven — onboard a new dataset by editing
those blocks, no code change. (The one HiLabs-specific bit is the `dataset_id`
enum inside `pointer-message.schema.json`; an enterprise deployment would extend
or relax that enum.)

| Env var | Purpose |
| --- | --- |
| `LANDING_INCOMING_ROOT` / `PRODUCER_WATCH_DIR` | Directory watched for inbound drops. |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka cluster (pointer-event sink). |
| `S3_ENDPOINT` / `S3_ACCESS_KEY` / `S3_SECRET_KEY` / `S3_LANDING_BUCKET` | MinIO landing-bucket target. |
| `AUDIT_JDBC_URL` / `AUDIT_JDBC_USER` / `AUDIT_JDBC_PASSWORD` | Postgres audit sink (blank ⇒ no-op). |
| `HTTP_PORT` | HTTP listen port (default `8090`). |
| `APPLICATION_SECRET` | Play application secret (set in real deployments). |

## Audit

Every publish / replay / quarantine writes to the shared Postgres `audit_log` DB
via `AuditService` (`lakehouse-audit`), built env-first from `AUDIT_*` through
`AuditDatabase.fromEnv()`. Audit is best-effort and off the critical path — a
down audit DB never blocks ingestion.

See `docs/02-design-4-streaming-orchestration.md` for where producer-svc sits in
the streaming topology and the replay contract used by the UI.
