# maintenance-job

Scheduled Iceberg housekeeping for the lakehouse POC. Performs `rewrite_data_files`,
`rewrite_position_delete_files`, `expire_snapshots`, `remove_orphan_files`, and
`rewrite_manifests` against tables under the `lakehouse` JDBC catalog.

## Layout

```
maintenance-job/
  build.sbt
  Dockerfile             # fat-jar + spark-submit runner image
  Dockerfile.cron        # supercronic scheduler image
  README.md
  cron/
    crontab              # supercronic schedule (every 4h / daily 02:00 / weekly Sun 03:00)
    run-maintenance.sh   # spark-submit via spark-master REST API
  docker/
    submit.sh            # ENTRYPOINT for the runtime image
  src/
    main/
      resources/
        application.conf
        logback.xml
      scala/com/hilabs/lakehouse/maintenance/
        Main.scala
        Operations.scala
        RetentionPolicy.scala
        TableSelector.scala
    test/scala/com/hilabs/lakehouse/maintenance/
        MainSpec.scala
        OperationsSpec.scala
        RetentionPolicySpec.scala
```

## CLI

```
maintenance-job --ops compact,expire,orphan --tables 'bronze\..*' --older-than 7d
```

| Flag | Default | Notes |
| --- | --- | --- |
| `--ops` | `compact,expire,orphan` | Comma list. Valid: `compact`, `rewrite-deletes`, `expire`, `orphan`, `rewrite-manifests`. |
| `--tables` | `.*` | Regex matched against `<namespace>.<table>` across `bronze` / `silver` / `gold`. |
| `--older-than` | `7d` | Floor for snapshot / orphan cutoffs. Accepts `Nd` / `Nh` / `Nm` / ISO-8601. |
| `--dry-run` | `false` | Print the plan; don't execute any Iceberg `CALL`. |

`Main` reconciles the CLI floor with `RetentionPolicy` (bronze=30d/30 snapshots,
silver=7d/10, gold=30d/20) and always picks the more conservative cutoff. Orphan
cleanup runs at `cutoff - 14d` so it never races with an in-flight commit.

## Schedule (supercronic)

| When | Ops |
| --- | --- |
| every 4h | `compact,rewrite-deletes` (`--older-than 4h`) |
| daily 02:00 UTC | `expire,orphan` (`--older-than 7d`) |
| weekly Sun 03:00 UTC | `rewrite-manifests` (gated by manifest-count threshold) |

## Local development

```bash
# build the fat jar
sbt "project maintenance-job" assembly

# dry-run against a running cluster
docker run --rm \
  --network=lakehouse_default \
  -e ICEBERG_JDBC_URL=jdbc:postgresql://postgres:5432/iceberg_catalog \
  -e ICEBERG_JDBC_USER=iceberg -e ICEBERG_JDBC_PASS=iceberg \
  -e MINIO_ENDPOINT=http://minio:9000 \
  -e MINIO_ACCESS_KEY=minio -e MINIO_SECRET_KEY=minio12345 \
  hilabs/maintenance-job:dev --dry-run --ops compact --tables 'bronze\..*'
```
