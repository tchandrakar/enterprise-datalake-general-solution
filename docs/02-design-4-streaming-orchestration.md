# streaming-orchestration

# Streaming-Only Orchestration Design: Bronze / Silver / Gold

## App skeleton (Scala 2.13 / Spark 3.5)

### Common SparkSession builder (shared library `lakehouse-common`)

```scala
package com.hilabs.lakehouse.common

import org.apache.spark.sql.SparkSession

object LakehouseSession {
  def build(appName: String, extraConf: Map[String, String] = Map.empty): SparkSession = {
    val builder = SparkSession.builder()
      .appName(appName)
      // Iceberg JDBC catalog
      .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.lakehouse.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
      .config("spark.sql.catalog.lakehouse.uri",
              sys.env.getOrElse("ICEBERG_JDBC_URI", "jdbc:postgresql://catalog-pg:5432/iceberg_catalog"))
      .config("spark.sql.catalog.lakehouse.jdbc.user", sys.env("ICEBERG_JDBC_USER"))
      .config("spark.sql.catalog.lakehouse.jdbc.password", sys.env("ICEBERG_JDBC_PASSWORD"))
      .config("spark.sql.catalog.lakehouse.warehouse",
              sys.env.getOrElse("LAKEHOUSE_WAREHOUSE", "s3a://warehouse/"))
      .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
      // SQL extensions: CALL procedures, MERGE INTO, time travel
      .config("spark.sql.extensions",
              "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      // S3A (works for MinIO and AWS)
      .config("spark.hadoop.fs.s3a.endpoint", sys.env.getOrElse("S3_ENDPOINT", ""))
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.aws.credentials.provider",
              "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
      // Streaming defaults
      .config("spark.sql.streaming.metricsEnabled", "true")
      .config("spark.sql.streaming.minBatchesToRetain", "100")
      .config("spark.sql.shuffle.partitions", "64")

    extraConf.foreach { case (k, v) => builder.config(k, v) }
    builder.getOrCreate()
  }
}
```

### `bronze-ingestor` skeleton

```scala
package com.hilabs.lakehouse.bronze

import com.hilabs.lakehouse.common.LakehouseSession
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

object BronzeIngestorMain {
  def main(args: Array[String]): Unit = {
    val spark = LakehouseSession.build("bronze-ingestor")
    import spark.implicits._

    val kafkaBootstrap = sys.env("KAFKA_BOOTSTRAP")
    val topicPattern   = sys.env.getOrElse("KAFKA_TOPIC_PATTERN", "ingest\\.events\\..*")
    val checkpoint     = "s3a://warehouse/_checkpoints/bronze-ingestor/v1/"

    val rawStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("subscribePattern", topicPattern)
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", "200")  // pointer msgs are small but each triggers file download
      .option("failOnDataLoss", "false")
      .load()

    val pointers = rawStream
      .selectExpr("CAST(value AS STRING) as json", "topic", "partition", "offset", "timestamp")
      .select(from_json($"json", IngestEvent.schema).as("evt"),
              $"topic", $"partition", $"offset", $"timestamp")
      .select("evt.*", "topic", "partition", "offset", "timestamp")

    val query = pointers.writeStream
      .queryName("bronze-ingestor")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .foreachBatch { (batchDF, batchId: Long) =>
        BronzeBatchProcessor.process(spark, batchDF, batchId)
      }
      .start()

    query.awaitTermination()
  }
}
```

### `silver-transformer` skeleton (one app per Silver table — e.g. `silver-practitioner`)

```scala
package com.hilabs.lakehouse.silver

import com.hilabs.lakehouse.common.LakehouseSession
import org.apache.spark.sql.streaming.Trigger

object SilverPractitionerMain {
  def main(args: Array[String]): Unit = {
    val spark = LakehouseSession.build("silver-practitioner")
    import spark.implicits._

    val checkpoint = "s3a://warehouse/_checkpoints/silver-practitioner/v1/"

    // Incremental stream from Bronze NPPES main
    val nppesStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", sys.env.getOrElse("STREAM_FROM_TS", "0"))
      .option("streaming-skip-delete-snapshots", "false")
      .option("streaming-max-files-per-micro-batch", "8")
      .load("lakehouse.bronze.nppes_npi")

    // Incremental stream from Bronze NPPES other names
    val othernameStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", sys.env.getOrElse("STREAM_FROM_TS", "0"))
      .option("streaming-max-files-per-micro-batch", "8")
      .load("lakehouse.bronze.nppes_othername")

    // Incremental stream from Bronze DAC
    val dacStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", sys.env.getOrElse("STREAM_FROM_TS", "0"))
      .option("streaming-max-files-per-micro-batch", "8")
      .load("lakehouse.bronze.dac_national")

    // Deactivation feed (drives soft-delete)
    val deactStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", sys.env.getOrElse("STREAM_FROM_TS", "0"))
      .load("lakehouse.bronze.nppes_deactivation")

    // The keystone pattern: foreachBatch + MERGE INTO. See "Code skeleton snippets" section below.
    val merged = nppesStream  // anchor stream — drives the micro-batch cadence
      .writeStream
      .queryName("silver-practitioner")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .foreachBatch { (nppesBatch, batchId: Long) =>
        SilverPractitionerMerger.merge(spark, nppesBatch, othernameStream, dacStream, deactStream, batchId)
      }
      .start()

    merged.awaitTermination()
  }
}
```

Note on multi-source: Spark Structured Streaming foreachBatch is single-source. For Silver tables fed by multiple Bronze streams, the production pattern is one of:
1. Run one app per source-target pair (cleanest, our default) — N small streams, each does its own `MERGE INTO silver.practitioner`.
2. Use `union` of equally-shaped streams when sources share a key (less common for us).
3. Run a small "stream-coordinator" that emits a fan-out trigger; in foreachBatch, snapshot-read the *other* Bronze sources at the current snapshot (treat them as bounded reads inside the micro-batch). This is what `SilverPractitionerMerger.merge` does — `othernameStream`/`dacStream`/`deactStream` shown above are conceptual; in foreachBatch we materialize them with `spark.read.format("iceberg").option("snapshot-id", currentSnap).load(...)`.

We default to **(1)** for the POC: `silver-practitioner-from-nppes`, `silver-practitioner-from-dac`, `silver-practitioner-from-deactivation`, each its own Spark job, each with its own checkpoint, all targeting `silver.practitioner` via MERGE. Iceberg's serializable isolation handles the concurrent MERGEs (commit retry on conflict).

### `gold-transformer` skeleton (e.g. `gold-payments-by-specialty`)

```scala
package com.hilabs.lakehouse.gold

import com.hilabs.lakehouse.common.LakehouseSession
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.functions._

object GoldPaymentsBySpecialtyMain {
  def main(args: Array[String]): Unit = {
    val spark = LakehouseSession.build("gold-payments-by-specialty")
    import spark.implicits._

    val checkpoint = "s3a://warehouse/_checkpoints/gold-payments-by-specialty/v1/"

    val paymentsStream = spark.readStream
      .format("iceberg")
      .option("stream-from-timestamp", sys.env.getOrElse("STREAM_FROM_TS", "0"))
      .option("streaming-max-files-per-micro-batch", "4")
      .load("lakehouse.silver.payment_transaction")

    paymentsStream.writeStream
      .queryName("gold-payments-by-specialty")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("60 seconds"))
      .foreachBatch { (batchDF, batchId: Long) =>
        // Aggregate the delta, then MERGE INTO Gold (idempotent additive merge)
        batchDF.createOrReplaceTempView("payments_delta")
        spark.sql("""
          MERGE INTO lakehouse.gold.payments_by_specialty t
          USING (
            SELECT
              primary_specialty,
              program_year,
              SUM(total_amount_usd)            AS amount_usd_delta,
              SUM(number_of_payments)          AS n_payments_delta,
              COUNT(DISTINCT npi)              AS providers_touched
            FROM payments_delta
            WHERE primary_specialty IS NOT NULL
            GROUP BY primary_specialty, program_year
          ) s
          ON  t.primary_specialty = s.primary_specialty
          AND t.program_year      = s.program_year
          WHEN MATCHED THEN UPDATE SET
            t.amount_usd  = t.amount_usd + s.amount_usd_delta,
            t.n_payments  = t.n_payments + s.n_payments_delta,
            t.providers   = t.providers  + s.providers_touched,
            t._last_batch = CAST(s.program_year AS STRING)
          WHEN NOT MATCHED THEN INSERT (
            primary_specialty, program_year, amount_usd, n_payments, providers, _last_batch
          ) VALUES (
            s.primary_specialty, s.program_year, s.amount_usd_delta, s.n_payments_delta,
            s.providers_touched, CAST(s.program_year AS STRING)
          )
        """)
      }
      .start()
      .awaitTermination()
  }
}
```

---

## Bronze ingestor specifics

**Kafka source spec**

```scala
.format("kafka")
.option("kafka.bootstrap.servers", kafkaBootstrap)
.option("subscribePattern", "ingest\\.events\\..*")  // nppes, dac, openpayments
.option("startingOffsets", "earliest")
.option("maxOffsetsPerTrigger", "200")     // 200 pointer msgs / 30s = ~6.6 file fetches/sec ceiling
.option("kafka.group.id", "bronze-ingestor")
.option("failOnDataLoss", "false")
```

**`IngestEvent` case class + JSON schema**

```scala
case class IngestEvent(
  event_id: String,
  producer_id: String,
  dataset_id: String,            // "nppes_npi" | "nppes_othername" | ... | "dac_national" | "op_general_payments"
  dataset_version: String,
  s3_path: String,               // s3a://landing/incoming/nppes/2026-05/npidata_pfile.zip
  format: String,                // "csv" | "csv_in_zip" | "parquet"
  primary_file_in_zip: String,   // null if not zip
  schema_hint_uri: String,       // s3a://warehouse/_schemas/nppes_npi/v2026-05.json
  row_count_hint: Long,
  checksum_md5: String,
  event_ts: java.sql.Timestamp,
  ingest_mode: String            // "append" | "full_snapshot" | "weekly_delta"
)
object IngestEvent {
  val schema = org.apache.spark.sql.Encoders.product[IngestEvent].schema
}
```

**foreachBatch processor — file fetch + read + write**

```scala
object BronzeBatchProcessor {
  def process(spark: SparkSession, batchDF: org.apache.spark.sql.DataFrame, batchId: Long): Unit = {
    import spark.implicits._

    // Idempotency: dedupe by checksum within batch (defensive — Kafka rarely double-delivers post-cp,
    // but a re-published replay could). At-least-once + dedupe = effectively-once at the file grain.
    val pointers = batchDF
      .dropDuplicates("checksum_md5", "dataset_id")
      .as[IngestEvent]
      .collect()  // pointer rows are tiny (~hundreds max per micro-batch)

    pointers.groupBy(_.dataset_id).foreach { case (datasetId, events) =>
      events.foreach { evt =>
        // 1. Materialize the file locally if needed (csv_in_zip)
        val readPath: String = evt.format match {
          case "csv_in_zip" =>
            val localZip = FileFetcher.fetchToTmp(spark, evt.s3_path)         // hadoop FS copy
            val extracted = FileFetcher.unzip(localZip, evt.primary_file_in_zip)
            s"file://$extracted"
          case _ => evt.s3_path
        }

        // 2. Load JSON schema from schema_hint_uri (cached by URI to avoid re-fetch)
        val schema = SchemaCache.load(spark, evt.schema_hint_uri)

        // 3. Read with the appropriate reader
        val rawDF = evt.format match {
          case "parquet" =>
            spark.read.schema(schema).parquet(readPath)
          case _ =>  // csv, csv_in_zip after extraction
            spark.read
              .option("header", "true")
              .option("multiLine", "true")
              .option("escape", "\"")
              .option("mode", "PERMISSIVE")
              .option("columnNameOfCorruptRecord", "_corrupt_record")
              .schema(schema)
              .csv(readPath)
        }

        // 4. Add envelope columns
        val withEnvelope = rawDF
          .withColumn("_ingest_ts",       current_timestamp())
          .withColumn("_src_path",        lit(evt.s3_path))
          .withColumn("_src_checksum",    lit(evt.checksum_md5))
          .withColumn("_src_event_ts",    lit(evt.event_ts))
          .withColumn("_src_dataset_ver", lit(evt.dataset_version))
          .withColumn("_kafka_offset",    lit(s"$batchId"))     // batch grain is enough for replay
          .withColumn("_ingest_mode",     lit(evt.ingest_mode))

        // 5. Write
        val target = s"lakehouse.bronze.$datasetId"
        evt.ingest_mode match {
          case "full_snapshot" =>
            // CoW snapshot semantics: full overwrite. Iceberg keeps prior snapshots for time travel.
            withEnvelope.write
              .format("iceberg")
              .mode("overwrite")
              .option("write-audit-publish", "true")
              .saveAsTable(target)
          case "append" | "weekly_delta" =>
            withEnvelope.write
              .format("iceberg")
              .mode("append")
              .saveAsTable(target)
        }
      }
    }
  }
}
```

**Idempotency story**: pointer msg `checksum_md5` is the file-grain idempotency key. Inside Bronze, the dedupe `dropDuplicates("checksum_md5", "dataset_id")` guards against a replay landing the same file twice in the same micro-batch. Across batches, Iceberg snapshot history + `_src_checksum` envelope column let a downstream consumer (or a replay-cleanup batch) detect "this checksum already committed in snapshot N".

---

## Silver transformer specifics

### Incremental Iceberg streaming source

```scala
spark.readStream
  .format("iceberg")
  .option("stream-from-timestamp", "1717459200000")  // millis; or omit and use start-snapshot-id
  // .option("start-snapshot-id", "8765432109876543210")
  .option("streaming-skip-delete-snapshots", "false")
  .option("streaming-skip-overwrite-snapshots", "false")  // we DO want full_snapshot bronze refreshes to flow
  .option("streaming-max-files-per-micro-batch", "8")
  .load("lakehouse.bronze.nppes_npi")
```

Notes:
- `streaming-skip-overwrite-snapshots=false` is important for us because `bronze.nppes_npi` arrives as `full_snapshot` monthly. We want Silver to re-derive from that snapshot. Iceberg surfaces the overwrite as a stream event; the foreachBatch then sees the entire new snapshot as input — which is fine because MERGE INTO is keyed on NPI, so the result is the same set of rows updated in place.
- For NPPES weekly delta (`bronze.nppes_npi_weekly_delta`) we run a parallel Silver stream that reads append-only.

### Multi-stream → MERGE INTO target

For `silver.practitioner` (the denormalized practitioner table — see "Code skeleton snippets" below).

For `silver.practice_location`, `silver.taxonomy_slot`, `silver.other_identifier`: each is fed by one Bronze source (`bronze.nppes_pracloc`, the taxonomy columns of `bronze.nppes_npi`, etc.) and has its own one-source app.

### Handling deletes / deactivations

`bronze.nppes_deactivation` (NPI, deactivation_date — 2 cols) feeds a dedicated stream `silver-practitioner-from-deactivation`:

```scala
batchDF.createOrReplaceTempView("deact_delta")
spark.sql("""
  MERGE INTO lakehouse.silver.practitioner t
  USING (SELECT DISTINCT NPI, deactivation_date FROM deact_delta) s
  ON t.npi = s.NPI
  WHEN MATCHED THEN UPDATE SET
    t.is_deactivated     = true,
    t.deactivation_date  = s.deactivation_date,
    t._silver_updated_ts = current_timestamp()
""")
```

NPPES does sometimes reactivate (`Reactivation Date` column on bronze.nppes_npi). The main NPPES stream handles that: when the main stream sees an NPI with `Reactivation Date > Deactivation Date`, the MERGE in `silver-practitioner-from-nppes` sets `is_deactivated = false`. Order of micro-batches across the two apps does not matter for correctness because both write the timestamp; a small reconciliation view in Gold uses `GREATEST(deactivation_date, reactivation_date)` to decide effective status.

Hard deletes (rare — NPPES doesn't really hard-delete) would use `MERGE ... WHEN MATCHED THEN DELETE`, but we don't enable that.

### Late-arriving data + watermarks

Silver's MERGE is keyed on business keys (NPI, location_hash, payment Record_ID), so late-arriving rows produce the correct end state regardless of order — no time-window aggregation in Silver.

**Watermark** is therefore *not* needed at Silver. We rely on Iceberg snapshot ordering + Silver's MERGE conditional `WHEN MATCHED AND s._src_event_ts >= t._src_event_ts` to drop strictly-older updates. Pattern:

```sql
WHEN MATCHED AND s._src_event_ts >= t._src_event_ts THEN UPDATE SET ...
```

This handles the case where a slow Bronze stream (say `bronze.nppes_othername` lagging) commits an old row after a newer NPPES main row already landed in Silver.

---

## Gold transformer specifics

Gold tables fall into two families:

**Family A: additive aggregations** (the streaming pattern in the skeleton above works). Examples:
- `gold.payments_by_specialty` — SUM payments grouped by specialty/year
- `gold.payments_by_manufacturer` — SUM payments grouped by paying entity
- `gold.dac_specialty_counts` — COUNT of clinicians by specialty/state

These use additive MERGE: `t.amount = t.amount + s.delta`. The aggregation is over the *delta* in the micro-batch, then merged. Idempotency hazard: if the same Silver row is replayed it will be double-counted. We handle this by tagging each Silver row with a deterministic `_silver_row_uid` (hash of business key + `_src_dataset_ver` + Silver snapshot) and the Gold MERGE keeps a `_seen_uids` set / `bloom_filter` content-property on the Gold table — *or* we run additive Golds only against append-only Silver and trust Iceberg snapshot exactly-once-per-row delivery for ProcessingTime streams with checkpointing. POC takes the second approach (simpler, sufficient).

**Family B: full-rebuild snapshots** — where additive math breaks down. Examples:
- `gold.provider_density_by_county` — needs current set of active practice locations per county
- `gold.taxonomy_top_5_per_state` — windowing/rank
- `gold.affiliations_graph` — hospital-CCN to practitioner edges

For these we run a **separate batch job** (`gold-rebuild-<table>`) on a cron (every 4h or daily) that does:
```scala
spark.sql(s"""
  CREATE OR REPLACE TABLE lakehouse.gold.$tableName
  USING iceberg
  AS SELECT ... FROM lakehouse.silver.practitioner ...
""")
```
The control-plane UI lists these under "Gold rebuild jobs" with a "Run now" button so an operator can force a refresh after a big NPPES monthly drop.

---

## Checkpointing & restart

### Checkpoint layout

```
s3a://warehouse/_checkpoints/
  ├── bronze-ingestor/
  │     └── v1/                          ← schema/code version. Bump on breaking change.
  │           ├── offsets/
  │           ├── commits/
  │           ├── sources/
  │           └── state/
  ├── silver-practitioner-from-nppes/
  │     └── v1/
  ├── silver-practitioner-from-othername/
  │     └── v1/
  ├── silver-practitioner-from-dac/
  │     └── v1/
  ├── silver-practitioner-from-deactivation/
  │     └── v1/
  ├── silver-practice-location/
  │     └── v1/
  ├── silver-payment-transaction/
  │     └── v1/
  ├── gold-payments-by-specialty/
  │     └── v1/
  └── gold-payments-by-manufacturer/
        └── v1/
```

One checkpoint dir per (app × target-table × version). The `v1/` segment is bumped (`v2/`, `v3/`...) when the app's code or schema changes in a way that invalidates prior state — e.g. you added a new column to the MERGE source list and the structure of the offset log no longer applies.

### Restart semantics

- **Crash / SIGKILL**: Spark replays the in-flight micro-batch from the last committed offset. Kafka offsets are committed as part of the streaming `commits/` log → exactly-once-per-row at Bronze (with the dedupe inside the batch). Iceberg sources commit `snapshot-id` watermarks → effectively-once for Silver/Gold (each Silver row triggered by a Bronze snapshot is processed once; if the micro-batch was mid-MERGE when killed, the next run re-MERGEs the same delta, and because MERGE is idempotent on key, no harm done).
- **Graceful stop** (control-plane "Stop" button → sends SIGTERM → app calls `query.stop()`): finishes current micro-batch, commits, exits cleanly. Next start picks up where it left off.
- **Code redeploy without state change**: stop, redeploy, start. Same checkpoint, no version bump.

### When to bump checkpoint version (`v1` → `v2`)

Bump when:
- You add a new source stream to a multi-stream Silver app (offset log structure changes).
- You change watermark / event-time column semantics.
- You change Trigger interval substantially (technically not required, but cleaner).
- You change `streaming-max-files-per-micro-batch` from a much larger value (state retention differs).
- Iceberg or Spark major version upgrade with checkpoint-format change.

Do NOT bump for:
- MERGE SQL changes (target-side logic).
- Schema additions to the target Iceberg table.
- New envelope columns.

### "Reset checkpoint" control-plane action

The UI surfaces this as a destructive action ("Reset checkpoint — REQUIRES replay") behind a confirm modal. What it does server-side:

1. Stop the streaming app cleanly.
2. Snapshot-tag the target table (`CALL lakehouse.system.create_tag(table=>'silver.practitioner', tag=>'pre_reset_<batchId>')`) so the prior state is recoverable.
3. Move (not delete) the checkpoint dir to `s3a://warehouse/_checkpoints/_archive/<app>/v1-<timestamp>/`.
4. Restart the app — it starts fresh per the configured `STREAM_FROM_TS` / `startingOffsets`.
5. For Bronze (Kafka source), the operator chooses `earliest` / `latest` / `<offset>` via UI form.
6. For Silver/Gold (Iceberg source), the operator chooses `stream-from-timestamp` / `start-snapshot-id` via UI form.

The archived checkpoint dir lets us re-roll the reset by stopping the app, copying `_archive/.../v1-<timestamp>/` back to `v1/`, and restarting.

---

## Backpressure

### Kafka (Bronze)

- `maxOffsetsPerTrigger = 200` for the POC. The pointer messages are tiny but each one triggers a file fetch + Spark read of (potentially) 9.5M rows of NPPES. Pacing at the pointer grain prevents executor OOM. Real ceiling: the executor has to hold one file's worth of data in memory at a time, and NPPES at 9.55M × 330 cols is ~4–6 GB on disk. With 4 executors × 4 cores × 8 GB, 8 pointer msgs per micro-batch is ~2 file fetches per executor — feasible.
- Adaptive escalation: if Bronze lag (Kafka consumer-group lag) is consistently zero for >5 minutes, leave `maxOffsetsPerTrigger` alone. If lag grows >1000, the control-plane UI shows a warning chip ("Bronze lag rising — consider scaling executors").
- Knob: `KAFKA_MAX_OFFSETS_PER_TRIGGER` env var, restartable without checkpoint reset.

### Iceberg (Silver / Gold)

- `streaming-max-files-per-micro-batch = 8` for Silver streams, `4` for Gold.
- `streaming-max-rows-per-micro-batch` — Iceberg also supports this; we set it to `2_000_000` for Silver of NPPES main (so a monthly full snapshot of 9.55M rows spreads across ~5 micro-batches instead of one giant one).
- For Gold incremental streams, `2` is fine.
- Knobs are env vars (`SILVER_MAX_FILES`, `SILVER_MAX_ROWS`), restartable without checkpoint reset.

### When Silver lags Bronze (operator playbook)

UI shows a "Silver-vs-Bronze lag" gauge per Silver table (latest Bronze snapshot ts − latest Silver consumed snapshot ts).

1. **Check executor saturation first** — Spark UI / Grafana panel for CPU, shuffle write. If CPU < 60%: not compute-bound; check S3 throttling next.
2. **Check S3 list/get throttling** — Bronze MERGE source reads Bronze data files via S3. If `S3 503 SlowDown` shows up in logs, raise `fs.s3a.connection.maximum` and `fs.s3a.threads.max`.
3. **Raise `streaming-max-files-per-micro-batch`** if memory headroom exists. 8 → 16 first.
4. **Scale executors** — control-plane UI "Scale" action bumps executor count from 4 → 8 (on Kubernetes via Spark Operator: change `Spec.Executor.Instances`). No checkpoint impact.
5. **If still lagging**: split the Silver app into per-source Silver apps (if not already done) so each gets its own driver/executor pool.
6. **Last resort**: temporarily set `Trigger.ProcessingTime("120 seconds")` so larger batches happen less often — better throughput at the cost of latency.

---

## Replay / reprocess

### Manual file replay (re-ingest one file)

1. Operator drops the file at `s3a://landing/incoming/<dataset>/<date>/file.zip` (or via control-plane upload UI which proxies the drop).
2. `producer-svc` watcher publishes a new pointer message to Kafka. Same dataset, new event_id, same `checksum_md5` if it's literally the same file (else a new checksum).
3. Bronze consumes — because of envelope-column overwrite and the within-batch checksum dedupe, replaying the *same* checksum will re-write the same Bronze rows (snapshot append). Iceberg dedupe at the row grain doesn't happen automatically; if the operator wants to *replace* a prior bad ingest, they must use `ingest_mode=full_snapshot` so the pointer triggers `INSERT OVERWRITE` on Bronze (and the prior snapshot is preserved via Iceberg snapshot history).
4. Silver/Gold see the new Bronze snapshot and process it incrementally. Because MERGE is idempotent on business key, the end state is correct.

### Reprocess Silver from a specific snapshot

```
1. UI → silver-practitioner-from-nppes → "Reprocess from snapshot"
2. Modal asks for either: snapshot-id (dropdown of bronze.nppes_npi snapshots) OR timestamp
3. Server-side:
   a. Stop app (graceful).
   b. Tag current state of silver.practitioner: CALL ... create_tag(tag => 'pre_replay_<ts>')
   c. Archive checkpoint to _archive/...
   d. Restart app with STREAM_FROM_TS=<chosen> or START_SNAPSHOT_ID=<chosen>.
   e. App re-streams from that snapshot. Because MERGE is idempotent, target ends in the correct state.
4. If reprocess goes wrong, UI offers "Restore tag" → drops current snapshot, time-travels target back to tag.
```

This is the *clean* replay. It produces N MERGE micro-batches against `silver.practitioner` over the next several minutes — fine because Iceberg MERGE is serializable.

### Full Gold rebuild

For Family A (additive aggregations), additive math is the problem — replaying delta over an already-aggregated target double-counts. So full rebuild for Gold is **always batch**, not streaming:

```scala
object GoldRebuildPaymentsBySpecialty {
  def main(args: Array[String]): Unit = {
    val spark = LakehouseSession.build("gold-rebuild-payments-by-specialty")
    spark.sql("""
      CREATE OR REPLACE TABLE lakehouse.gold.payments_by_specialty
      USING iceberg
      PARTITIONED BY (program_year)
      AS SELECT
        primary_specialty,
        program_year,
        SUM(total_amount_usd) AS amount_usd,
        SUM(number_of_payments) AS n_payments,
        COUNT(DISTINCT npi) AS providers,
        CAST(current_timestamp() AS STRING) AS _last_batch
      FROM lakehouse.silver.payment_transaction
      WHERE primary_specialty IS NOT NULL
      GROUP BY primary_specialty, program_year
    """)
  }
}
```

Triggered manually from UI or on a daily cron. The streaming gold-transformer for the same table is *paused* during rebuild and resumed afterward with checkpoint reset (so it doesn't re-add deltas that are already in the rebuild result). For Family B (full-rebuild Golds), this *is* the only mode — no streaming counterpart exists.

---

## Code skeleton snippets — Silver MERGE foreachBatch (keystone pattern)

```scala
package com.hilabs.lakehouse.silver

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object SilverPractitionerMerger {

  /**
   * Anchor stream is bronze.nppes_npi (the 330-col main file).
   * Other Bronze tables are read as bounded snapshots at the start of the micro-batch
   * so we get a consistent point-in-time join. MERGE INTO silver.practitioner is keyed on NPI.
   */
  def merge(
      spark: SparkSession,
      nppesBatch: DataFrame,
      othernameStreamRef: DataFrame,  // ignored, see comment in skeleton
      dacStreamRef: DataFrame,
      deactStreamRef: DataFrame,
      batchId: Long
  ): Unit = {
    import spark.implicits._

    if (nppesBatch.isEmpty) return

    // ----- Stage A: read the NPPES delta in this micro-batch -----
    nppesBatch.createOrReplaceTempView("nppes_delta")

    // ----- Stage B: bounded snapshot reads of the *other* Bronze sources -----
    // We pull the rows whose NPIs appear in this micro-batch — small, bounded join,
    // not the whole table.
    val touchedNpis = nppesBatch.select("NPI").distinct()
    touchedNpis.createOrReplaceTempView("touched_npis")

    spark.sql("""
      SELECT o.*
      FROM lakehouse.bronze.nppes_othername o
      JOIN touched_npis t ON o.NPI = t.NPI
    """).createOrReplaceTempView("othername_for_batch")

    spark.sql("""
      SELECT d.*
      FROM lakehouse.bronze.dac_national d
      JOIN touched_npis t ON d.NPI = t.NPI
    """).createOrReplaceTempView("dac_for_batch")

    // ----- Stage C: build the denormalized Silver projection -----
    spark.sql("""
      CREATE OR REPLACE TEMP VIEW silver_practitioner_delta AS
      SELECT
        n.NPI                                         AS npi,
        n.`Entity Type Code`                          AS entity_type_code,
        n.`Provider Last Name (Legal Name)`           AS last_name,
        n.`Provider First Name`                       AS first_name,
        n.`Provider Middle Name`                      AS middle_name,
        n.`Provider Name Prefix Text`                 AS name_prefix,
        n.`Provider Name Suffix Text`                 AS name_suffix,
        n.`Provider Credential Text`                  AS credential,
        n.`Provider Gender Code`                      AS sex_code,
        n.`Provider Enumeration Date`                 AS enumeration_date,
        n.`Last Update Date`                          AS last_update_date,
        n.`NPI Deactivation Date`                     AS deactivation_date,
        n.`NPI Reactivation Date`                     AS reactivation_date,
        CASE
          WHEN n.`NPI Deactivation Date` IS NOT NULL
           AND (n.`NPI Reactivation Date` IS NULL
                OR n.`NPI Reactivation Date` < n.`NPI Deactivation Date`)
          THEN true ELSE false
        END                                           AS is_deactivated,
        n.`Healthcare Provider Taxonomy Code_1`       AS primary_taxonomy_code,
        n.`Provider License Number_1`                 AS primary_license_number,
        n.`Provider License Number State Code_1`      AS primary_license_state,
        n.`Provider First Line Business Practice Location Address`  AS practice_addr_line1,
        n.`Provider Business Practice Location Address City Name`   AS practice_city,
        n.`Provider Business Practice Location Address State Name`  AS practice_state,
        n.`Provider Business Practice Location Address Postal Code` AS practice_zip,
        d.`Medical school name`                       AS medical_school,
        d.`Graduation year`                           AS graduation_year,
        d.`Primary specialty`                         AS dac_primary_specialty,
        collect_list(named_struct(
          'other_last',   o.`Provider Other Last Name`,
          'other_first',  o.`Provider Other First Name`,
          'other_middle', o.`Provider Other Middle Name`
        )) OVER (PARTITION BY n.NPI)                  AS other_names,
        n._src_event_ts                               AS _src_event_ts,
        n._src_dataset_ver                            AS _src_dataset_ver,
        current_timestamp()                           AS _silver_updated_ts
      FROM nppes_delta n
      LEFT JOIN dac_for_batch d ON n.NPI = d.NPI
      LEFT JOIN othername_for_batch o ON n.NPI = o.NPI
    """)

    // ----- Stage D: MERGE INTO silver.practitioner -----
    // Conditional MATCH: drop strictly-older updates so out-of-order streams don't regress state.
    spark.sql("""
      MERGE INTO lakehouse.silver.practitioner t
      USING silver_practitioner_delta s
      ON t.npi = s.npi
      WHEN MATCHED AND s._src_event_ts >= t._src_event_ts THEN UPDATE SET
        t.entity_type_code        = s.entity_type_code,
        t.last_name               = s.last_name,
        t.first_name              = s.first_name,
        t.middle_name             = s.middle_name,
        t.name_prefix             = s.name_prefix,
        t.name_suffix             = s.name_suffix,
        t.credential              = s.credential,
        t.sex_code                = s.sex_code,
        t.enumeration_date        = s.enumeration_date,
        t.last_update_date        = s.last_update_date,
        t.deactivation_date       = s.deactivation_date,
        t.reactivation_date       = s.reactivation_date,
        t.is_deactivated          = s.is_deactivated,
        t.primary_taxonomy_code   = s.primary_taxonomy_code,
        t.primary_license_number  = s.primary_license_number,
        t.primary_license_state   = s.primary_license_state,
        t.practice_addr_line1     = s.practice_addr_line1,
        t.practice_city           = s.practice_city,
        t.practice_state          = s.practice_state,
        t.practice_zip            = s.practice_zip,
        t.medical_school          = COALESCE(s.medical_school, t.medical_school),
        t.graduation_year         = COALESCE(s.graduation_year, t.graduation_year),
        t.dac_primary_specialty   = COALESCE(s.dac_primary_specialty, t.dac_primary_specialty),
        t.other_names             = s.other_names,
        t._src_event_ts           = s._src_event_ts,
        t._src_dataset_ver        = s._src_dataset_ver,
        t._silver_updated_ts      = s._silver_updated_ts
      WHEN NOT MATCHED THEN INSERT *
    """)
  }
}
```

Why this pattern is the keystone:
- **Bounded join inside foreachBatch**: we don't try to join two unbounded streams. NPPES is the anchor; the other Bronze tables are bounded snapshot reads filtered by the anchor's NPIs in this micro-batch. Memory and shuffle stay bounded.
- **`COALESCE(s.dac_primary_specialty, t.dac_primary_specialty)`**: when the NPPES stream fires but DAC has no row yet for this NPI, we don't wipe the existing DAC-sourced columns. The separate `silver-practitioner-from-dac` app fills those when DAC data arrives.
- **`MATCHED AND s._src_event_ts >= t._src_event_ts`**: prevents out-of-order streams from regressing state. If the DAC stream commits an old row after a newer NPPES row, the older row is silently dropped.
- **MERGE is idempotent on key**: replays are safe. Same micro-batch run twice → same end state.

---

## Maintenance job (`maintenance-job`)

Single Scala batch app, parameterized by `--task <compact|expire|orphan>` and `--table <fq-name>`. Runs as Spark batch (no streaming, no foreachBatch). Reuses `LakehouseSession.build`.

```scala
package com.hilabs.lakehouse.maintenance

import com.hilabs.lakehouse.common.LakehouseSession
import scala.util.{Failure, Success, Try}

object MaintenanceJobMain {
  def main(args: Array[String]): Unit = {
    val argMap = args.sliding(2, 2).collect { case Array(k, v) => k.stripPrefix("--") -> v }.toMap
    val task   = argMap.getOrElse("task", sys.error("--task required"))
    val table  = argMap.getOrElse("table", sys.error("--table required"))   // e.g. silver.practitioner
    val older  = argMap.get("older-than-hours").map(_.toInt).getOrElse(168) // default 7d

    val spark = LakehouseSession.build(s"maintenance-$task-${table.replace('.', '_')}")

    val result = Try {
      task match {
        case "compact" =>
          spark.sql(s"""
            CALL lakehouse.system.rewrite_data_files(
              table => '$table',
              strategy => 'binpack',
              options => map(
                'min-input-files', '5',
                'target-file-size-bytes', '536870912',  -- 512 MB
                'max-concurrent-file-group-rewrites', '4'
              )
            )
          """).show(false)

        case "expire" =>
          val olderThan = s"TIMESTAMP '${java.time.OffsetDateTime.now().minusHours(older).toLocalDateTime}'"
          spark.sql(s"""
            CALL lakehouse.system.expire_snapshots(
              table => '$table',
              older_than => $olderThan,
              retain_last => 5
            )
          """).show(false)

        case "orphan" =>
          spark.sql(s"""
            CALL lakehouse.system.remove_orphan_files(
              table => '$table',
              older_than => TIMESTAMP '${java.time.OffsetDateTime.now().minusDays(3).toLocalDateTime}'
            )
          """).show(false)

        case "rewrite_manifests" =>
          spark.sql(s"CALL lakehouse.system.rewrite_manifests(table => '$table')").show(false)

        case other => sys.error(s"Unknown task: $other")
      }
    }

    result match {
      case Success(_) => println(s"[maintenance] $task on $table OK")
      case Failure(e) => println(s"[maintenance] $task on $table FAILED: ${e.getMessage}"); sys.exit(1)
    }

    spark.stop()
  }
}
```

### Schedule (control-plane cron / Spark Operator CronWorkflow)

| Task               | Tables                                                  | Cron                | Why                                                                                  |
|--------------------|---------------------------------------------------------|---------------------|--------------------------------------------------------------------------------------|
| `compact`          | All Bronze + Silver tables (loop)                       | `0 */4 * * *` (4h)  | foreachBatch MERGE → many small data files; compact keeps query latency low          |
| `compact`          | Gold tables                                             | `0 6 * * *` (daily) | Lower write volume, hourly is overkill                                               |
| `rewrite_manifests`| `bronze.nppes_npi`, `silver.practitioner`               | `0 5 * * *` (daily) | Manifest count grows with each commit; rewrite consolidates                          |
| `expire`           | All tables, retain last 5 snapshots, older than 7 days  | `0 3 * * *` (daily) | Bound metadata size; preserve enough history for time-travel debugging               |
| `orphan`           | All tables, older than 3 days                           | `0 4 * * 0` (Sun)   | Catch S3 files left behind by aborted MERGE commits; weekly is sufficient            |

The control-plane UI exposes:
- Per-table "Last compaction" timestamp.
- "Run maintenance now" button (task picker dropdown).
- Maintenance job history (last 50 runs, success/fail/duration).
- Storage savings chart (S3 file count + bytes before/after each compaction run).

Maintenance jobs are run with a separate Spark resource pool / Kubernetes namespace so they never starve the streaming apps of executors.