# 04 — Generic, Pluggable Orchestration & Component-Interdependency Model

**Status:** Design (merged from 3 architect proposals).
**Stack:** Play 3.0 + Scala 3 + Slick 3.5 + Guice (control-plane-api); React + MUI + `@xyflow/react` (pipeline-status-ui); Postgres `control_plane` DB; existing Kafka / Iceberg / Spark-Standalone-REST integrations.
**Scope:** the datalake control plane. NO `services/` code is changed by this document — it is the spec the implementation follows.

---

## 0. One-paragraph thesis

Stop storing the DAG. Store **typed component capability descriptors** and **typed channels** (Kafka topics + Iceberg tables); **derive** the edge set as a pure function of declared capabilities, and **validate** every derivation against a fixed rule set. Because the only way an edge can touch a Kafka topic is for some component to declare the matching `emit`/`consume` capability, an invalid wiring — e.g. a non-emitting service sitting behind a Kafka topic — is not *rejected*, it is **unconstructable**. Wrap this in the project's already-proven `transform_definition` machinery (DB-backed JSONB registry + server-side validate that 400s + Slick repo with graceful in-memory degrade) and the already-proven trigger seam (`JobService` → `SparkMasterClient`), and surface it through the existing `@xyflow/react` canvas, generalized so operators register / compose / trigger orchestrations from a backend-served registry with zero code.

---

## 1. Motivation — what we took from hipr-api, and what the current control plane lacks

### 1.1 From hipr-api (the reusable seams, and the anti-patterns to fix)

The investigation of `hipr-api` found **no general-purpose orchestrator** (no Airflow/Quartz/Camunda, no DAG engine, no live `@Scheduled` jobs, both `@KafkaListener`s commented out). What it *did* surface are two genuinely generalizable ideas plus a set of cautionary anti-patterns:

| Taken from hipr-api | Where it appears | How this design generalizes it |
|---|---|---|
| **Registry + uniform-interface dispatch** | `DataLoaderFactory` = `Map<ReportType, DataLoader>`; orchestrator dispatches purely by key via `loadData(ctx)` | Generalize to a **runner registry** keyed by component *kind*, wired as a Guice multibinding `Map[String, ComponentRunner]` — fixing the flaw that `DataLoaderFactory` lists all 7 loaders in its constructor (adding a step edits the factory). Runners **self-register**. |
| **Claim-check trigger** | Kafka payload carries only `batchId`; worker resolves data by convention `{folder}/{batchId}/{reportType}.json` | Keep the bus lightweight: triggers carry handles/ids, not data. Already true in this repo (`producer-svc` emits a pointer envelope; `bronze-ingestor` resolves the S3 object). |
| **Declarative engine config as the *intended* shape** | `config/workflow.json` (topic→consumer routing) + `static/config.json` (job schedule/pool/parallelism) — **no code reads them** | This is the blueprint we finally *implement*: orchestration as data, not Java literals. |
| **Externalize topology that is hardcoded** (anti-pattern) | `AttributeDataLoadService` hardcodes the 3-phase plan, pool sizes (3, 2), 10-min timeout as literals | The orchestration *topology* becomes a derived view of declared capabilities + a stored composition, never code literals. |
| **No status/retry plane** (anti-pattern) | `BatchLoad` has no state/attempt columns; only fire-and-forget error events | We add a persisted run / run-step status plane and reuse the repo's `audit` schema + `job_runs`. |
| **Standardize one registry mechanism** (anti-pattern) | `DataLoaderFactory` uses a `Map`; `AuthFactory` uses a `switch` | Pick **one**: Guice multibinding `Map[kind, Runner]`. Open for extension, no `switch`. |
| **Shared vocabulary module** | `ReportType`, `Kafka*Payload` live in the external `dr-common` lib | Put `Capability`, `Channel`, `PortKind`, `OrchestrationDefinition`, run envelopes in a shared module so the API, validator, and any future engine share one definition. |

### 1.2 What the current datalake control plane lacks (the holes this design closes)

The grounding read of `control-plane-api` (Scala 3 / Play 3) and the UI confirmed:

1. **The DAG is a hand-authored static file.** `conf/topology.json` (44 nodes / 76 edges) is deserialized once by `TopologyServiceImpl.reload()` into an immutable `Topology` record and served verbatim by `GET /api/v1/pipeline/topology`. `reload()` only builds an `id → node` `ListMap`; it **never iterates edges**, never checks endpoints exist, never checks cycles, never checks kind/layer compatibility.
2. **The "what-consumes-what" truth lives twice and unreconciled.** Real inputs are written once as `edges[]` and once as free-form `meta.consumes` strings (e.g. `spark.bronze-ingestor` `meta.consumes = [ingest.events.*]`; `spark.silver-fhir-location` `meta.consumes = [bronze.nppes_npi_monthly, bronze.nppes_practice_location]`). Nothing keeps them in sync.
3. **The overlay accepts illegal edges silently.** `TopologyCustomizationServiceImpl.validate()` checks only that each added edge has non-blank `id/source/target` — it does **not** confirm endpoints resolve or that the relationship is legal. So the UI can persist `kafka_topic → silver_transformer` (silver reads Iceberg, not Kafka) and it loads, renders, and overlays status with no error. The backing column `topology_customization.overlay JSONB DEFAULT '{}'` has no constraints.
4. **Node types are a closed enum duplicated across three UI files** that must change in lockstep (`NODE_PALETTE` in `topologyOverlay.js`, `NODE_TYPE_CONFIG` in `nodeTypeConfig.js`, the `nodeTypes` map in `ReactFlowDag.jsx`). No runtime registration path.
5. **Triggering is per-Spark-job only.** `JobsController` → `JobServiceImpl.act()` → `SparkMasterClient` (Spark-Standalone REST submit). There is **no** "run this orchestration", no run history beyond Spark lifecycle state.
6. **The runtime is, in fact, fully derivable.** Only `producer-svc` has a non-empty emit set (`ingest.events.{nppes,dac,openpayments}`); only `bronze-ingestor` has a non-empty consume pattern (`subscribePattern ingest.events.*`); silver/gold read & MERGE Iceberg only; `config-transformer` is a batch loop whose edges come from `transform_definition` rows. So the legal-edge invariant the prompt wants already holds in code — we just need to make the model *enforce* it instead of *trusting* the author.

**The proven pattern we copy wholesale:** `transform_definition` — `TransformDefinitionServiceImpl.save()` does `normalize → validate (throws BadRequestException → 400) → repository.upsert`; `TransformDefinitionRepository` is a Slick 3.5 store (`ensureSchema()` best-effort, authoritative `definition JSONB` + denormalized filter columns, `ON CONFLICT DO UPDATE`, **graceful degrade** to an in-process `ConcurrentHashMap` when the control_plane DB is down). The UI mirrors the same invariants client-side (`validateDefinition`) to gate Save and show inline `Alert`s. **Every new piece below reuses this exact pattern.**

---

## 2. Component Capability Descriptor model

A **component** stops declaring edges. It declares a typed **capability descriptor** — what it emits, consumes, reads, writes — and everything else (its ports, its legal wirings, its place in the DAG) is *derived* from that.

### 2.1 The capability quad

```
Capability {
  emitsTopics:    List[String]           // Kafka topics this component PRODUCES
  consumesTopics: ConsumeSpec            // literal topics + optional subscribe-pattern
  readsTables:    List[TableRef]         // Iceberg tables this component READS
  writesTables:   List[TableRef]         // Iceberg tables this component WRITES (MERGE/append)
}
ConsumeSpec { literal: List[String], pattern: Option[String] }   // pattern e.g. "ingest.events.*"
TableRef    { namespace: String, name: String }                   // reuses models.scala Topology.TableRef
```

Grounded values for the current runtime (these become the seed data):

| Component | kind | emitsTopics | consumesTopics | readsTables | writesTables |
|---|---|---|---|---|---|
| `producer-svc` | service | `ingest.events.{nppes,dac,openpayments}` | — | — | — |
| `bronze-ingestor` | spark_streaming | — | pattern `ingest.events.*` | — | `bronze.{8 datasets}` |
| `silver-fhir-location` | spark_streaming | — | — | `bronze.nppes_npi_monthly`, `bronze.nppes_practice_location` | `silver.fhir_location` |
| `gold-provider-360` | spark_streaming | — | — | `silver.{fhir_practitioner,…}` | `gold.provider_360` |
| `config-transformer` | spark_batch | — | — | **dynamic** (from `transform_definition`) | **dynamic** |
| `trino` | query | — | — | `gold.*` (+ `*_mart`) | — |
| `maintenance-job` | spark_batch | — | — | — (metadata only) | — |

> **Correction baked into the seed (from the interdependency analysis):** the five named `gold-*` services are `spark_streaming` (Iceberg `readStream` from silver), **not** batch. Only `config-transformer` is `spark_batch`; `maintenance-job` is one-shot ops with **no business-data edges** (it stays out of the data DAG, like today).

### 2.2 The full descriptor

```
ComponentDescriptor {
  id:            String                  // instance id, e.g. "spark.bronze-ingestor"
  typeId:        String                  // FK → component_type (the pluggable catalog)
  kind:          String                  // source | service | topic | spark_streaming | spark_batch | table | query
  layer:         Option[String]          // visual lane only; medallion order is config, not code
  label:         Option[String]
  icon:          Option[String]

  capability:    Capability              // the quad above — AUTHORITATIVE source of truth

  // capability resolution mode
  capabilityMode: String                 // "static" (declared) | "dynamic" (resolved at derive time)
  capabilitySource: Option[String]       // e.g. "transform_definition" for config-transformer

  // control / status handles (drive the existing planes unchanged)
  jobId:         Option[String]          // matches jobs.registry[].id → JobService control
  containerName: Option[String]          // log tailing (ContainerLogService)
  sparkUiUrl:    Option[String]

  meta:          Map[String, JsValue]    // free-form, non-load-bearing
}
```

### 2.3 Ports — the descriptor *compiles* to typed ports

Ports are a derived view of the capability quad; they are what make edges typeable and what the UI renders as connection handles.

```
Port { id, direction: IN|OUT, dataKind: KAFKA|TABLE, identity: String }   // identity = topic name OR "ns.name"
```

| Capability field | Generates port |
|---|---|
| each `emitsTopics[t]` | OUT / KAFKA / `t` |
| each `writesTables[ns.n]` | OUT / TABLE / `ns.n` |
| each `consumesTopics.literal[t]` and (if `pattern` set) one pattern IN port | IN / KAFKA |
| each `readsTables[ns.n]` | IN / TABLE / `ns.n` |

**Key consequence:** a component with empty `emitsTopics` has **zero KAFKA-OUT ports**; a component with empty `consumesTopics` has **zero KAFKA-IN ports**. The UI cannot draw a handle that does not exist, and the server cannot derive an edge to a port that does not exist.

### 2.4 Component-TYPE catalog (the pluggable palette)

A **component type** is the reusable template an enterprise registers once; a **component** is an instance of a type placed into an orchestration.

```
ComponentType {
  id:             String                 // e.g. "kafka_topic", "spark_streaming_transformer"
  kind:           String
  defaultLayer:   Option[String]
  label, icon:    String
  capabilitySlots: CapabilitySlots       // which quad fields this type may declare (canEmit/canConsume/canRead/canWrite)
  settingsSchema: List[FieldDescriptor]  // reuses the UI FIELD.TEXT/NUMBER/SELECT vocabulary
  drilldownTabs:  List[String]           // reuses the UI TAB vocabulary (logs, sparkUi, schema, ...)
  enabled:        Boolean
}
```

This is the runtime replacement for the three lockstep UI files. The palette, the validator's slot rules, the per-node settings form, and the drilldown tabs all read from `component_type`.

---

## 3. Channel model — Kafka topics + Iceberg tables as typed channels

The runtime graph is **bipartite**: two vertex families — **Components** and **Channels** — and no edge ever connects two components directly or two channels directly. A component reaches another component *only through a channel*, which is exactly the real runtime: `producer-svc → topic → bronze-ingestor → bronze.* table → silver-* → silver.* table → gold-* → gold.* table → trino`.

```
Channel {
  id:          String                    // e.g. "kafka.ingest.events.nppes", "tbl.bronze.nppes_npi_monthly"
  channelType: KAFKA_TOPIC | ICEBERG_TABLE
  topicName:   Option[String]            // when KAFKA_TOPIC
  table:       Option[TableRef]          // when ICEBERG_TABLE
  meta:        Map[String, JsValue]      // partitions, datasets[], format CoW/MoR, etc.
  enabled:     Boolean
}
```

Why channels are first-class (not just edge endpoints):

- A topic node sits **between** emitter and consumer (`producer → topic → bronze-ingestor`) — each leg independently port-checked, matching how `topology.json` already renders the 3 `kind:"topic"` nodes.
- Channels carry their own live status (`StatusService`: `topicStatus` via `KafkaService.describeTopic`, `tableStatus` via `IcebergService.describeTable`) — unchanged.
- Channels are the **referential anchor** for capability validation: a capability that names `bronze.foo` is only legal if a channel for `bronze.foo` exists.

---

## 4. DAG derivation + exact interdependency validation rules

### 4.1 Derivation (`GraphDeriver`, a pure function)

```
derive(components, channels):
  resolved = components.map(c => if c.capabilityMode == "dynamic" then resolveDynamic(c) else c)
  ports    = resolved.flatMap(compileToPorts)             // §2.3
  edges    = for (out <- ports if out.direction == OUT;
                  in  <- portsOfMatchingChannel(out))      // the channel vertex bridges them
             yield Edge(out.owner, channelFor(out), in.owner)
  return GraphView(nodes = components ++ channels, edges, violations = validate(...))
```

An edge exists **iff** a capability relation holds:

| Relation | Edge exists iff |
|---|---|
| `Component --emits--> Topic` | topic ∈ `component.emitsTopics` |
| `Topic --feeds--> Component` | `component.consumesTopics` literal contains, or pattern matches, the topic name |
| `Table --readBy--> Component` | table ∈ `component.readsTables` |
| `Component --writes--> Table` | table ∈ `component.writesTables` |

`resolveDynamic` for `config-transformer` reads enabled `transform_definition` rows (`SELECT definition FROM transform_definition WHERE enabled = TRUE`) and synthesizes its `readsTables`/`writesTables` from each def's sources/target — so its edges always reflect what the UI author actually wired, never a static placeholder. Reuses `TransformDefinitionRepository.listEnabled`.

**Edges are never persisted.** They are recomputed on read and on every catalog write, so the stored model *cannot encode an invalid wiring*. An optional `derived_edge` read-through cache (§5) exists only for performance and is rebuilt from capabilities, never authored.

### 4.2 The exact interdependency validation rules

Run in **both** places, mirroring `transform_definition`: server-side in an `OrchestrationService.validate()` that throws `BadRequestException` → 400 before persistence, **and** client-side as a mirror that gates Save and renders inline `Alert`s. `BLOCK` = reject (400 / disable Save); `WARN` = surface but allow.

| # | Rule | Level | Why / what it closes |
|---|---|---|---|
| R1 | **Referential integrity.** Every capability identity (`emitsTopics`, `consumesTopics.literal`, `readsTables`, `writesTables`) must resolve to a registered `channel`; every component's `typeId` must resolve to a `component_type`. | BLOCK | `reload()` never checked edge endpoints exist. |
| R2 | **Port existence.** A KAFKA-IN edge requires the target's `consumesTopics` to be non-empty; a KAFKA-OUT edge requires the source's `emitsTopics` to contain that topic. (Derivation guarantees this; validation asserts it for hand-crafted POSTs.) | BLOCK | — |
| R3 | **KAFKA-EMIT INVARIANT (the prompt's hard rule).** A component with empty `emitsTopics` has no KAFKA-OUT port and can **never** be the source of a topic-inbound edge. Restated: nothing may sit "behind" a Kafka topic (feeding it) unless it emits that topic. Only `producer-svc` qualifies today. | BLOCK (structural) | A non-emitting service can never produce to a topic. |
| R4 | **KAFKA-CONSUME INVARIANT.** A topic may only feed a component whose `consumesTopics` (literal or pattern) matches the topic name. Only `bronze-ingestor` (`ingest.events.*`) matches today, so `topic → silver-transformer` (silver has no kafka-in port) is **unconstructable** and, if forced via raw POST, rejected. | BLOCK (structural) | The exact example the prompt names. |
| R5 | **Data-kind compatibility.** An OUT port may only connect to an IN port of the same `dataKind` (KAFKA↔KAFKA, TABLE↔TABLE). Cross-kind (e.g. topic → table-reader) is impossible — the capability field itself is typed. | BLOCK (structural) | — |
| R6 | **Table-read match.** A `Table → Component` edge is legal only if the component's `readsTables` contains `(ns,name)`. | BLOCK | — |
| R7 | **Table-write match.** A `Component → Table` edge is legal only if `writesTables` contains `(ns,name)`. | BLOCK | — |
| R8 | **Acyclicity.** The component-projection (c1 ⤳ c2 when they share a channel with c1 writing/emitting and c2 reading/consuming) must be a DAG; reject cycles via topological sort. | BLOCK | No cycle check exists anywhere today (`gold → bronze` would load silently). |
| R9 | **Single-writer.** At most one component may declare a given `writesTables` target (the runtime is one Spark app per table). Two writers → flag. | WARN (configurable to BLOCK) | Concurrent MERGE into one table is usually a misconfig. |
| R10 | **Layer ordering.** When the deployment enables ordered layers, an edge whose source layer ranks after its target (e.g. `gold → bronze`) is flagged. Disabled for non-medallion domains to stay domain-agnostic. | WARN | Surfaces accidents the static model allowed. |
| R11 | **Dangling capability / unreachable channel.** A declared `consumesTopics`/`readsTables` with no emitter/writer in the orchestration, or a channel read with no writer, is an unsatisfied input. | WARN | Catches the real `nppes_pracloc` vs `nppes_practice_location` dataset_id mismatch (producer maps `nppes_pracloc`, bronze expects wireId `nppes_practice_location`, so `bronze.nppes_practice_location` never fills). |
| R12 | **Job-registry consistency.** A `spark_*` component's `jobId` must exist in `jobs.registry[]` (the two lists are coupled today only by stringly `jobId == id` convention with no check). | BLOCK | — |
| R13 | **Dynamic-capability resolution.** For `capabilityMode == "dynamic"` (config-transformer), capabilities are resolved at derive time and the resulting edges pass R1–R8 like any other; static edges for such a node are advisory only. | n/a | Honors that its real graph is DB-driven. |
| R14 | **Connected orchestration.** Composing an `OrchestrationDefinition` over a set of components is rejected if they are not weakly connected through derived channels (no orchestration across components with no real data relationship). | BLOCK | — |
| R15 | **Manual-override flagging.** If an operator forces a capability the deriver would not produce (explicit `override` flag), the backend stores it but tags `typingViolation=true` with the violated rule; it renders red/dashed and never silently becomes a normal edge. | WARN (visible) | Escape hatch without corrupting the graph. |

---

## 5. Slick / Postgres data model (DDL sketch)

All new tables live in the existing `control_plane` database (alongside `job_runs`, `topology_customization`, `transform_definition`), accessed via Slick 3.5 through `play-slick`'s `DatabaseConfigProvider` (config `slick.dbs.controlplane` in `application.conf`). Each repository follows the `TransformDefinitionRepository` template: `ensureSchema()` best-effort on init, authoritative `*_json JSONB` + denormalized filter columns, `ON CONFLICT DO UPDATE`, and **graceful degrade** to an in-process `ConcurrentHashMap` when `control-plane.db.url` is blank or the DB fails. JSONB ↔ case-class via the existing `play.api.libs.json` formats (`models/JsonFormats.scala`), `Json.stringify`/`Json.parse` exactly as the transform repo does today.

**Design invariant: there is NO `edge` table.** Edges are a derived view.

```sql
-- (A) Pluggable type/palette catalog — replaces the hardcoded NODE_PALETTE.
CREATE TABLE IF NOT EXISTS component_type (
    id              TEXT        PRIMARY KEY,                -- e.g. 'kafka_topic', 'spark_streaming_transformer'
    kind            TEXT        NOT NULL,
    default_layer   TEXT,
    descriptor      JSONB       NOT NULL,                   -- capabilitySlots + settingsSchema + drilldownTabs (authoritative)
    enabled         BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_component_type_kind ON component_type(kind);

-- (B) Component instances — authoritative capability quad lives in `capability` JSONB.
CREATE TABLE IF NOT EXISTS component (
    id               TEXT        PRIMARY KEY,
    type_id          TEXT        NOT NULL,                  -- → component_type.id (validated in app, R1)
    kind             TEXT        NOT NULL,
    layer            TEXT,
    label            TEXT,
    capability       JSONB       NOT NULL,                  -- {emitsTopics,consumesTopics,readsTables,writesTables}
    capability_mode  TEXT        NOT NULL DEFAULT 'static', -- 'static' | 'dynamic'
    capability_source TEXT,                                 -- e.g. 'transform_definition'
    job_id           TEXT,
    container_name   TEXT,
    spark_ui_url     TEXT,
    meta             JSONB       NOT NULL DEFAULT '{}'::jsonb,
    enabled          BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_component_kind  ON component(kind);
CREATE INDEX IF NOT EXISTS ix_component_layer ON component(layer);

-- (C) Typed channels (Kafka topics + Iceberg tables). Edges are derived against these.
CREATE TABLE IF NOT EXISTS channel (
    id            TEXT        PRIMARY KEY,
    channel_type  TEXT        NOT NULL CHECK (channel_type IN ('KAFKA_TOPIC','ICEBERG_TABLE')),
    topic_name    TEXT,                                     -- when KAFKA_TOPIC
    namespace     TEXT,                                     -- when ICEBERG_TABLE
    table_name    TEXT,                                     -- when ICEBERG_TABLE
    meta          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    enabled       BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_channel_type ON channel(channel_type);

-- (D) Named, versioned orchestration compositions — modeled 1:1 on transform_definition.
CREATE TABLE IF NOT EXISTS orchestration_definition (
    id            TEXT        PRIMARY KEY,
    name          TEXT        NOT NULL,
    version       INT         NOT NULL DEFAULT 1,
    definition    JSONB       NOT NULL,                     -- {componentIds[], layerOrder[], schedule?} (authoritative)
    enabled       BOOLEAN     NOT NULL DEFAULT FALSE,
    created_by    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (name, version)
);
CREATE INDEX IF NOT EXISTS ix_orch_def_enabled ON orchestration_definition(enabled);

-- (E) Run + (F) run-step status plane — the observability hole hipr-api/BatchLoad lacked.
CREATE TABLE IF NOT EXISTS orchestration_run (
    id               BIGSERIAL   PRIMARY KEY,
    orchestration_id TEXT        NOT NULL,
    version          INT         NOT NULL,
    state            TEXT        NOT NULL,                  -- PENDING|RUNNING|COMPLETED|FAILED|CANCELLED
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    triggered_by     TEXT,
    error            TEXT
);
CREATE INDEX IF NOT EXISTS ix_orch_run_orch ON orchestration_run(orchestration_id, started_at DESC);

CREATE TABLE IF NOT EXISTS orchestration_run_step (
    id            BIGSERIAL   PRIMARY KEY,
    run_id        BIGINT      NOT NULL REFERENCES orchestration_run(id),
    component_id  TEXT        NOT NULL,
    ordinal       INT         NOT NULL,                     -- from topological sort of derived edges
    state         TEXT        NOT NULL,                     -- PENDING|STARTED|DONE|FAILED|SKIPPED
    attempt       INT         NOT NULL DEFAULT 1,
    submission_id TEXT,                                     -- Spark REST submissionId (links to job_runs)
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    error         TEXT
);
CREATE INDEX IF NOT EXISTS ix_orch_run_step_run ON orchestration_run_step(run_id, ordinal);

-- (G) OPTIONAL read-through cache for very large graphs. Rebuilt from capabilities, never authored.
CREATE TABLE IF NOT EXISTS derived_edge (
    orchestration_id TEXT NOT NULL,
    source_id        TEXT NOT NULL,
    channel_id       TEXT NOT NULL,
    target_id        TEXT NOT NULL,
    derived_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (orchestration_id, source_id, channel_id, target_id)
);
```

**Reused as-is:** `job_runs` (Spark submission bookkeeping, written by `JobServiceImpl.recordJobRun`), the `audit` schema (`audit.job_lifecycle` etc. via the `AuditService` bound in `Module.scala`), and `transform_definition` (now *also* read by `GraphDeriver.resolveDynamic`). `topology_customization` is **superseded** by `component`+`channel`+`orchestration_definition`; keep it transitionally only to import an existing overlay as capability deltas, then retire it. `conf/topology.json` becomes a one-time **seed importer** into `component` + `channel` rows (its `meta.consumes` strings map directly onto `consumesTopics`/`readsTables`), after which it is retired.

**Slick wiring:** add `slick.dbs.controlplane`-backed repos `ComponentTypeRepository`, `ComponentRepository`, `ChannelRepository`, `OrchestrationDefinitionRepository`, `OrchestrationRunRepository` — each a `@Singleton @Inject (dbConfigProvider, dbProps)` class with the same `ensureSchema()/run()/degrade()` shape as `TransformDefinitionRepository`. No new datasource; reuse the configured one.

---

## 6. Play REST API (endpoints)

New routes in `conf/routes`, namespaced under the existing `/api/v1` (+ one `/internal` for the engine), preserving the byte-for-byte contract style the UI depends on. Controllers are thin (`@Inject` the service, return `Json.toJson(...)`), exactly like `TransformDefinitionController` / `TopologyController`.

```
# ---- component types (pluggable palette catalog) -------------------------------
GET    /api/v1/orchestration/component-types                 ...ComponentTypeController.list
GET    /api/v1/orchestration/component-types/:id             ...ComponentTypeController.get(id)
POST   /api/v1/orchestration/component-types                 ...ComponentTypeController.create
PUT    /api/v1/orchestration/component-types/:id             ...ComponentTypeController.update(id)
DELETE /api/v1/orchestration/component-types/:id             ...ComponentTypeController.delete(id)

# ---- components (capability instances) -----------------------------------------
GET    /api/v1/orchestration/components                      ...ComponentController.list(kind: Option[String])
GET    /api/v1/orchestration/components/:id                  ...ComponentController.get(id)
POST   /api/v1/orchestration/components                      ...ComponentController.create        # validate R1-R7 on write
PUT    /api/v1/orchestration/components/:id                  ...ComponentController.update(id)
DELETE /api/v1/orchestration/components/:id                  ...ComponentController.delete(id)

# ---- channels (kafka topics + iceberg tables) ----------------------------------
GET    /api/v1/orchestration/channels                        ...ChannelController.list(type: Option[String])
POST   /api/v1/orchestration/channels                        ...ChannelController.create
PUT    /api/v1/orchestration/channels/:id                    ...ChannelController.update(id)
DELETE /api/v1/orchestration/channels/:id                    ...ChannelController.delete(id)

# ---- orchestrations (named, versioned compositions) ----------------------------
GET    /api/v1/orchestrations                                ...OrchestrationController.list(enabled: Option[Boolean])
GET    /api/v1/orchestrations/:id                            ...OrchestrationController.get(id)
POST   /api/v1/orchestrations                                ...OrchestrationController.create     # full validate → 400
PUT    /api/v1/orchestrations/:id                            ...OrchestrationController.update(id)
DELETE /api/v1/orchestrations/:id                            ...OrchestrationController.delete(id)
POST   /api/v1/orchestrations/:id/validate                   ...OrchestrationController.validate(id)   # {violations[]} pre-check
POST   /api/v1/orchestrations/:id/run                        ...OrchestrationController.run(id)
POST   /api/v1/orchestrations/:id/stop                       ...OrchestrationController.stop(id)
GET    /api/v1/orchestrations/:id/runs                       ...OrchestrationController.runs(id)        # + steps

# ---- derived graph (the GENERIC replacement for the static topology) -----------
# Same envelope shape as today's GET /api/v1/pipeline/topology, but `edges` are DERIVED
# and a `violations[]` array is added. Existing UI status overlay keeps working by node id.
GET    /api/v1/orchestration/graph                           ...GraphController.graph(orchestrationId: Option[String])

# ---- engine-facing -------------------------------------------------------------
GET    /internal/orchestrations                              ...OrchestrationController.listEnabled    # mirror of /internal/transform-definitions
```

**Triggering reuses the proven seam, generalized.** `OrchestrationController.run` → `OrchestrationService.run`:
1. derive + validate the graph (must be clean of BLOCK violations);
2. topologically sort components by derived edges (real dependency order — replaces hipr-api's hardcoded 3 phases);
3. open an `orchestration_run` + per-component `orchestration_run_step` rows;
4. dispatch each component via the **runner registry** (Guice `Map[kind, ComponentRunner]`): `spark_*` → existing `JobService.act("start")` → `SparkMasterClient` REST submit; `service` → REST/replay (`IngestionService` / `/ingest/replay`); future kinds add a runner with zero engine change;
5. record lifecycle (STARTED/DONE/FAILED/COMPLETED) to `orchestration_run_step` **and** mirror to `audit` + `job_runs` via `recordJobRun`, fixing hipr-api's "only error events, nothing persisted" gap.

> Note on runtime reality: the components are long-running Structured Streaming + one batch loop, not Airflow-style tasks. "Run an orchestration" therefore means *enable + start its components in dependency order and track them*, not schedule discrete task executions. This matches the deployed runtime and avoids inventing a scheduler the system does not need.

---

## 7. UI plan (React + MUI + @xyflow/react)

The change in one line: the operator **edits components, channels, and capabilities; edges are read-only derived output.** Generalize the three UI patterns already proven to work (the `nodeTypeConfig` registry, the overlay-merge machinery, and `TransformBuilder`'s validate-and-gate UX).

### 7.1 Canvas (`ReactFlowDag.jsx`, reused)
- Renders the **derived** graph from `GET /api/v1/orchestration/graph`. Keeps `DagFlowNode` / animated `DagFlowEdge` styling, dagre layout, hover-focus, status overlay (colors by layer, edges animated when upstream status ∈ {ok, running, degraded, …}), 2s status poll.
- Nodes render **typed connection handles, one per declared port** — KAFKA/TABLE color-coded, OUT on the right, IN on the left. A node with empty `emitsTopics` simply shows **no kafka-out handle**: the invariant is *visible*.

### 7.2 Compose / wire
- In edit mode, `onConnect` no longer writes a raw overlay edge (today `overlayAddEdge` only blocks self-loops + dupes). Dragging from an OUT handle highlights **only** compatible IN handles (same `dataKind` + matching topic/table identity, via the client `validateGraph` mirror); incompatible targets are dimmed and un-droppable. **An operator literally cannot drop a Kafka edge onto a silver transformer** (it has no kafka-in handle).
- Dropping onto a channel adds the topic/table to the source component's `emits`/`writes` or the target's `consumes`/`reads` (capability edit), then re-derives. Inline `Alert` lists any R1–R15 violations and gates Save — the exact pattern `TransformBuilder` uses for `validation.errors`.

### 7.3 Component / type registration (no code)
- `AddNodeDialog` is generalized from the hardcoded 10-entry `NODE_PALETTE` to a backend-served catalog: `GET /api/v1/orchestration/component-types`. Each entry is a `ComponentType` template (kind, layer, capability slots, settings schema, drilldown tabs). Dropping one instantiates a `component`; its ports and legal wirings come from the registry, not from three source files in lockstep.
- `NodeSettingsPanel` renders the type's `settingsSchema` (reuse `FIELD.TEXT/NUMBER/SELECT`) and writes `component.capability` / `meta`.
- A **type-authoring modal** (the `AddNodeDialog` seam) lets an operator define a *new* type's capability slots, settings fields, and drilldown tabs and `POST` it to `component-types` — no frontend edit.

### 7.4 Orchestration catalog (model on `TransformsPage`)
- New **Orchestrations** page: list / create / clone / enable / disable / edit named-versioned orchestrations (the `enabled` toggle deploys/undeploys in place, like the transform switch), replacing the single global custom overlay.
- A **Run / Stop** action with **run history** (from `orchestration_run` + `_step`); the derived topological order is shown before dispatch. Enabling an orchestration makes its `spark_*` components controllable on the existing Jobs page / `JobControlTab`.

### 7.5 How violations are surfaced
- **At draw time:** incompatible handles are non-droppable (structural prevention).
- **On the canvas:** any WARN-level or forced-override edge renders **red dashed**; hovering shows the violated rule (R9/R10/R11/R15).
- **On Save:** BLOCK violations populate a top inline `Alert` listing each rule + offending node/port, and Save is disabled — identical to `TransformBuilder`. The server independently returns 400 with a structured `violations[]`, so a raw API call cannot bypass the UI.
- **A "Capabilities" drilldown tab** (read-mostly) shows a component's `emits/consumes/reads/writes` so operators see *why* each edge exists, killing the edge-vs-`meta.consumes` drift.

### 7.6 RTK Query (`pipelineApi.js`, extended)
Add slices mirroring the existing `transform` slice: `getComponentTypes`, `getComponents`/`saveComponent`/`deleteComponent`, `getChannels`/`saveChannel`, `getOrchestrations`/`getOrchestration`/`saveOrchestration`/`deleteOrchestration`/`validateOrchestration`/`runOrchestration`, and `getOrchestrationGraph`. Tag-based invalidation (`ComponentType`, `Component`, `Channel`, `Orchestration`, `Graph`), pass-through normalizers (the pattern intended for stable new contracts). Status stays the existing 2s `getStatus` poll keyed by node id.

---

## 8. Pluggability — any enterprise plugs in its own components/orchestrations with ZERO code

Pluggability is achieved by making **both the type system and the runtime registry data/registration-driven**:

1. **New component type = one `component_type` row** (kind, capability slots, settings schema, drilldown tabs). No Scala/React change; the palette, validator slot-rules, settings form, and renderer all read it at runtime. Fixes the three-place lockstep.
2. **New component instance = one `component` row** with its capability quad. Edges to/from it derive automatically and are validated by R1–R15.
3. **New whole domain = a fresh set of `component_type` + `channel` + `component` + `orchestration_definition` rows.** Nothing in the engine names bronze/silver/gold, NPPES, or FHIR. **Medallion layering is just `component.layer` + the optional, toggleable R10 layer-order rule** — a non-lakehouse enterprise omits it; an enterprise with `ingest → curated → serving` defines those lanes in `orchestration_definition.layerOrder`. Topic/table identities are plain strings.
4. **New transport (beyond Kafka/Iceberg)** = add a `PortKind` + a match rule in the shared module (e.g. `S3_PREFIX`, `HTTP`). This is the one extension that touches code, and it is isolated to the shared vocabulary module.
5. **New execution backend (beyond Spark-Standalone REST)** = add a `ComponentRunner` to the Guice multibinding `Map[kind, ComponentRunner]` (Airflow / K8s Job / Camunda / plain HTTP, templated on hipr-api's `RestTemplate` remote-task pattern). The orchestration model is unchanged; `JobService.doStart`'s `SPARK_*` branch becomes one `SparkRunner` impl.
6. **Pluggable capability providers.** `capabilityMode` supports `static` (declared), `dynamic` (resolved from another registry — `config-transformer` ↔ `transform_definition`), and a future `introspected` provider (a component self-reports via a `/capabilities` endpoint or manifest). All feed the same `Capability` shape — the long-term path to eliminating hand-maintenance entirely.
7. **Shared vocabulary module** (`Capability`, `Channel`, `PortKind`, `ComponentKind`, `OrchestrationDefinition`, `RunStep`) so the API, validator, and engine share one definition — mirroring how `dr-common` factors `ReportType`/`Kafka*Payload`.
8. **Graceful degrade preserved.** Every repo falls back to in-memory when `control-plane.db.url` is blank (the `TransformDefinitionRepository` contract); the graph endpoint can seed from the imported `topology.json` baseline if the DB is unavailable — so the system never 500s on a missing control_plane DB.

---

## 9. Phased implementation checklist

Mapped to **control-plane-api** (Scala/Play/Slick) / **UI** (React) / **DB** (Postgres) / **docs**. Each phase is independently shippable and keeps the existing `topology.json`-served UI working until the cutover (Phase 5).

### Phase 0 — shared vocabulary + seed (foundation)
- [ ] **control-plane-api:** add `models` case classes `Capability`, `ConsumeSpec`, `Port`, `ComponentDescriptor`, `ComponentType`, `Channel`, `OrchestrationDefinition`, `OrchestrationRun(Step)` + `play-json` formats in `JsonFormats.scala`. Put them in a shared package so a future engine can depend on them.
- [ ] **DB:** add tables A–F (G optional) from §5 to `infra/postgres/init.sql` (idempotent `CREATE TABLE IF NOT EXISTS`).
- [ ] **control-plane-api:** write a one-shot **seed importer** that parses `conf/topology.json` (44 nodes / 76 edges, mapping `meta.consumes` → `consumesTopics`/`readsTables`, the 3 `kind:"topic"` nodes + 24 `kind:"table"` nodes → `channel` rows) and `jobs.registry[]` → `component.jobId`. Apply the analysis corrections (gold = streaming; maintenance-job out of DAG; flag the `nppes_pracloc` mismatch via R11).
- [ ] **docs:** this file.

### Phase 1 — capability registries + repos (read path)
- [ ] **control-plane-api:** `ComponentTypeRepository`, `ComponentRepository`, `ChannelRepository` — Slick 3.5, `ensureSchema/run/degrade` cloned from `TransformDefinitionRepository`; bind in `Module.scala`.
- [ ] **control-plane-api:** CRUD services + controllers for component-types / components / channels; routes in `conf/routes`.
- [ ] **UI:** add RTK Query slices `getComponentTypes` / `getComponents` / `getChannels` (read-only first).

### Phase 2 — derivation + validation engine (the heart)
- [ ] **control-plane-api:** `GraphDeriver` (pure `derive(components, channels)`), `resolveDynamic` reading `TransformDefinitionRepository.listEnabled`, and `OrchestrationService.validate` implementing **R1–R15** (throws `BadRequestException` → 400, returns structured `violations[]` for WARN).
- [ ] **control-plane-api:** `GraphController.graph` → `GET /api/v1/orchestration/graph` returning the same envelope as `pipeline/topology` + `violations[]`.
- [ ] **control-plane-api:** unit tests — assert `topic → silver-transformer` is unconstructable / rejected (R3/R4); assert cycle rejection (R8); assert the `nppes_pracloc` dangling-input warning (R11). (Mirrors the existing `*Test.java` style.)
- [ ] **UI:** add `validateGraph` **client mirror** of R1–R15 (the `validateDefinition` analogue) in `features/pipeline/`.

### Phase 3 — orchestrations + trigger (control path)
- [ ] **control-plane-api:** `OrchestrationDefinitionRepository` + `OrchestrationRun(Step)Repository`; `OrchestrationService` (create/validate/run/stop/runs).
- [ ] **control-plane-api:** **runner registry** as Guice multibinding `Map[kind, ComponentRunner]`; refactor `JobService.doStart`'s `SPARK_*` branch behind a `SparkRunner`; add a `ServiceRunner` (REST/replay). Wire run/step lifecycle to `orchestration_run_step` + `audit` + `job_runs`.
- [ ] **control-plane-api:** orchestration routes incl. `/validate`, `/run`, `/stop`, `/runs`, `/internal/orchestrations`.

### Phase 4 — UI generic compose / trigger / surface violations
- [ ] **UI:** canvas renders typed handles per port; `onConnect` re-derives + runs `validateGraph`; incompatible handles non-droppable; inline `Alert` gates Save (model on `TransformBuilder`).
- [ ] **UI:** generalize `AddNodeDialog` to fetch `component-types`; render `NodeSettingsPanel` from `settingsSchema`; add the **type-authoring** modal.
- [ ] **UI:** **Orchestrations** catalog page (list/clone/enable/run, model on `TransformsPage`) + **run history** view; add **Capabilities** drilldown tab; red-dashed WARN/override edges with rule tooltip.

### Phase 5 — cutover + cleanup
- [ ] **control-plane-api:** repoint `GET /api/v1/pipeline/topology` to the derived graph (or update the UI to consume `/orchestration/graph`); retire `TopologyServiceImpl`'s static load and the `topology_customization` overlay (keep the importer only).
- [ ] **UI:** remove the three lockstep files' hardcoded enums (`NODE_PALETTE` / `NODE_TYPE_CONFIG` / `nodeTypes`) in favor of the registry; remove the old overlay merge path.
- [ ] **DB:** drop `topology_customization` once the importer has run.
- [ ] **docs:** update `STATUS.md`; cross-link this doc from `02-design-3-control-plane-backend-api.md` and `02-design-4-streaming-orchestration.md`.

---

## 10. Trade-offs & open risks (carried forward honestly)

- **Structural, not policy.** The prompt's invariant holds by construction (empty `emitsTopics` ⇒ no kafka-out port), provable rather than lint-able. This is the central win.
- **Authoring shifts from "draw an edge" to "declare a capability."** Less direct for operators; mitigated by live derived-edge rendering, the Capabilities drilldown, and the R15 override escape hatch.
- **Capability accuracy becomes load-bearing.** If a Spark app changes what it reads/writes and its descriptor lags, the derived DAG drifts from reality (the `nppes_pracloc` bug is exactly this class). Mitigations: R9/R11 lint, dynamic resolution for `config-transformer`, and the future introspected-capability provider; optionally a periodic reconciliation job diffing declared vs code-derivable capabilities.
- **Derivation cost** is `O(out × in)` per data-kind — trivial at ~45 nodes; the optional `derived_edge` cache + `topology.refresh-seconds` hook (currently unused) cover larger graphs.
- **Two new registries + the existing `transform_definition`** is more moving parts than one static file, and the migration must reconcile `topology.json` + `jobs.registry[]` (coupled today only by stringly `jobId == id`). The seed importer absorbs this once.
- **No Airflow-style scheduler** is introduced — intentional, since the runtime is long-running streaming + one batch loop; "run" = start-in-dependency-order + track.
