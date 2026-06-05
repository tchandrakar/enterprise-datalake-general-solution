# RESUME STATE — datalake-poc + datalake-poc-material-ui

Durable checklist so work can resume cold (session cron `c68e62f3` fires ~1:42 AM 2026-06-06
to auto-resume in-session; this file is the fallback if that session is lost).

## Environment
- control-plane: HOST `java -jar datalake-poc/services/control-plane-api/target/control-plane-api.jar`
  on **:18086**, JDK26 = `/opt/homebrew/opt/openjdk/bin/java`. Relaunch env = `scripts/start-all.sh`
  lines 54-65 (SERVER_PORT=18086, CONTROL_PLANE_DB_URL=jdbc:postgresql://localhost:15432/control_plane …).
- UI: Vite dev on **:5173** (`services/pipeline-status-ui`, `npm run dev`).
- Host ports: postgres **15432**, trino **18085**, minio **19000**, kafka 19092, producer 18090.
- Query: `docker exec trino trino --execute "SELECT count(*) FROM lakehouse.<ns>.<tbl>"`.
- Transform defs: `curl http://localhost:18086/api/v1/transform-definitions`.
- Screenshots: Claude_Preview MCP, launch.json server name `pipeline-status-ui`.

## Pending — verify EACH with evidence, fix what's unfinished
1. **Cascade (datalake-poc)** — rebuilt + tables dropped + redeployed (be6lya1hi done).
   - payment-notice: extension-DDL fix applied, restarts dropped 13→2, no errors in log — likely OK, confirm `silver.fhir_payment_notice` has rows once init completes.
   - location: STILL `OutOfMemoryError: Java heap space` at the parquet write (stage ~19) even WITH `write.distribution-mode=hash`; table not created yet. Try: bump `SPARK_DRIVER_MEMORY` (compose anchor, default 2g) to 4g for silver-fhir-location and redeploy; and/or re-check after machine load drops (OOM may be aggravated by memory pressure from concurrent builds). Verify `silver.fhir_location` rows after.
2. **Silver `*_std` (datalake-poc)** — 8 `silver_*_std` defs seeded (native `hash()` row key).
   config-transformer engine should materialize `silver.<name>_std`. Confirm rows; if empty the
   silver `runOnce` fails at runtime (engine logs don't reach stdout) — diagnose projection/hash/bronze read.
3. **Gold marts (datalake-poc)** — confirmed: endpoint_mart=2000, organization_mart=25,
   practitioner_role_mart=1998, provider_payments=1461. Verify practitioner_mart, location_mart,
   payment_notice_mart materialized once their silver sources fill.
4. **React Flow DAG (datalake-poc-material-ui)** — agent rebuilt the pipeline DAG on
   `@xyflow/react` + dagre, MUI-styled nodes. Verify `npm install && npm run build` green +
   design-segregation grep clean, then `npm run dev` + screenshot /pipeline (minimap, draggable
   nodes, filters, drilldown). Fix any build/render issue.
5. **Topology** — gold service→table edges + `config-transformer` node added to topology.json
   (control-plane restarted). Confirm present in /pipeline.

## Done
Dark/light theme toggle (persisted); full-coverage Transform Builder auto-populate + columns dropdown;
backend coverage validation; 15 transform defs (7 gold + 8 silver); gold DAG wiring; batch config-transformer
engine (DF-inferred CTAS); replica created (landing/ symlinked).
