> NOTE: This design output is OBSOLETE. The user shifted Silver to FHIR-normalized — see 03-*-fhir.md files instead. Kept here for audit only.

# silver-schemas-OBSOLETE

## Design intent

"Fully denormalized Silver" in this POC means each Silver table is a **single self-contained analytical row** — all attributes that semantically belong to that grain are inlined as scalar columns, structs, or arrays of structs, with **no further normalization into child tables**. A consumer can answer 95% of provider-data questions from one Silver table with zero joins. We resolve the NPPES tension (one NPI but up to 15 taxonomies, 50 other-identifiers, mailing+practice addresses, authorized official) by collapsing the 330 Bronze columns into a single `silver.practitioner` row per NPI where multi-slot families become `array<struct<...>>` columns (taxonomies, other_identifiers) and single-cardinality groups become `struct<...>` columns (mailing_address, practice_address, authorized_official, dac_profile). We resolve the Open Payments tension (event-grain, naturally one row per payment) by keeping `silver.payment` at payment-record grain and **inlining a snapshot of provider attributes at payment time** (denormalized join against the practitioner state-as-of payment date) plus the up-to-5 drug/device slots as `array<struct<...>>`. We add `silver.practice_location` as a second grain (one row per NPI+location) because location-level analytics (geo rollups, service-area queries) need location as the primary key and inlining 1.19M locations as arrays inside practitioner would blow up scan cost.

## Silver table inventory

| Silver table | Grain (one row per ___) | Source Bronze tables | Partition spec | Write mode | Refresh trigger |
|---|---|---|---|---|---|
| silver.practitioner | NPI (provider) | bronze.nppes_npi, bronze.nppes_othername, bronze.nppes_deactivation, bronze.dac_national | `bucket(32, npi)`, `truncate(2, primary_practice_state)` | MoR MERGE (upsert) | Iceberg incremental stream on bronze.nppes_npi + bronze.dac_national snapshots |
| silver.practice_location | (NPI, location_seq) | bronze.nppes_npi (mailing+practice), bronze.nppes_pracloc, bronze.dac_national (addr_line_1/2) | `truncate(2, state)`, `bucket(16, npi)` | MoR MERGE | Stream on bronze.nppes_pracloc + bronze.nppes_npi |
| silver.endpoint | (NPI, endpoint_seq) | bronze.nppes_endpoint, bronze.nppes_npi (for provider attrs) | `bucket(16, npi)` | MoR MERGE | Stream on bronze.nppes_endpoint |
| silver.payment | Open Payments Record_ID | bronze.op_general_payments, silver.practitioner (point-in-time enrich) | `days(payment_date)`, `bucket(32, recipient_npi)` | MoR MERGE (idempotent on record_id) | Stream on bronze.op_general_payments |
| silver.provider_deactivation_event | (NPI, deactivation_date) | bronze.nppes_deactivation | `months(deactivation_date)` | MoR MERGE | Stream on bronze.nppes_deactivation |

Rationale for additions beyond the three recommended:
- `silver.endpoint` exists as its own grain because FHIR endpoint URLs are queried independently (interoperability use cases) and inlining 0.6M endpoints into practitioner array bloats the 9.55M practitioner rows.
- `silver.provider_deactivation_event` is event-grain audit history — deactivation has its own timeline distinct from current state, useful for "show me providers deactivated in the last 90 days."

## Per-table DDL sketch

### silver.practitioner

```sql
CREATE TABLE silver.practitioner (
  npi                          STRING        NOT NULL COMMENT '10-digit National Provider Identifier, business key',
  entity_type_code             STRING                 COMMENT '1=Individual, 2=Organization',
  replacement_npi              STRING                 COMMENT 'NPI that replaced this one (deactivation chain)',
  ein                          STRING                 COMMENT 'Employer Identification Number, orgs only',
  is_deactivated               BOOLEAN       NOT NULL COMMENT 'TRUE if appears in nppes_deactivation and not reactivated',
  enumeration_date             DATE                   COMMENT 'NPI first issued',
  last_update_date             DATE                   COMMENT 'NPPES last-update date',
  deactivation_date            DATE                   COMMENT 'NULL if active',
  reactivation_date            DATE                   COMMENT 'NULL if never reactivated',
  sex_code                     STRING                 COMMENT 'M/F, individuals only',
  is_sole_proprietor           STRING                 COMMENT 'Y/N/X',
  is_organization_subpart      STRING                 COMMENT 'Y/N/X, orgs only',
  parent_organization_lbn      STRING                 COMMENT 'Parent org legal business name',
  parent_organization_tin      STRING                 COMMENT 'Parent org TIN',

  legal_name                   STRUCT<
    last_name:          STRING,
    first_name:         STRING,
    middle_name:        STRING,
    name_prefix:        STRING,
    name_suffix:        STRING,
    credential_text:    STRING
  >                                                    COMMENT 'Provider legal name (individuals)',

  organization_name            STRING                 COMMENT 'Provider Organization Name LBN (orgs only)',

  other_names                  ARRAY<STRUCT<
    other_last_name:    STRING,
    other_first_name:   STRING,
    other_middle_name:  STRING,
    other_name_prefix:  STRING,
    other_name_suffix:  STRING,
    other_credential:   STRING,
    other_name_type:    STRING       COMMENT '1=Former,2=Prof,3=DBA,4=Former legal,5=T/A'
  >>                                                   COMMENT 'Joined from bronze.nppes_othername',

  mailing_address              STRUCT<
    line_1:             STRING,
    line_2:             STRING,
    city:               STRING,
    state:              STRING,
    postal_code:        STRING,
    country_code:       STRING,
    telephone:          STRING,
    fax:                STRING
  >                                                    COMMENT 'NPPES Provider Business Mailing Address',

  primary_practice_address     STRUCT<
    line_1:             STRING,
    line_2:             STRING,
    city:               STRING,
    state:              STRING,
    postal_code:        STRING,
    country_code:       STRING,
    telephone:          STRING,
    fax:                STRING
  >                                                    COMMENT 'NPPES Provider Business Practice Location Address',

  primary_practice_state       STRING                 COMMENT 'Hoisted from primary_practice_address.state for partitioning',

  taxonomies                   ARRAY<STRUCT<
    slot:               INT          COMMENT '1-15 slot index from NPPES',
    taxonomy_code:      STRING,
    license_number:     STRING,
    license_state:      STRING,
    is_primary:         BOOLEAN,
    taxonomy_group:     STRING       COMMENT 'NPPES Healthcare Provider Taxonomy Group _1..15'
  >>                                                   COMMENT 'Up to 15 taxonomy slots collapsed; filter is_primary=true for primary',

  other_identifiers            ARRAY<STRUCT<
    slot:               INT          COMMENT '1-50 from NPPES',
    identifier:         STRING,
    type_code:          STRING       COMMENT '01=Other,02=Medicaid,04=Medicare ID,05=Medicare NPI,06=Medicare OSCAR,08=Medicare PIN',
    state:              STRING,
    issuer:             STRING
  >>                                                   COMMENT 'Up to 50 Other Provider Identifier slots collapsed',

  authorized_official          STRUCT<
    last_name:          STRING,
    first_name:         STRING,
    middle_name:        STRING,
    title_or_position:  STRING,
    telephone:          STRING,
    name_prefix:        STRING,
    name_suffix:        STRING,
    credential:         STRING
  >                                                    COMMENT 'Orgs only; NPPES Authorized Official block',

  dac_profile                  STRUCT<
    pac_id:                          STRING,
    enrollment_id:                   STRING,
    medical_school:                  STRING,
    graduation_year:                 INT,
    primary_specialty:               STRING,
    secondary_specialties:           ARRAY<STRING>,
    telehealth_indicator:            BOOLEAN,
    group_pac_id:                    STRING,
    group_legal_business_name:       STRING,
    group_member_count:              INT,
    hospital_affiliation_ccns:       ARRAY<STRING>,
    pqrs_measures_count:             INT,
    accepts_medicare_assignment:     STRING        COMMENT 'Y/M/blank'
  >                                                    COMMENT 'Joined from bronze.dac_national on NPI; NULL when NPI not in DAC',

  _silver_ingest_ts            TIMESTAMP     NOT NULL COMMENT 'When this Silver row was last written',
  _src_nppes_event_ts          TIMESTAMP              COMMENT 'Upstream Bronze _src_event_ts at merge time',
  _src_dac_event_ts            TIMESTAMP              COMMENT 'Upstream DAC _src_event_ts at merge time',
  _src_nppes_dataset_ver       STRING                 COMMENT 'NPPES monthly file version'
)
USING iceberg
PARTITIONED BY (bucket(32, npi), truncate(2, primary_practice_state))
TBLPROPERTIES (
  'format-version' = '2',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read'
);
```

**Business key:** `npi`.

**MERGE INTO logic (foreachBatch):** Each micro-batch reads new snapshots from `bronze.nppes_npi`, `bronze.nppes_othername`, `bronze.nppes_deactivation`, and `bronze.dac_national` via Iceberg incremental snapshot stream. The batch DF is reshaped: 15 taxonomy slot column-groups are stacked into a single `taxonomies` array using `array(struct(...), struct(...), ..., struct(...))` then `filter(... -> code IS NOT NULL)`; same pattern for the 50 identifier slots. Mailing/practice addresses become structs via `struct(line_1, line_2, ...)`. `bronze.nppes_othername` is grouped by NPI into the `other_names` array, then left-joined onto the NPPES batch. `bronze.dac_national` is left-joined onto NPI to populate `dac_profile`. The deactivation table feeds `is_deactivated` and `deactivation_date`. Final `MERGE INTO silver.practitioner USING batch ON target.npi = batch.npi WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`.

**Expected row count after first full load:** ~9.55M (matches bronze.nppes_npi).

---

### silver.practice_location

```sql
CREATE TABLE silver.practice_location (
  npi                          STRING        NOT NULL COMMENT 'Owning provider NPI',
  location_seq                 INT           NOT NULL COMMENT 'Stable sequence within (NPI): 0=NPPES practice addr, 1=NPPES mailing addr if distinct, 2..=rows from nppes_pracloc',
  location_id                  STRING        NOT NULL COMMENT 'Synthetic key sha1(npi || normalized_address); idempotency anchor',
  location_role                STRING        NOT NULL COMMENT 'PRIMARY_PRACTICE | MAILING | ADDITIONAL_PRACTICE',

  address                      STRUCT<
    line_1:             STRING,
    line_2:             STRING,
    city:               STRING,
    state:              STRING,
    postal_code:        STRING,
    country_code:       STRING,
    telephone:          STRING,
    fax:                STRING,
    telephone_extension:STRING
  >                                                    COMMENT 'Address block; nppes_pracloc adds telephone_extension',

  state                        STRING        NOT NULL COMMENT 'Hoisted from address.state for partition pruning',
  postal_code_5                STRING                 COMMENT 'Normalized 5-digit ZIP',

  provider_snapshot            STRUCT<
    entity_type_code:        STRING,
    organization_name:       STRING,
    legal_last_name:         STRING,
    legal_first_name:        STRING,
    primary_taxonomy_code:   STRING,
    primary_specialty:       STRING,
    is_deactivated:          BOOLEAN
  >                                                    COMMENT 'Light inlined provider attrs for location-grain queries without join',

  _silver_ingest_ts            TIMESTAMP     NOT NULL,
  _src_event_ts                TIMESTAMP              COMMENT 'Source Bronze event_ts',
  _src_dataset_ver             STRING
)
USING iceberg
PARTITIONED BY (truncate(2, state), bucket(16, npi))
TBLPROPERTIES (
  'format-version' = '2',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read'
);
```

**Business key:** `location_id` (= `sha1(npi || lower(trim(line_1)) || lower(trim(city)) || state || postal_code_5)`).

**MERGE INTO logic (foreachBatch):** Each batch unions three sources: (a) `bronze.nppes_npi` projected as the primary practice location row, (b) the same row's mailing address as a second row (only emitted if mailing != practice), (c) all rows from `bronze.nppes_pracloc` keyed by NPI. The batch DF computes `location_id = sha1_hex(...)` and joins back to `silver.practitioner` to fill `provider_snapshot`. Then `MERGE INTO silver.practice_location USING batch ON target.location_id = batch.location_id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`. Locations no longer present in source must be tombstoned — handled via a periodic compaction job that diffs against the latest NPPES snapshot and DELETEs orphaned location_ids.

**Expected row count after first full load:** ~10.7M (9.55M NPPES practice + ~1.19M from nppes_pracloc + mailing-distinct rows).

---

### silver.endpoint

```sql
CREATE TABLE silver.endpoint (
  npi                          STRING        NOT NULL,
  endpoint_seq                 INT           NOT NULL COMMENT 'Stable seq within NPI',
  endpoint_id                  STRING        NOT NULL COMMENT 'sha1(npi || endpoint_type || endpoint_url)',

  endpoint_type                STRING                 COMMENT 'NPPES Endpoint Type code',
  endpoint_type_description    STRING,
  endpoint                     STRING                 COMMENT 'Endpoint URL or address',
  affiliation                  STRING                 COMMENT 'Y/N',
  endpoint_description         STRING,
  affiliation_legal_business_name STRING,
  use_code                     STRING,
  use_description              STRING,
  other_use_description        STRING,
  content_type                 STRING,
  content_description          STRING,
  other_content_description    STRING,

  endpoint_address             STRUCT<
    line_1:             STRING,
    line_2:             STRING,
    city:               STRING,
    state:              STRING,
    postal_code:        STRING,
    country_code:       STRING
  >,

  provider_snapshot            STRUCT<
    entity_type_code:   STRING,
    organization_name:  STRING,
    primary_taxonomy_code: STRING
  >,

  _silver_ingest_ts            TIMESTAMP     NOT NULL,
  _src_event_ts                TIMESTAMP,
  _src_dataset_ver             STRING
)
USING iceberg
PARTITIONED BY (bucket(16, npi))
TBLPROPERTIES (
  'format-version' = '2',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read'
);
```

**Business key:** `endpoint_id`.

**MERGE INTO logic (foreachBatch):** Read incremental rows from `bronze.nppes_endpoint`, compute `endpoint_id`, left-join `silver.practitioner` for `provider_snapshot`, then `MERGE INTO ... ON target.endpoint_id = batch.endpoint_id`. Source-driven deletes handled identically to practice_location via periodic reconciliation.

**Expected row count after first full load:** ~600K.

---

### silver.payment

```sql
CREATE TABLE silver.payment (
  record_id                    STRING        NOT NULL COMMENT 'Open Payments Record_ID, idempotency key',
  program_year                 INT           NOT NULL,
  payment_date                 DATE          NOT NULL,
  payment_publication_date     DATE,
  change_type                  STRING                 COMMENT 'NEW | CHANGED | UNCHANGED | ADDED | etc',

  recipient_npi                STRING                 COMMENT 'May be NULL — not all recipients have NPI',
  recipient_profile_id         STRING                 COMMENT 'CMS Open Payments Profile_ID',
  covered_recipient_type       STRING                 COMMENT 'PHYSICIAN | NON_PHYSICIAN_PRACTITIONER | TEACHING_HOSPITAL',

  recipient_name               STRUCT<
    first:              STRING,
    middle:             STRING,
    last:               STRING,
    suffix:             STRING
  >,

  recipient_address            STRUCT<
    line_1:             STRING,
    city:               STRING,
    state:              STRING,
    zip:                STRING,
    country:            STRING,
    province:           STRING
  >,

  recipient_license_states     ARRAY<STRING>          COMMENT 'License_State_Code1..5 collapsed',

  recipient_specialty          STRUCT<
    taxonomy_1:         STRING,
    taxonomy_2:         STRING,
    primary_text:       STRING,
    secondary_text:     ARRAY<STRING>  COMMENT 'Secondary 1..5'
  >,

  payer                        STRUCT<
    submitting_id:              STRING,
    submitting_name:            STRING,
    making_payment_id:          STRING,
    making_payment_name:        STRING,
    making_payment_state:       STRING,
    making_payment_country:     STRING
  >                                                    COMMENT 'Manufacturer or GPO',

  total_amount_usd             DECIMAL(18,2) NOT NULL,
  number_of_payments           INT,
  form_of_payment              STRING                 COMMENT 'Cash | In-kind | Stock | ...',
  nature_of_payment            STRING                 COMMENT 'Consulting Fee | Food and Beverage | ...',

  travel                       STRUCT<
    city:               STRING,
    state:              STRING,
    country:            STRING
  >,

  associated                   STRUCT<
    charity_indicator:                  STRING,
    third_party_payment_recipient:      STRING,
    contextual_info:                    STRING,
    delay_in_publication:               STRING,
    dispute_status_for_publication:     STRING
  >,

  associated_products          ARRAY<STRUCT<
    slot:                         INT     COMMENT '1-5 product slot',
    drug_biological_or_device:    STRING  COMMENT 'Drug | Biological | Device | Medical Supply',
    product_category:             STRING,
    name:                         STRING,
    ndc:                          STRING,
    pdi:                          STRING  COMMENT 'Product Device Identifier',
    associated_travel:            STRING
  >>                                                   COMMENT 'Up to 5 slots flattened',

  recipient_snapshot           STRUCT<
    nppes_entity_type_code:     STRING,
    nppes_organization_name:    STRING,
    nppes_primary_taxonomy:     STRING,
    dac_primary_specialty:      STRING,
    practice_state:             STRING,
    is_deactivated:             BOOLEAN
  >                                                    COMMENT 'Point-in-time provider attrs as of payment_date, joined from silver.practitioner',

  _silver_ingest_ts            TIMESTAMP     NOT NULL,
  _src_event_ts                TIMESTAMP,
  _src_dataset_ver             STRING
)
USING iceberg
PARTITIONED BY (days(payment_date), bucket(32, recipient_npi))
TBLPROPERTIES (
  'format-version' = '2',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read'
);
```

**Business key:** `record_id` (Open Payments guarantees uniqueness; CHANGED records reuse the same Record_ID).

**MERGE INTO logic (foreachBatch):** Read incremental rows from `bronze.op_general_payments` via Iceberg snapshot stream. Collapse `Indicate_Drug_or_Biological_or_Device_1..5`, `Product_Category_1..5`, `Name_of_Drug_1..5`, `NDC_1..5`, `PDI_1..5`, `Associated_Travel_1..5` into `associated_products` via `filter(array(struct(1,...),...), x -> x.drug_biological_or_device IS NOT NULL)`. Collapse `License_State_Code_1..5` and `Secondary_Specialty_1..5` similarly. Left-join `silver.practitioner` on `recipient_npi` to populate `recipient_snapshot` (note: point-in-time is approximated by latest practitioner row — acceptable for POC; productionizing would need an SCD2 practitioner view). Then `MERGE INTO silver.payment USING batch ON target.record_id = batch.record_id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *`. Records can legitimately update (Change_Type=CHANGED) so MATCHED-UPDATE is the normal path on republish.

**Expected row count after first full load:** ~15.4M (matches bronze.op_general_payments PY2024 General).

---

### silver.provider_deactivation_event

```sql
CREATE TABLE silver.provider_deactivation_event (
  npi                          STRING        NOT NULL,
  deactivation_date            DATE          NOT NULL,
  reactivation_date            DATE                   COMMENT 'NULL if not yet reactivated',
  event_id                     STRING        NOT NULL COMMENT 'sha1(npi || deactivation_date)',
  is_currently_deactivated     BOOLEAN       NOT NULL,
  _silver_ingest_ts            TIMESTAMP     NOT NULL,
  _src_event_ts                TIMESTAMP,
  _src_dataset_ver             STRING
)
USING iceberg
PARTITIONED BY (months(deactivation_date))
TBLPROPERTIES (
  'format-version' = '2',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read'
);
```

**Business key:** `event_id`.

**MERGE INTO logic (foreachBatch):** Stream `bronze.nppes_deactivation`, compute `event_id`, set `is_currently_deactivated = (reactivation_date IS NULL)`, `MERGE INTO ... ON target.event_id = batch.event_id`.

**Expected row count after first full load:** ~2-3M cumulative historic deactivations.

## Type-mapping conventions

| Source field family | Raw form | Spark/Iceberg type | Rationale |
|---|---|---|---|
| NPPES NPI | `"1234567890"` (10-digit string) | `STRING NOT NULL` | Identifier — never arithmetic, preserve leading-zero safety even though NPIs don't have leading zeros today |
| NPPES dates (Enumeration / Last Update / Deactivation / Reactivation) | `"MM/DD/YYYY"` text | `DATE` | Parsed with `to_date(col, 'MM/dd/yyyy')`; NULL on unparseable |
| NPPES Last Update Date timestamp variant | sometimes blank | `DATE` | Same; blanks coerced to NULL |
| NPPES License Number | mixed alphanumeric e.g. `"A12345"`, `"123-456"` | `STRING` | Never numeric — contains letters and hyphens |
| NPPES License State, all 2-letter states | `"VA"` | `STRING` | Fixed code; partition transform `truncate(2, ...)` matches naturally |
| NPPES Postal Code | `"22102"`, `"221021234"`, `"K1A 0B1"` | `STRING` (normalized 5-digit hoisted as separate `postal_code_5`) | International addresses break INT; we keep raw STRING and a normalized 5-digit derived col |
| NPPES Telephone / Fax | `"7035551212"` digits-only, sometimes formatted | `STRING` | Preserve format; never numeric |
| NPPES Y/N/X flags (Sole Proprietor, Org Subpart, Primary Taxonomy Switch) | `"Y"`/`"N"`/`"X"` | `BOOLEAN` for true booleans (is_primary, telehealth_indicator); `STRING` when "X" means "not answered" (is_sole_proprietor, is_organization_subpart) | Don't lose tri-state information |
| NPPES Sex Code | `"M"`/`"F"` | `STRING` | Coded enum |
| NPPES Entity Type Code | `"1"`/`"2"` | `STRING` | Coded enum, never arithmetic |
| DAC Graduation year | `"2003"` | `INT` | Year arithmetic is meaningful (age-of-credential) |
| DAC Number of group members | integer | `INT` | Arithmetic meaningful |
| DAC Telehealth indicator | `"Y"`/`"N"`/blank | `BOOLEAN` | Two-valued + NULL |
| Open Payments Record_ID | numeric string | `STRING NOT NULL` | Treated as opaque key |
| Open Payments Total_Amount_of_Payment_USDollars | `"123.45"` | `DECIMAL(18,2)` | Currency — never FLOAT/DOUBLE; 18,2 fits all known CMS values |
| Open Payments Number_of_Payments_Included_in_Total_Amount | integer | `INT` | Counting field |
| Open Payments Date_of_Payment, Payment_Publication_Date | `"MM/DD/YYYY"` | `DATE` | Same parser as NPPES |
| Open Payments Program_Year | `"2024"` | `INT` | Used for partition pruning / range filters |
| Open Payments NDC | `"0002-7510-01"` | `STRING` | Hyphens preserved |
| Open Payments PDI | mixed alphanumeric | `STRING` | |
| Open Payments multi-slot fields (License_State_Code_1..5, Secondary_Specialty_1..5) | 5 separate cols | `ARRAY<STRING>` (filtered for non-null) | Collapses Bronze sparsity into dense Silver array |
| Open Payments product slot 1..5 | 6 cols × 5 slots = 30 cols | `ARRAY<STRUCT<slot, drug_biological_or_device, product_category, name, ndc, pdi, associated_travel>>` | One element per active slot |
| NPPES taxonomy slot 1..15 | 4 cols × 15 slots = 60 cols | `ARRAY<STRUCT<slot, taxonomy_code, license_number, license_state, is_primary, taxonomy_group>>` | Same pattern |
| NPPES Other Provider Identifier slot 1..50 | 4 cols × 50 slots = 200 cols | `ARRAY<STRUCT<slot, identifier, type_code, state, issuer>>` | Same pattern; biggest sparsity win |
| Envelope `_ingest_ts`, `_src_event_ts`, `_silver_ingest_ts` | epoch millis | `TIMESTAMP` | UTC, Iceberg `timestamptz` semantics |
| Envelope `_kafka_offset` (Bronze only — not propagated) | long | `BIGINT` | Bronze envelope, dropped from Silver to reduce width |

## Schema-evolution governance for Silver

- **(a) New scalar column added by source (e.g. NPPES adds "Provider Subpart Reason Code" tomorrow):** Add the column to the Silver table via `ALTER TABLE silver.practitioner ADD COLUMN ...` — Iceberg v2 column adds are append-only metadata changes, safe for in-flight readers (existing snapshots see NULL). Add it in the silver Spark job's projection, redeploy. No backfill required: historical snapshots will read NULL for the new column, matching reality (source had no value before).

- **(b) Column renamed by source (e.g. "Provider First Name" → "Provider Given Name"):** Do **not** rename the Silver column. The Bronze ingest layer is the rename boundary — Bronze keeps a stable internal column name and the Bronze job maps the new source header to the existing Bronze column. Silver's projection from Bronze stays unchanged. If we ever do want to rename at Silver layer, use Iceberg's `ALTER TABLE ... RENAME COLUMN` — Iceberg's column IDs make this metadata-only and snapshot-safe.

- **(c) Column dropped by source (source stops emitting "Provider Suffix Text"):** Keep the Silver column. Silver job populates it as NULL going forward. No `DROP COLUMN` — that would break time-travel reads on old snapshots. The column becomes "deprecated" via documentation in the column comment (`COMMENT 'DEPRECATED 2026-09: source stopped emitting'`). Only drop if a hard breaking-change deprecation window has passed and we've explicitly run `EXPIRE SNAPSHOTS` past that date.

- **(d) Struct field added inside an array (Open Payments adds a 6th product slot field, e.g. `Therapeutic_Class`):** Iceberg supports nested column adds — `ALTER TABLE silver.payment ADD COLUMN associated_products.element.therapeutic_class STRING COMMENT '...'`. Older snapshots return NULL for that field on read. The Silver job must be redeployed with the updated struct projection in `array(struct(slot, drug_biological_or_device, ..., therapeutic_class), ...)`. Iceberg's per-field IDs guarantee the existing slot 1-5 elements stay readable across the change.

- **General rules enforced in CI:** (1) No `DROP COLUMN` or destructive `ALTER` is allowed without a migration ticket; the control-plane schema viewer surfaces a "destructive change requested" warning. (2) All `ALTER TABLE` runs through the control-plane API which records the change in a `silver_schema_change_log` Iceberg table for audit. (3) Type promotions only follow Iceberg-allowed widening rules (`INT`→`BIGINT`, `FLOAT`→`DOUBLE`, `DECIMAL(p,s)`→`DECIMAL(p',s)` for p' ≥ p); any narrowing or incompatible promotion requires a new column + dual-write + cutover.