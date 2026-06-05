# Source-to-FHIR mapping: dac-to-fhir

# DAC-to-FHIR Mapping Strategy

## DAC-to-FHIR strategy overview

DAC (Doctors & Clinicians) is a **Medicare PECOS enrollment + quality reporting** snapshot. It overlaps with NPPES on identity (NPI, name, address) but adds a distinct dimension: *who is enrolled with Medicare, in which group, at which hospital, and with what reported quality posture*. Treating DAC as a parallel source-of-truth would duplicate Practitioner/Organization rows and force downstream consumers to reconcile. Instead, we treat DAC as **enrichment over the NPPES-built FHIR skeleton**.

### Merge vs. create — decision matrix

| FHIR resource | DAC's role | Action |
|---|---|---|
| `Practitioner` (Type 1 NPI) | DAC NPI ⊆ NPPES NPI for individuals | **MERGE**: append identifiers, qualification, optional name |
| `Organization` (group, by PAC ID) | DAC introduces the *group practice* concept — NPPES has no Group PAC ID | **CREATE** new Organization rows keyed by Group PAC ID (id strategy: `dac-org-<groupPacId>`) |
| `Organization` (hospital, by CCN) | DAC references hospital CCNs but doesn't define them | **CREATE STUB** Organization rows keyed by CCN (id: `dac-org-ccn-<ccn>`) so HealthcareService can resolve `providedBy` — to be reconciled later if a CMS Hospital General Information dataset lands in Bronze |
| `Location` | DAC has practice address; usually duplicates an NPPES practice location | **MERGE if address fuzzy-matches an existing nppes-pl-* Location for this NPI; CREATE `dac-loc-<groupPacId>-<seq>` otherwise** |
| `PractitionerRole` | DAC = (Practitioner × Group × Location) — exactly the role pivot | **MERGE** into the NPPES-derived PractitionerRole when (npi, group org, location) align; **CREATE** new role when DAC reveals a group/hospital relationship NPPES didn't expose |
| `HealthcareService` | New concept introduced by DAC (telehealth + hospital affiliations) | **CREATE** — no NPPES analog |
| `Endpoint` | DAC has no endpoint data | Untouched |

### Conflict resolution rules

| Field | Winner | Loser handling |
|---|---|---|
| Legal name (`Practitioner.name[use=official]`) | **NPPES** (authoritative legal registry) | DAC name appended as `Practitioner.name[]` with `use='usual'` ONLY when surname or given differs after case-fold + diacritic-strip |
| Credential / suffix | **DAC** (kept current via PECOS re-enrollment, NPPES lags) | NPPES suffix preserved as additional `name[].suffix` entry |
| Gender | NPPES | DAC discarded if matches; flagged in `_dq_flags` if mismatch (do not silently overwrite) |
| Address (practice) | **DAC** for Medicare-enrolled practice locations (PECOS-validated); NPPES otherwise | Both kept as separate Location rows; PractitionerRole.location[] references whichever was active per source |
| Primary specialty | **DAC** (Medicare-billed specialty is the operative truth) | NPPES taxonomy retained as additional `PractitionerRole.specialty[]` entry |
| Telehealth | DAC only — no NPPES analog | n/a |

### Idempotency / re-runs

DAC enrichments use `_hash_natural_key = sha256(NPI || '|' || PAC_ID || '|' || ENROLLMENT_ID || '|' || GROUP_PAC_ID || '|' || dataset_ver)` so a republished DAC snapshot MERGEs cleanly on PractitionerRole. Practitioner-level enrichment hashes on `sha256(NPI || '|dac|' || dataset_ver)`.

---

## Target FHIR enrichments / new resources

### Enrichment to `silver.fhir_practitioner`

DAC adds Medicare enrollment identity, formal education, and may refine credential text. No structural change to the table — MERGE updates struct arrays.

| DAC column | FHIR path | Notes |
|---|---|---|
| PAC ID | `identifier[+]` where `system='http://cms.gov/identifiers/pac-id'`, `value=<PAC ID>`, `use='official'`, `type.coding={system:'http://terminology.hl7.org/CodeSystem/v2-0203', code:'PRN', display:'Provider number'}` | One per practitioner; PAC ID is stable across enrollments |
| Enrollment ID | `identifier[+]` where `system='http://cms.gov/identifiers/enrollment-id'`, `value=<Enrollment ID>`, `use='secondary'` | A practitioner can have multiple enrollment IDs (one per state/specialty enrollment) — array-append, do not dedupe |
| Medical school | `qualification[+].code = CodeableConcept{ coding:[{system:'http://terminology.hl7.org/CodeSystem/v2-0360', code:'MD', display:'Doctor of Medicine'}], text:'<Medical school name>' }` and `qualification[+].issuer = Reference{display:'<Medical school name>'}` | Issuer left as `display`-only reference because medical schools are not Bronze entities |
| Graduation year | `qualification[<same idx>].period.start = TO_DATE(<year> \|\| '-01-01')` | Year-only → Jan 1; downstream consumers know the precision is `YYYY` |
| Credential (e.g., "MD", "DO", "NP") | If non-null and not equal to existing `qualification.code.text`, append as new `qualification[+].code.text` AND mirror onto `name[official].suffix[+]` if not already present | DAC credential is the live PECOS value |
| Last/First/Middle/Suffix | Compared against `name[use=official]`. If different after normalize → append `name[+]` with `use='usual'`, fields populated | Avoid silent overwrites |
| Gender | Compared, written to `_dq_flags.gender_dac_nppes_mismatch:BOOLEAN` envelope-side if differ; no FHIR mutation | NPPES legal gender wins |

`meta.profile` already includes us-core-practitioner; no change. `meta.lastUpdated = greatest(existing, _src_event_ts)`.

### Enrichment / creation: `silver.fhir_organization` (Group-level)

DAC reveals **group practices** — a concept absent from NPPES individual records. One Organization per distinct **Group PAC ID** (NOT per row; aggregated across DAC rows sharing the same Group PAC ID).

```sql
CREATE TABLE lakehouse.silver.fhir_organization (
  id STRING NOT NULL,
  meta STRUCT<versionId:STRING, lastUpdated:TIMESTAMP, source:STRING, profile:ARRAY<STRING>, security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
  identifier ARRAY<STRUCT<use:STRING, type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>, system:STRING, value:STRING, period:STRUCT<start:DATE,end:DATE>, assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
  active BOOLEAN,
  type ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  name STRING,
  alias ARRAY<STRING>,
  telecom ARRAY<STRUCT<system:STRING, value:STRING, use:STRING, rank:INT, period:STRUCT<start:DATE,end:DATE>>>,
  address ARRAY<STRUCT<use:STRING, type:STRING, text:STRING, line:ARRAY<STRING>, city:STRING, district:STRING, state:STRING, postalCode:STRING, country:STRING, period:STRUCT<start:DATE,end:DATE>>>,
  partOf STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>,
  contact ARRAY<STRUCT<purpose:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>, name:STRUCT<use:STRING, text:STRING, family:STRING, given:ARRAY<STRING>, prefix:ARRAY<STRING>, suffix:ARRAY<STRING>, period:STRUCT<start:DATE,end:DATE>>, telecom:ARRAY<STRUCT<system:STRING, value:STRING, use:STRING, rank:INT, period:STRUCT<start:DATE,end:DATE>>>, address:STRUCT<use:STRING, type:STRING, text:STRING, line:ARRAY<STRING>, city:STRING, district:STRING, state:STRING, postalCode:STRING, country:STRING, period:STRUCT<start:DATE,end:DATE>>>>,
  endpoint ARRAY<STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>>,
  extension ARRAY<STRUCT<url:STRING, valueString:STRING, valueDecimal:DECIMAL(18,6), valueBoolean:BOOLEAN, valueInteger:INT, valueDate:DATE, valueDateTime:TIMESTAMP>>,
  _silver_ingest_ts TIMESTAMP,
  _src_bronze_table STRING,
  _src_event_ts TIMESTAMP,
  _src_dataset_ver STRING,
  _hash_natural_key STRING,
  _is_deleted BOOLEAN
)
USING iceberg
PARTITIONED BY (truncate(2, id))
TBLPROPERTIES (
  'write.format.default' = 'parquet',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode' = 'merge-on-read',
  'format-version' = '2',
  'commit.retry.num-retries' = '5'
);
```

| DAC column | FHIR path (for DAC-only Group Org rows) | Notes |
|---|---|---|
| Group PAC ID | `id = 'dac-org-' \|\| <Group PAC ID>` AND `identifier[+]{system:'http://cms.gov/identifiers/pac-id', value:<Group PAC ID>, use:'official'}` | Primary key |
| Group name | `name` | Aggregated: take MAX(non-null) per Group PAC ID; if conflicting names across rows, emit `alias[]` with the runners-up |
| Number of group members | `extension[+]{url:'http://cms.gov/extensions/group-member-count', valueInteger:<n>}` | Take MAX per Group PAC ID per dataset_ver |
| (constant) | `type[+] = {coding:[{system:'http://terminology.hl7.org/CodeSystem/organization-type', code:'prov', display:'Healthcare Provider'}], text:'Medicare Group Practice'}` | Indicates it's a Medicare-enrolled group |
| (constant) | `meta.profile += ['http://hl7.org/fhir/us/core/StructureDefinition/us-core-organization']` | |
| (constant) | `active = TRUE` if present in latest DAC snapshot, else `_is_deleted = TRUE` | |

Hospital stub Organizations (one per distinct CCN seen in DAC `Hospital affiliation CCN 1..5`):

| Source | FHIR path |
|---|---|
| Hospital CCN n | `id = 'dac-org-ccn-' \|\| <CCN>`, `identifier[+]{system:'http://cms.gov/identifiers/ccn', value:<CCN>, use:'official'}`, `type[+]={coding:[{system:'http://terminology.hl7.org/CodeSystem/organization-type', code:'prov', display:'Healthcare Provider'}], text:'Hospital'}`, `name = NULL` (unknown until reconciled with hospital dataset) |

### Enrichment to `silver.fhir_practitioner_role`

| DAC column | FHIR path | Notes |
|---|---|---|
| Enrollment ID | `identifier[+]{system:'http://cms.gov/identifiers/enrollment-id', value:<Enrollment ID>, use:'official'}` | The Enrollment ID is per-(practitioner, group, specialty); it's the natural identifier of the role |
| Primary specialty | `specialty[+] = CodeableConcept{coding:[{system:'http://nucc.org/provider-taxonomy', code:<mapped code>, display:<text>}], text:<DAC primary specialty>}` — if NUCC mapping table doesn't resolve, fall back to `coding:[{system:'http://cms.gov/identifiers/medicare-specialty', code:<DAC specialty text>}]` | Promoted to specialty[0] |
| Secondary specialty 1..4 | `specialty[+]` (same encoding as primary) | Preserve DAC order |
| Group PAC ID | `organization = Reference{reference:'Organization/dac-org-' \|\| <Group PAC ID>, type:'Organization', identifier:{system:'http://cms.gov/identifiers/pac-id', value:<Group PAC ID>}}` | NULL → no group reference |
| Address line 1/2 + City + State + Zip | `location[+] = Reference{reference:'Location/' \|\| <matched or created Location id>, type:'Location'}` | See Location matching logic below |
| Hospital affiliation CCN 1..5 | `healthcareService[+] = Reference{reference:'HealthcareService/' \|\| <HCS id>, type:'HealthcareService'}` | One HealthcareService per (practitioner, group, CCN) tuple |
| Telehealth (Y/N) | `extension[+]{url:'http://cms.gov/extensions/telehealth-offered', valueBoolean:<bool>}` | Also drives a HealthcareService extension; see below |
| PQRS measures count | `extension[+]{url:'http://cms.gov/extensions/pqrs-measures-count', valueInteger:<n>}` | |
| Medicare assignment indicator (Y/N/M) | `extension[+]{url:'http://cms.gov/extensions/medicare-assignment-indicator', valueString:<'Y'\|'N'\|'M'>}` | Kept as string; semantics: Y=accepts assignment, N=not accepting, M=mixed (per CMS data dictionary) |
| Credential | `code[+] = CodeableConcept{coding:[{system:'http://nucc.org/provider-taxonomy', display:<credential>}], text:<credential>}` if not redundant | Practitioner.qualification is canonical; role-level `code` only added when DAC shows credential not present on Practitioner |

### New: `silver.fhir_healthcare_service`

One row per distinct `(Practitioner NPI, Group PAC ID, Hospital CCN)` for each hospital affiliation, **plus** one "telehealth" service per `(Practitioner NPI, Group PAC ID)` when DAC telehealth flag is true and no CCN-anchored row covers it.

`id` strategy: `dac-hcs-<npi>-<groupPacId or 'nogroup'>-<ccn or 'telehealth'>-<seq>`.

```sql
CREATE TABLE lakehouse.silver.fhir_healthcare_service (
  id STRING NOT NULL,
  meta STRUCT<versionId:STRING, lastUpdated:TIMESTAMP, source:STRING, profile:ARRAY<STRING>, security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
  identifier ARRAY<STRUCT<use:STRING, type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>, system:STRING, value:STRING, period:STRUCT<start:DATE,end:DATE>, assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
  active BOOLEAN,
  providedBy STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>,
  category ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  type ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  specialty ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  location ARRAY<STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>>,
  name STRING,
  comment STRING,
  extraDetails STRING,
  telecom ARRAY<STRUCT<system:STRING, value:STRING, use:STRING, rank:INT, period:STRUCT<start:DATE,end:DATE>>>,
  coverageArea ARRAY<STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>>,
  serviceProvisionCode ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  eligibility ARRAY<STRUCT<code:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>, comment:STRING>>,
  program ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  characteristic ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  communication ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  referralMethod ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  appointmentRequired BOOLEAN,
  endpoint ARRAY<STRUCT<reference:STRING, type:STRING, identifier:STRUCT<system:STRING,value:STRING>, display:STRING>>,
  extension ARRAY<STRUCT<url:STRING, valueString:STRING, valueDecimal:DECIMAL(18,6), valueBoolean:BOOLEAN, valueInteger:INT, valueDate:DATE, valueDateTime:TIMESTAMP>>,
  _silver_ingest_ts TIMESTAMP,
  _src_bronze_table STRING,
  _src_event_ts TIMESTAMP,
  _src_dataset_ver STRING,
  _hash_natural_key STRING,
  _is_deleted BOOLEAN
)
USING iceberg
PARTITIONED BY (truncate(2, id))
TBLPROPERTIES (
  'write.format.default' = 'parquet',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode' = 'merge-on-read',
  'format-version' = '2',
  'commit.retry.num-retries' = '5'
);
```

Population:

| Source | FHIR path |
|---|---|
| Hospital CCN n | `providedBy = Reference{reference:'Organization/dac-org-ccn-' \|\| <CCN>, type:'Organization', identifier:{system:'http://cms.gov/identifiers/ccn', value:<CCN>}}` |
| Practice address (city/state) | `location[+] = Reference{reference:'Location/' \|\| <Location id>}` |
| Primary + secondary specialties | `specialty[+]` (same NUCC mapping as PractitionerRole.specialty) |
| (constant when CCN row) | `type[+]={coding:[{system:'http://terminology.hl7.org/CodeSystem/service-category', code:'17', display:'General Practice'}], text:'Hospital-affiliated clinical service'}` |
| Telehealth flag | `extension[+]{url:'http://cms.gov/extensions/telehealth-offered', valueBoolean:<bool>}` AND `characteristic[+]={coding:[{system:'http://terminology.hl7.org/CodeSystem/service-mode', code:'remote', display:'Virtual'}], text:'Telehealth'}` when true |
| (constant) | `meta.profile += ['http://hl7.org/fhir/us/core/StructureDefinition/us-core-healthcareservice']` |
| (constant) | `active = TRUE`; flips to `FALSE` + `_is_deleted = TRUE` when affiliation drops in next DAC snapshot |
| Group PAC ID (when CCN absent and telehealth-only row) | `providedBy = Reference{reference:'Organization/dac-org-' \|\| <Group PAC ID>}` |

### New / merged `silver.fhir_location` rows from DAC

Address matching against NPPES Locations for the same NPI:

1. Build normalized key per existing `nppes-pl-<NPI>-<seq>`: `(line1_normalized, city_upper, state_upper, postalCode_5digit)`.
2. Build the same key for DAC `(Address line 1 + line 2 → line1_normalized, City, State, Zip[:5])`.
3. If exact match → reuse existing Location id (no new row; optionally append DAC telecom phone).
4. If no exact match but a fuzzy match (Jaro-Winkler ≥ 0.92 on line1 within same city+state) → reuse with `_dq_flags.dac_address_fuzzy_matched = true`.
5. Otherwise create new Location:
   - `id = 'dac-loc-' || <Group PAC ID> || '-' || <seq within Group PAC ID>` (Group PAC ID, not NPI, because the same physical address is shared by all group members)
   - `managingOrganization = Reference{reference:'Organization/dac-org-' || <Group PAC ID>}`
   - `meta.profile = ['http://hl7.org/fhir/us/core/StructureDefinition/us-core-location']`
   - `identifier[+]{system:'http://cms.gov/identifiers/pac-id', value:<Group PAC ID>}` (group-scoped, not individual)

| DAC column | FHIR path on new Location |
|---|---|
| Address line 1 | `address.line[0]` |
| Address line 2 | `address.line[1]` |
| City | `address.city` |
| State | `address.state` |
| Zip | `address.postalCode` (preserve 9-digit if present; key match uses first 5) |
| Phone | `telecom[+]{system:'phone', value:<formatted>, use:'work'}` — append to matched-or-new Location |
| (constant) | `address.country='US'`, `address.use='work'`, `address.type='physical'`, `status='active'` |

---

## DAC → FHIR column map (exhaustive)

| DAC column | Target resource | FHIR path | Encoding rule |
|---|---|---|---|
| NPI | Practitioner | `id` AND `identifier[?(@.system='http://hl7.org/fhir/sid/us-npi')].value` | Match existing NPPES Practitioner; MERGE |
| NPI | PractitionerRole | `practitioner.reference = 'Practitioner/' \|\| NPI` | |
| PAC ID | Practitioner | `identifier[+]{system:'http://cms.gov/identifiers/pac-id', value:<PAC ID>, use:'official'}` | One per NPI |
| Enrollment ID | Practitioner | `identifier[+]{system:'http://cms.gov/identifiers/enrollment-id', value:<Enrollment ID>, use:'secondary'}` | |
| Enrollment ID | PractitionerRole | `identifier[+]{system:'http://cms.gov/identifiers/enrollment-id', value:<Enrollment ID>, use:'official'}` | Primary identifier of the role |
| Last Name | Practitioner | `name[?(@.use='usual')].family` (only if differs from official) | NPPES wins for official |
| First Name | Practitioner | `name[?(@.use='usual')].given[0]` (only if differs) | |
| Middle Name | Practitioner | `name[?(@.use='usual')].given[1]` (only if differs) | |
| Suffix | Practitioner | `name[official].suffix[+]` and `name[usual].suffix[+]` if applicable | Append unless already present |
| Gender | Practitioner | (no write; `_dq_flags.gender_dac_nppes_mismatch` envelope-side if mismatch) | NPPES authoritative |
| Credential | Practitioner | `qualification[+].code.text` AND `name[official].suffix[+]` if novel | |
| Medical school | Practitioner | `qualification[+].code.text='Medical school: '\|\|<value>` AND `qualification[+].issuer.display=<value>` | |
| Graduation year | Practitioner | `qualification[<last>].period.start = TO_DATE(<year>\|\|'-01-01')` | YYYY precision |
| Primary specialty | PractitionerRole | `specialty[0]` (NUCC if mappable; else CMS Medicare-specialty system) | Promoted to first |
| Secondary specialty 1..4 | PractitionerRole | `specialty[1..n]` | Order preserved |
| Telehealth | PractitionerRole | `extension[+]{url:'http://cms.gov/extensions/telehealth-offered', valueBoolean:<bool>}` | Boolean from 'Y'/'N' |
| Telehealth | HealthcareService | `extension[+]{url:'http://cms.gov/extensions/telehealth-offered', valueBoolean:<bool>}` AND `characteristic[+]` (Virtual) when true | Mirrored |
| Group PAC ID | Organization (group) | `id='dac-org-'\|\|<Group PAC ID>` AND `identifier[+]{system:'http://cms.gov/identifiers/pac-id', value:<Group PAC ID>}` | One Org per Group PAC ID |
| Group PAC ID | PractitionerRole | `organization = Reference{reference:'Organization/dac-org-'\|\|<Group PAC ID>}` | |
| Group PAC ID | Location (DAC) | `identifier[+]{system:'http://cms.gov/identifiers/pac-id', value:<Group PAC ID>}` AND `managingOrganization.reference` | |
| Group name | Organization (group) | `name` (with alias[] for runners-up if conflict) | Aggregated MAX per Group PAC ID |
| Number of group members | Organization (group) | `extension[+]{url:'http://cms.gov/extensions/group-member-count', valueInteger:<n>}` | MAX per Group PAC ID per snapshot |
| Address line 1 | Location | `address.line[0]` | After NPPES match attempt |
| Address line 2 | Location | `address.line[1]` | |
| City | Location | `address.city` | |
| State | Location | `address.state` | |
| Zip | Location | `address.postalCode` | Keep full 9-digit if available |
| Phone | Location | `telecom[+]{system:'phone', value:<formatted>, use:'work'}` | |
| Phone | PractitionerRole | `telecom[+]{system:'phone', value:<formatted>, use:'work'}` ONLY if no NPPES telecom for this role | Avoid duplication |
| Hospital affiliation CCN 1..5 | Organization (hospital stub) | `id='dac-org-ccn-'\|\|<CCN>` AND `identifier[+]{system:'http://cms.gov/identifiers/ccn', value:<CCN>}` | Stub row, name TBD |
| Hospital affiliation CCN 1..5 | HealthcareService | One row per (NPI, Group PAC ID, CCN); `providedBy = Reference{reference:'Organization/dac-org-ccn-'\|\|<CCN>}` | |
| Hospital affiliation CCN 1..5 | PractitionerRole | `healthcareService[+] = Reference{reference:'HealthcareService/'\|\|<HCS id>}` | |
| PQRS measures count | PractitionerRole | `extension[+]{url:'http://cms.gov/extensions/pqrs-measures-count', valueInteger:<n>}` | |
| Assignment indicator | PractitionerRole | `extension[+]{url:'http://cms.gov/extensions/medicare-assignment-indicator', valueString:<Y\|N\|M>}` | |

---

## MERGE INTO pattern — `silver.fhir_practitioner_role` enrichment

Staging view `stg_dac_pr` is built first: one row per `(NPI, Group PAC ID, derived Location id, primary_specialty_code)` from `bronze.dac_national`, with the FHIR-shaped struct arrays pre-built so the MERGE body is array-rewrite, not row-by-row JSON construction.

```sql
WITH stg_dac_pr AS (
  SELECT
    -- Natural key matching the existing PractitionerRole id strategy:
    --   <practitioner_npi>-<organization_id>-<location_id>-<seq>
    CONCAT_WS('-',
      d.npi,
      CONCAT('dac-org-', COALESCE(d.group_pac_id, 'nogroup')),
      COALESCE(loc.matched_location_id, CONCAT('dac-loc-', d.group_pac_id, '-', d.dac_loc_seq)),
      LPAD(CAST(d.role_seq AS STRING), 3, '0')
    ) AS role_id,
    d.npi                          AS practitioner_npi,
    CONCAT('dac-org-', d.group_pac_id) AS group_org_id,
    COALESCE(loc.matched_location_id,
             CONCAT('dac-loc-', d.group_pac_id, '-', d.dac_loc_seq))
                                   AS location_id,
    d.enrollment_id,
    d.primary_specialty_code,
    -- Pre-built FHIR struct arrays as deltas to merge in:
    d.dac_identifiers_to_add       AS dac_identifiers,   -- ARRAY<Identifier>
    d.dac_specialties_to_add       AS dac_specialties,   -- ARRAY<CodeableConcept>
    d.dac_healthcareservices_refs  AS dac_hcs_refs,      -- ARRAY<Reference>
    d.dac_extensions               AS dac_extensions,    -- ARRAY<Extension>
    d.dac_location_refs            AS dac_loc_refs,      -- ARRAY<Reference>
    -- Envelope
    SHA2(CONCAT_WS('|', d.npi, d.pac_id, d.enrollment_id, d.group_pac_id, d._src_dataset_ver), 256)
                                   AS _hash_natural_key,
    d._src_event_ts,
    d._src_dataset_ver,
    'bronze.dac_national'          AS _src_bronze_table,
    CURRENT_TIMESTAMP()            AS _silver_ingest_ts
  FROM silver_build.dac_pr_staged d
  LEFT JOIN silver_build.dac_location_match loc
    ON loc.npi = d.npi
   AND loc.dac_addr_hash = d.dac_addr_hash
)
MERGE INTO lakehouse.silver.fhir_practitioner_role AS tgt
USING stg_dac_pr AS src
ON  tgt.practitioner.reference = CONCAT('Practitioner/', src.practitioner_npi)
AND COALESCE(tgt.organization.reference, '') = CONCAT('Organization/', src.group_org_id)
AND EXISTS (
  SELECT 1 FROM UNNEST(tgt.location) AS L
  WHERE L.reference = CONCAT('Location/', src.location_id)
)
AND COALESCE(
      element_at(filter(tgt.specialty, s -> EXISTS(s.coding, c -> c.system='http://nucc.org/provider-taxonomy')), 1).coding[0].code,
      ''
    ) = COALESCE(src.primary_specialty_code, '')

WHEN MATCHED AND tgt._hash_natural_key <> src._hash_natural_key THEN UPDATE SET
  identifier         = array_distinct(concat(coalesce(tgt.identifier, array()), src.dac_identifiers)),
  specialty          = array_distinct(concat(coalesce(tgt.specialty, array()), src.dac_specialties)),
  healthcareService  = array_distinct(concat(coalesce(tgt.healthcareService, array()), src.dac_hcs_refs)),
  location           = array_distinct(concat(coalesce(tgt.location, array()), src.dac_loc_refs)),
  extension          = array_distinct(concat(coalesce(tgt.extension, array()), src.dac_extensions)),
  organization       = named_struct(
                         'reference', CONCAT('Organization/', src.group_org_id),
                         'type', 'Organization',
                         'identifier', named_struct('system', 'http://cms.gov/identifiers/pac-id',
                                                    'value', regexp_extract(src.group_org_id, 'dac-org-(.*)', 1)),
                         'display', tgt.organization.display
                       ),
  meta               = named_struct(
                         'versionId', CAST(COALESCE(CAST(tgt.meta.versionId AS INT), 0) + 1 AS STRING),
                         'lastUpdated', greatest(tgt.meta.lastUpdated, src._src_event_ts),
                         'source', src._src_bronze_table,
                         'profile', array_distinct(concat(coalesce(tgt.meta.profile, array()),
                                                          array('http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitionerrole'))),
                         'security', tgt.meta.security,
                         'tag', tgt.meta.tag
                       ),
  _src_bronze_table  = src._src_bronze_table,
  _src_event_ts      = greatest(tgt._src_event_ts, src._src_event_ts),
  _src_dataset_ver   = src._src_dataset_ver,
  _hash_natural_key  = src._hash_natural_key,
  _silver_ingest_ts  = src._silver_ingest_ts

WHEN NOT MATCHED THEN INSERT (
  id, meta, identifier, active, period, practitioner, organization,
  code, specialty, location, healthcareService, telecom, availableTime,
  notAvailable, availabilityExceptions, endpoint, extension,
  _silver_ingest_ts, _src_bronze_table, _src_event_ts, _src_dataset_ver,
  _hash_natural_key, _is_deleted
) VALUES (
  src.role_id,
  named_struct(
    'versionId', '1',
    'lastUpdated', src._src_event_ts,
    'source', src._src_bronze_table,
    'profile', array('http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitionerrole'),
    'security', cast(null as array<struct<system:string,version:string,code:string,display:string,userSelected:boolean>>),
    'tag', cast(null as array<struct<system:string,version:string,code:string,display:string,userSelected:boolean>>)
  ),
  src.dac_identifiers,
  TRUE,
  cast(null as struct<start:timestamp,end:timestamp>),
  named_struct('reference', CONCAT('Practitioner/', src.practitioner_npi),
               'type', 'Practitioner',
               'identifier', named_struct('system', 'http://hl7.org/fhir/sid/us-npi', 'value', src.practitioner_npi),
               'display', cast(null as string)),
  named_struct('reference', CONCAT('Organization/', src.group_org_id),
               'type', 'Organization',
               'identifier', named_struct('system', 'http://cms.gov/identifiers/pac-id',
                                          'value', regexp_extract(src.group_org_id, 'dac-org-(.*)', 1)),
               'display', cast(null as string)),
  cast(null as array<struct<coding:array<struct<system:string,version:string,code:string,display:string,userSelected:boolean>>,text:string>>),
  src.dac_specialties,
  src.dac_loc_refs,
  src.dac_hcs_refs,
  cast(null as array<struct<system:string,value:string,use:string,rank:int,period:struct<start:date,end:date>>>),
  cast(null as array<struct<daysOfWeek:array<string>,allDay:boolean,availableStartTime:string,availableEndTime:string>>),
  cast(null as array<struct<description:string,during:struct<start:timestamp,end:timestamp>>>),
  cast(null as string),
  cast(null as array<struct<reference:string,type:string,identifier:struct<system:string,value:string>,display:string>>),
  src.dac_extensions,
  src._silver_ingest_ts,
  src._src_bronze_table,
  src._src_event_ts,
  src._src_dataset_ver,
  src._hash_natural_key,
  FALSE
);
```

Key MERGE notes:

- The composite ON clause is `(practitioner, group org, location, primary NUCC specialty)` — this is the natural key for the role. Specialty has to be in the join, otherwise a practitioner with two roles (different specialties) at the same group+location collapses to one row.
- `array_distinct(concat(...))` is a struct-aware dedupe — safe because all struct fields are scalar primitives at the level Spark compares.
- `meta.versionId` increments on every MERGE; downstream consumers can resume from this.
- The `WHEN NOT MATCHED` branch is what creates entirely new PractitionerRole rows (a DAC NPI in a group with no prior NPPES role hint).
- MERGE-on-read is set at table create; this MERGE produces delete-files + data-files rather than full rewrites — important for a 3.38M row source.

---

## Identifier system catalog — `silver.id_systems_dictionary`

So consumers stop guessing whether `http://cms.gov/identifiers/pac-id` is canonical or invented, ship a tiny registry table next to the Silver tables:

```sql
CREATE TABLE lakehouse.silver.id_systems_dictionary (
  system_uri       STRING NOT NULL,         -- the URI used in Identifier.system
  short_name       STRING NOT NULL,         -- "PAC ID", "Enrollment ID", "CCN", "NPI", "Tax ID"
  authority        STRING NOT NULL,         -- "CMS", "HHS / NPPES", "DEA", "IRS"
  is_official_iana BOOLEAN NOT NULL,        -- TRUE only for hl7.org/fhir/sid/* and equivalents
  scope            STRING NOT NULL,         -- "individual" | "organization" | "location" | "service"
  example_value    STRING,                  -- one example, never PHI
  description      STRING,                  -- 1-2 sentence semantics
  introduced_in_dataset STRING,             -- "nppes", "dac", "open-payments"
  effective_date   DATE,
  _silver_ingest_ts TIMESTAMP
)
USING iceberg
PARTITIONED BY (authority)
TBLPROPERTIES ('format-version'='2');
```

Seed rows on Silver build:

| system_uri | short_name | authority | is_official_iana | scope | introduced_in_dataset |
|---|---|---|---|---|---|
| http://hl7.org/fhir/sid/us-npi | NPI | HHS / NPPES | TRUE | individual+organization | nppes |
| urn:oid:2.16.840.1.113883.4.4 | Tax ID (EIN) | IRS | TRUE | organization | nppes |
| http://hl7.org/fhir/sid/us-dea | DEA | DEA | TRUE | individual | nppes |
| http://cms.gov/identifiers/pac-id | PAC ID | CMS | FALSE | individual+organization | dac |
| http://cms.gov/identifiers/enrollment-id | Medicare Enrollment ID | CMS | FALSE | individual (role) | dac |
| http://cms.gov/identifiers/ccn | CCN | CMS | FALSE | organization (hospital) | dac |
| http://cms.gov/identifiers/op-profile-id | OP Profile ID | CMS | FALSE | individual | open-payments |
| http://cms.gov/extensions/telehealth-offered | (extension) | CMS | FALSE | role+service | dac |
| http://cms.gov/extensions/group-member-count | (extension) | CMS | FALSE | organization | dac |
| http://cms.gov/extensions/pqrs-measures-count | (extension) | CMS | FALSE | role | dac |
| http://cms.gov/extensions/medicare-assignment-indicator | (extension) | CMS | FALSE | role | dac |
| http://nucc.org/provider-taxonomy | NUCC taxonomy | NUCC | TRUE | code system | nppes |

Consumers join `id_systems_dictionary` on `Identifier.system` to render labels — keeps invented `cms.gov` URIs from leaking into UIs unexplained.

---

## Open questions / trade-offs flagged

1. **Hospital CCN → Organization without a hospital dataset.** We create stub Organizations (`dac-org-ccn-<CCN>`) with `name=NULL`. This is structurally correct but downstream rendering will show "(unknown hospital)" until a CMS Hospital General Information feed is added to Bronze. Alternative: defer creating `HealthcareService.providedBy` until that feed exists — but then DAC affiliation data is unusable for 6+ months. **Recommend**: stubs now, reconcile later via a `_pending_resolution=TRUE` flag.

2. **NUCC mapping for DAC specialty text.** DAC specialty is free-text Medicare specialty (e.g., "Internal Medicine", "Family Practice") — *not* NUCC taxonomy codes. A mapping table (DAC text → NUCC code) needs to be curated and versioned. **Trade-off**: ship now with `text`-only `CodeableConcept` (no `coding`) and backfill `coding` when the mapping table lands, vs. block Silver release until mapping is ready. **Recommend**: ship now with `text`-only; the structure tolerates later backfill.

3. **PractitionerRole specialty join cardinality.** Keying the role on primary specialty (per MERGE above) means a practitioner who changes from "Internal Medicine" to "Cardiology" between snapshots gets a *new* PractitionerRole row, not an update. This is FHIR-correct (the role changed) but it doubles row counts over time. Alternative: key only on `(NPI, group, location)` and overwrite specialty — but then specialty history is lost. **Recommend**: keep specialty in the key, mark superseded rows `active=FALSE` rather than deleting.

4. **Group Organization deduplication across snapshots.** Group PAC ID is stable, but Group `name` drifts ("Smith Medical Group" → "Smith Medical Group, PLLC"). Aggregating to one Org per Group PAC ID is correct; **picking which name wins** is the question. Current proposal: latest non-null wins, runners-up to `alias[]`. Alternative: keep all in `alias[]` with no canonical `name` until manually reviewed. **Recommend**: latest wins; cheap, reversible.

5. **DAC vs NPPES address conflicts at the same NPI.** Fuzzy-matching is conservative (Jaro-Winkler ≥ 0.92 + same city+state) but will produce false negatives — same physical address, different abbreviation ("Ste 200" vs "Suite 200" already handled, but "Bldg A Fl 3" vs "Building A, 3rd Floor" not). We'll get duplicate Locations until normalization improves. **Trade-off**: aggressive matching risks merging genuinely-different addresses (wrong); conservative matching duplicates. **Recommend**: conservative now, expose `_dq_flags.dac_address_unmatched=true` for downstream review; iterate normalization rules over a few snapshots based on duplicate-rate metrics.