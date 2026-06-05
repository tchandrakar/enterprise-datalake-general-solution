# Source-to-FHIR mapping: nppes-to-fhir

I now have all the actual NPPES column headers. I have the full structure of all four bronze tables. The taxonomy slots show I have 15 (not 14) taxonomy slots, 50 other-provider-identifier slots, 15 taxonomy group slots, and there is a "Certification Date" at the end. Let me produce the complete FHIR mapping.

## Source-to-target overview

```
NPPES BRONZE -> FHIR R4 + US Core SILVER FAN-OUT
=================================================================================================

bronze.nppes_npi (1 row per NPI, 330 cols)
  |
  |-- Entity Type Code = 1 (Individual) ----------------+
  |                                                     |
  |-- Entity Type Code = 2 (Organization) ----+         |
  |                                           |         |
  |                                           v         v
  |                                  +-----------+ +--------------+
  |                                  | fhir_     | | fhir_        |
  |--[NPI, EIN, Auth Official,       | organization | | practitioner |
  |  Org Name, Org Type, partOf,     |           | |              |
  |  taxonomy[1..15],                |           | |[NPI, EIN,    |
  |  business mailing addr,          |           | | names, sex,  |
  |  Sole Proprietor flag]           |           | | credentials, |
  |                                  |           | | taxonomy 1-15|
  |                                  |           | | licenses,    |
  |                                  |           | | 50 other IDs]|
  |                                  +-----------+ +--------------+
  |                                                     |
  |--[Primary practice loc cols] -> fhir_location seq=0 |
  |                                          |          |
  |                                          v          |
  |                                  +-------------+    |
  |                                  | fhir_       |    |
  |                                  | location    |    |
  |                                  |             |    |
bronze.nppes_pracloc (1.19M rows)    | one row per |    |
  |                                  |(NPI,seq)    |    |
  |-- additional practice locs --->  | seq>=1      |    |
  |   seq based on row order         +-------------+    |
  |                                          |          |
  |                                          |          |
  |--[Primary taxonomy switch,               |          |
  |  taxonomy code+license+state] ---------------------->+
  |                                          |          |
  |                                          v          v
  |                                  +-------------------------+
  |                                  | fhir_practitioner_role  |
  |                                  | derived: 1 row per      |
  |                                  | (pract_NPI x org_NPI x  |
  |                                  |  loc_id x taxonomy)     |
  |                                  | for Type 1 with no org  |
  |                                  | -> self-PractitionerRole|
  |                                  +-------------------------+
  |
bronze.nppes_othername (0.85M rows)
  |-- 1 row per (NPI, other-org-name) -----> appended to fhir_organization.alias[]
  |                                          OR fhir_practitioner.name[use=usual|anonymous|...]
  |
bronze.nppes_endpoint (0.60M rows)
  |
  +--[Endpoint Type, URL, Affiliation,
     Use Code, Content Type, Addr] --> fhir_endpoint (1:1 row)
                                       managingOrganization -> Reference(Organization/<affiliation NPI>)
```

Column-level fan-out matrix (high-altitude):

```
                              | Practitioner | Organization | Location | PractitionerRole | Endpoint |
------------------------------|--------------|--------------|----------|------------------|----------|
NPI                           |   id (T1)    |   id (T2)    | id seed  |   ref seed       | mgr ref  |
Entity Type Code              |   filter=1   |   filter=2   |          |                  |          |
EIN                           |   ident      |   ident      |          |                  |          |
Replacement NPI               |   link.other |   link.other |          |                  |          |
Legal Business Name           |              |    name      |          |                  | aff.name |
Last/First/Middle (Legal)     |   name[0]    |              |          |                  |          |
Prefix/Suffix/Credential      |   name[0]    |              |          |                  |          |
Other Last/First/Middle       |   name[1+]   |              |          |                  |          |
Other Org Name (npi+othername)|              |  alias[]     |          |                  |          |
Business Mailing Address      |  address[0]  |  address[0]  |          |                  |          |
Primary Practice Loc          |              |              | seq=0    |                  |          |
Secondary Practice Loc (pl)   |              |              | seq>=1   |                  |          |
Telephone/Fax (mailing,prac)  |  telecom[]   |  telecom[]   | telecom[]|                  |          |
Enumeration Date              | meta.lastUpd | meta.lastUpd | period   |  period.start    |          |
Last Update Date              | meta.lastUpd | meta.lastUpd |          |                  |          |
Deactivation Date             |  active=F    |  active=F    | status   |  active=F        | status=off|
Reactivation Date             |  active=T    |  active=T    | status   |  active=T        |          |
Deactivation Reason Code      |  extension   |  extension   |          |                  |          |
Sex Code                      |  gender      |              |          |                  |          |
Authorized Official cols      |              | contact[0]   |          |                  |          |
Taxonomy Code_1..15           | qualification|              |          | code[]+specialty[]|         |
License Number_1..15+State    | qualification|              |          |                  |          |
Primary Taxonomy Switch       |              |              |          | extension(primary)|         |
Other Provider Identifier_1-50| identifier[] | identifier[] |          |                  |          |
Sole Proprietor               |  extension   |              |          |                  |          |
Org Subpart                   |              | extension    |          |                  |          |
Parent Org LBN / TIN          |              | partOf       |          |                  |          |
Taxonomy Group_1..15          | qualification|              |          | specialty[]      |          |
Certification Date            | qualification|              |          |                  |          |
nppes_endpoint.Endpoint       |              |              |          |                  | address  |
nppes_endpoint.Endpoint Type  |              |              |          |                  |connection|
nppes_endpoint.Use Code       |              |              |          |                  |  status  |
nppes_endpoint.Content Type   |              |              |          |                  | payload  |
nppes_endpoint.Affiliation    |              |              |          |                  | mgrOrg ref|
```

---

## Target FHIR resources from NPPES

### silver.fhir_practitioner  (US Core Practitioner)

One row per NPI where `Entity Type Code = 1` (and per NPI=NULL+EntityCode=NULL legacy edge case dropped).

```sql
CREATE TABLE lakehouse.silver.fhir_practitioner (
  id              STRING NOT NULL,                          -- = NPI
  meta            STRUCT<
                    versionId:STRING,
                    lastUpdated:TIMESTAMP,
                    source:STRING,
                    profile:ARRAY<STRING>,
                    security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                    tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>
                  >,
  implicitRules   STRING,
  language        STRING,
  text            STRUCT<status:STRING, div:STRING>,
  -- US Core: must support identifier (NPI), name, telecom, address, gender, birthDate, communication, qualification
  identifier      ARRAY<STRUCT<
                    use:STRING,
                    type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    system:STRING,
                    value:STRING,
                    period:STRUCT<start:DATE,end:DATE>,
                    assigner:STRUCT<reference:STRING,type:STRING,display:STRING>
                  >>,
  active          BOOLEAN,
  name            ARRAY<STRUCT<
                    use:STRING,                              -- official | usual | temp | nickname | anonymous | old | maiden
                    text:STRING,
                    family:STRING,
                    given:ARRAY<STRING>,
                    prefix:ARRAY<STRING>,
                    suffix:ARRAY<STRING>,
                    period:STRUCT<start:DATE,end:DATE>
                  >>,
  telecom         ARRAY<STRUCT<system:STRING, value:STRING, use:STRING, rank:INT, period:STRUCT<start:DATE,end:DATE>>>,
  address         ARRAY<STRUCT<
                    use:STRING, type:STRING, text:STRING,
                    line:ARRAY<STRING>, city:STRING, district:STRING, state:STRING,
                    postalCode:STRING, country:STRING,
                    period:STRUCT<start:DATE,end:DATE>
                  >>,
  gender          STRING,                                    -- male | female | other | unknown
  birthDate       DATE,                                      -- NOT IN NPPES; always NULL, kept for US Core schema completeness
  photo           ARRAY<STRUCT<contentType:STRING,language:STRING,data:BINARY,url:STRING,size:BIGINT,hash:BINARY,title:STRING,creation:TIMESTAMP>>,  -- always NULL
  qualification   ARRAY<STRUCT<
                    identifier:ARRAY<STRUCT<use:STRING,type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,system:STRING,value:STRING,period:STRUCT<start:DATE,end:DATE>,assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
                    code:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    period:STRUCT<start:DATE,end:DATE>,
                    issuer:STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
                  >>,
  communication   ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  -- US Core / FHIR extensions
  extension       ARRAY<STRUCT<
                    url:STRING,
                    valueString:STRING, valueDecimal:DECIMAL(18,6), valueBoolean:BOOLEAN, valueInteger:INT,
                    valueDate:DATE, valueDateTime:TIMESTAMP,
                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>
                  >>,
  -- envelope (lineage)
  _silver_ingest_ts   TIMESTAMP,
  _src_bronze_table   STRING,
  _src_event_ts       TIMESTAMP,
  _src_dataset_ver    STRING,
  _hash_natural_key   STRING,
  _is_deleted         BOOLEAN
)
USING iceberg
PARTITIONED BY (bucket(64, id))
TBLPROPERTIES (
  'write.format.default' = 'parquet',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read',
  'format-version'    = '2',
  'commit.retry.num-retries' = '5'
);
```

NPPES -> FHIR mapping (Practitioner):

| Bronze source column | FHIR target path |
|---|---|
| `nppes_npi.NPI` | `id`, `identifier[0].value` (system = `http://hl7.org/fhir/sid/us-npi`, use = `official`) |
| `nppes_npi.Entity Type Code` (=1 filter) | drives table selection; not persisted |
| `nppes_npi.Replacement NPI` | `extension[url=...nppes-replacement-npi].valueIdentifier.value` (system=us-npi); also drives `active=false` |
| `nppes_npi.Employer Identification Number (EIN)` | `identifier[1]` (system = `urn:oid:2.16.840.1.113883.4.4`, type.coding.code=`EN`) |
| `nppes_npi.Provider Last Name (Legal Name)` | `name[0].family` (`name[0].use='official'`) |
| `nppes_npi.Provider First Name` | `name[0].given[0]` |
| `nppes_npi.Provider Middle Name` | `name[0].given[1]` |
| `nppes_npi.Provider Name Prefix Text` | `name[0].prefix[0]` |
| `nppes_npi.Provider Name Suffix Text` | `name[0].suffix[0]` |
| `nppes_npi.Provider Credential Text` | `name[0].suffix[1]` (NPPES credential trailing) |
| `nppes_npi.Provider Other Last Name` | `name[1].family` |
| `nppes_npi.Provider Other First Name` | `name[1].given[0]` |
| `nppes_npi.Provider Other Middle Name` | `name[1].given[1]` |
| `nppes_npi.Provider Other Name Prefix Text` | `name[1].prefix[0]` |
| `nppes_npi.Provider Other Name Suffix Text` | `name[1].suffix[0]` |
| `nppes_npi.Provider Other Credential Text` | `name[1].suffix[1]` |
| `nppes_npi.Provider Other Last Name Type Code` | `name[1].use` (1->`old`, 2->`maiden`, 3->`old`, 4->`other`, 5->`other`) plus `name[1].extension[url=.../other-name-type-code]` |
| `nppes_npi.Provider First Line Business Mailing Address` | `address[0].line[0]` (`address[0].use='work'`,`type='postal'`) |
| `nppes_npi.Provider Second Line Business Mailing Address` | `address[0].line[1]` |
| `nppes_npi.Provider Business Mailing Address City Name` | `address[0].city` |
| `nppes_npi.Provider Business Mailing Address State Name` | `address[0].state` |
| `nppes_npi.Provider Business Mailing Address Postal Code` | `address[0].postalCode` |
| `nppes_npi.Provider Business Mailing Address Country Code (If outside U.S.)` | `address[0].country` |
| `nppes_npi.Provider Business Mailing Address Telephone Number` | `telecom[0]` (`system='phone'`, `use='work'`, `rank=1`) |
| `nppes_npi.Provider Business Mailing Address Fax Number` | `telecom[1]` (`system='fax'`, `use='work'`) |
| `nppes_npi.Provider Business Practice Location Address ...` cols | NOT on Practitioner directly; copied into `fhir_location` seq=0 and referenced from PractitionerRole |
| `nppes_npi.Provider Enumeration Date` | `meta.lastUpdated` (max of this + Last Update Date) AND `qualification[].period.start` if no per-taxonomy date |
| `nppes_npi.Last Update Date` | `meta.lastUpdated` |
| `nppes_npi.NPI Deactivation Reason Code` | `extension[url=.../nppes-deactivation-reason].valueCodeableConcept` (system=NPPES Deactivation Reason CodeSystem) |
| `nppes_npi.NPI Deactivation Date` | drives `active=false`, sets `_is_deleted=true`; persisted at `extension[url=.../deactivation-date].valueDate` |
| `nppes_npi.NPI Reactivation Date` | drives `active=true` when populated AND > deactivation; `extension[.../reactivation-date].valueDate` |
| `nppes_npi.Provider Sex Code` | `gender` (M->`male`, F->`female`, NULL->`unknown`) |
| `nppes_npi.Authorized Official ...` cols | DROPPED for Type 1 (no auth official for individuals) |
| `nppes_npi.Healthcare Provider Taxonomy Code_<n>` (n=1..15) | `qualification[n-1].code.coding[0].code` (system=`http://nucc.org/provider-taxonomy`) |
| `nppes_npi.Provider License Number_<n>` | `qualification[n-1].identifier[0].value` |
| `nppes_npi.Provider License Number State Code_<n>` | `qualification[n-1].identifier[0].extension[url=.../license-state].valueCode` AND issuer.display |
| `nppes_npi.Healthcare Provider Primary Taxonomy Switch_<n>` | `qualification[n-1].extension[url=.../primary-taxonomy-switch].valueBoolean` (Y->true) |
| `nppes_npi.Healthcare Provider Taxonomy Group_<n>` | `qualification[15+n-1].code.coding[0]` (system=`http://nucc.org/provider-taxonomy-group`) |
| `nppes_npi.Other Provider Identifier_<n>` (n=1..50) | `identifier[2+n-1].value` |
| `nppes_npi.Other Provider Identifier Type Code_<n>` | `identifier[2+n-1].type.coding` AND drives `identifier[].system` (01=Other, 02=Medicaid, 04=Medicare ID UPIN-OSCAR, 05=Medicaid, 06=Medicare PIN/CCN/PTAN). Type 02/05 -> system=`http://cms.gov/identifiers/medicaid-id`; 06 -> `http://cms.gov/identifiers/medicare-id`; 04 -> `urn:oid:2.16.840.1.113883.3.249`; 01 -> the literal Issuer string copied to `identifier[].assigner.display` |
| `nppes_npi.Other Provider Identifier State_<n>` | `identifier[2+n-1].extension[url=.../identifier-state].valueCode` |
| `nppes_npi.Other Provider Identifier Issuer_<n>` | `identifier[2+n-1].assigner.display` |
| `nppes_npi.Is Sole Proprietor` | `extension[url=.../sole-proprietor].valueBoolean` |
| `nppes_npi.Is Organization Subpart` | DROPPED for Practitioner |
| `nppes_npi.Parent Organization LBN`/`TIN` | DROPPED for Practitioner |
| `nppes_npi.Certification Date` | `qualification[].period.start` for last taxonomy slot OR `extension[url=.../certification-date].valueDate` if not per-taxonomy |
| `nppes_othername.NPI` | join key |
| `nppes_othername.Provider Other Organization Name` | DROPPED for Practitioner (org-name table goes to Organization for Type 2) — kept only when joined NPPES record is Type 1 with NULL/blank Other Last Name; then -> `name[k].text` use='usual' (rare) |
| `nppes_othername.Provider Other Organization Name Type Code` | `name[k].use` mapping |
| `nppes_othername.Created Date` | `name[k].period.start` |

Always set:
- `meta.profile[0] = 'http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitioner'`
- `meta.source = _src_bronze_table`
- `meta.lastUpdated = _src_event_ts`
- `_hash_natural_key = sha256(NPI)`

---

### silver.fhir_organization  (US Core Organization)

One row per NPI where `Entity Type Code = 2`.

```sql
CREATE TABLE lakehouse.silver.fhir_organization (
  id              STRING NOT NULL,                          -- = NPI
  meta            STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,
                         security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                         tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
  implicitRules   STRING,
  language        STRING,
  text            STRUCT<status:STRING,div:STRING>,
  identifier      ARRAY<STRUCT<use:STRING,
                    type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    system:STRING,value:STRING,
                    period:STRUCT<start:DATE,end:DATE>,
                    assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
  active          BOOLEAN,
  type            ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  name            STRING,                                   -- legal business name (singular per FHIR Organization)
  alias           ARRAY<STRING>,                            -- DBA / other org names from nppes_othername
  telecom         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
  address         ARRAY<STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>,
  partOf          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  contact         ARRAY<STRUCT<
                    purpose:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    name:STRUCT<use:STRING,text:STRING,family:STRING,given:ARRAY<STRING>,prefix:ARRAY<STRING>,suffix:ARRAY<STRING>,period:STRUCT<start:DATE,end:DATE>>,
                    telecom:ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
                    address:STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>
                  >>,
  endpoint        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
  _silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP,
  _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN
)
USING iceberg
PARTITIONED BY (bucket(32, id))
TBLPROPERTIES (
  'write.format.default'='parquet',
  'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read',
  'format-version'='2','commit.retry.num-retries'='5'
);
```

NPPES -> FHIR mapping (Organization):

| Bronze source column | FHIR target path |
|---|---|
| `nppes_npi.NPI` | `id`, `identifier[0]` (system=`http://hl7.org/fhir/sid/us-npi`) |
| `nppes_npi.Entity Type Code` (=2) | filter, dropped |
| `nppes_npi.Replacement NPI` | `extension[.../nppes-replacement-npi].valueIdentifier`; drives `active=false` |
| `nppes_npi.Employer Identification Number (EIN)` | `identifier[1]` (system=`urn:oid:2.16.840.1.113883.4.4`, type.coding.code=`TAX`) |
| `nppes_npi.Provider Organization Name (Legal Business Name)` | `name` |
| `nppes_npi.Provider Last Name (Legal Name)` ... individual cols | DROPPED for Type 2 |
| `nppes_npi.Provider First Line Business Mailing Address` | `address[0].line[0]` (`use='work'`,`type='postal'`) |
| `nppes_npi.Provider Second Line Business Mailing Address` | `address[0].line[1]` |
| `nppes_npi.Provider Business Mailing Address City Name` | `address[0].city` |
| `nppes_npi.Provider Business Mailing Address State Name` | `address[0].state` |
| `nppes_npi.Provider Business Mailing Address Postal Code` | `address[0].postalCode` |
| `nppes_npi.Provider Business Mailing Address Country Code` | `address[0].country` |
| `nppes_npi.Provider Business Mailing Address Telephone Number` | `telecom[0]` (system=`phone`,use=`work`,rank=1) |
| `nppes_npi.Provider Business Mailing Address Fax Number` | `telecom[1]` (system=`fax`,use=`work`) |
| `nppes_npi.Provider Business Practice Location Address ...` cols | flowed to `fhir_location` seq=0 with `managingOrganization=Reference(Organization/<NPI>)` |
| `nppes_npi.Provider Enumeration Date` | `meta.lastUpdated` (with Last Update Date) |
| `nppes_npi.Last Update Date` | `meta.lastUpdated` |
| `nppes_npi.NPI Deactivation Reason Code` | `extension[.../nppes-deactivation-reason].valueCodeableConcept` |
| `nppes_npi.NPI Deactivation Date` | `active=false`, `_is_deleted=true`; `extension[.../deactivation-date].valueDate` |
| `nppes_npi.NPI Reactivation Date` | `active=true` (if > deactivation); `extension[.../reactivation-date].valueDate` |
| `nppes_npi.Authorized Official Last Name` | `contact[0].name.family`, `contact[0].purpose.coding={system='http://terminology.hl7.org/CodeSystem/contactentity-type', code='ADMIN'}` |
| `nppes_npi.Authorized Official First Name` | `contact[0].name.given[0]` |
| `nppes_npi.Authorized Official Middle Name` | `contact[0].name.given[1]` |
| `nppes_npi.Authorized Official Title or Position` | `contact[0].extension[.../auth-official-title].valueString` |
| `nppes_npi.Authorized Official Telephone Number` | `contact[0].telecom[0]` (system=`phone`,use=`work`) |
| `nppes_npi.Authorized Official Name Prefix Text` | `contact[0].name.prefix[0]` |
| `nppes_npi.Authorized Official Name Suffix Text` | `contact[0].name.suffix[0]` |
| `nppes_npi.Authorized Official Credential Text` | `contact[0].name.suffix[1]` |
| `nppes_npi.Healthcare Provider Taxonomy Code_<n>` | `type[n-1].coding[0]` (system=NUCC) AND propagated to PractitionerRole.specialty[] |
| `nppes_npi.Healthcare Provider Primary Taxonomy Switch_<n>` | `type[n-1].coding[0].extension[.../primary-taxonomy-switch].valueBoolean` |
| `nppes_npi.Provider License Number_<n>` / `_State Code_<n>` | DROPPED for Organization (licenses live on HealthcareService / PractitionerRole.qualification) |
| `nppes_npi.Healthcare Provider Taxonomy Group_<n>` | `type[15+n-1].coding[0]` (system=NUCC taxonomy group) |
| `nppes_npi.Other Provider Identifier_<n>` (n=1..50) | `identifier[2+n-1].value` with system mapped by Type Code (see Practitioner table) |
| `nppes_npi.Other Provider Identifier Type Code_<n>` | drives `identifier[].system`, sets `identifier[].type.coding[0]` |
| `nppes_npi.Other Provider Identifier State_<n>` | `identifier[].extension[.../identifier-state].valueCode` |
| `nppes_npi.Other Provider Identifier Issuer_<n>` | `identifier[].assigner.display` |
| `nppes_npi.Is Sole Proprietor` | DROPPED for Org (logically N/A) |
| `nppes_npi.Is Organization Subpart` | `extension[.../organization-subpart].valueBoolean` |
| `nppes_npi.Parent Organization LBN` | `partOf.display` |
| `nppes_npi.Parent Organization TIN` | `partOf.identifier` (system=`urn:oid:2.16.840.1.113883.4.4`, value=TIN). `partOf.reference` left NULL until parent NPI resolved in a downstream gold step. |
| `nppes_npi.Provider Sex Code` | DROPPED for Org |
| `nppes_npi.Certification Date` | DROPPED for Org (lives on PractitionerRole if applicable) |
| `nppes_othername.NPI` | join key |
| `nppes_othername.Provider Other Organization Name` | `alias[]` (one per row) |
| `nppes_othername.Provider Other Organization Name Type Code` | `alias[k].extension` ... since FHIR `alias` is string-only, we emit a parallel `extension[.../alias-meta]` block per alias instead; mapping: 3=DBA, 4=Former Name, 5=Other |
| `nppes_othername.Created Date` | parallel `extension[.../alias-meta].valueDate` (created date) |

Always set:
- `meta.profile[0] = 'http://hl7.org/fhir/us/core/StructureDefinition/us-core-organization'`
- `_hash_natural_key = sha256(NPI)`

---

### silver.fhir_location  (US Core Location)

One row per `(NPI, seq)`. seq=0 = primary practice address from `nppes_npi`; seq>=1 = rows from `nppes_pracloc` ordered deterministically by `(NPI, row_hash)`.

```sql
CREATE TABLE lakehouse.silver.fhir_location (
  id              STRING NOT NULL,                          -- nppes-pl-<NPI>-<seq>
  meta            STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,
                         security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                         tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
  implicitRules   STRING,
  language        STRING,
  text            STRUCT<status:STRING,div:STRING>,
  identifier      ARRAY<STRUCT<use:STRING,
                    type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    system:STRING,value:STRING,
                    period:STRUCT<start:DATE,end:DATE>,
                    assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
  status          STRING,                                   -- active | suspended | inactive
  operationalStatus STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>,
  name            STRING,
  alias           ARRAY<STRING>,
  description     STRING,
  mode            STRING,                                   -- instance
  type            ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  telecom         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
  address         STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>,
  physicalType    STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
  position        STRUCT<longitude:DECIMAL(18,6),latitude:DECIMAL(18,6),altitude:DECIMAL(18,6)>,
  managingOrganization STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  partOf          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  hoursOfOperation ARRAY<STRUCT<daysOfWeek:ARRAY<STRING>,allDay:BOOLEAN,openingTime:STRING,closingTime:STRING>>,
  availabilityExceptions STRING,
  endpoint        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
  _silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP,
  _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN
)
USING iceberg
PARTITIONED BY (truncate(2, address.state), bucket(32, id))
TBLPROPERTIES (
  'write.format.default'='parquet',
  'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read',
  'format-version'='2','commit.retry.num-retries'='5'
);
```

NPPES -> FHIR mapping (Location):

| Bronze source column | FHIR target path |
|---|---|
| derived `nppes-pl-<NPI>-<seq>` | `id` |
| `nppes_npi.NPI` (seq=0) | `identifier[0]` (system=us-npi, `extension[.../practice-location-seq].valueInteger=0`); seeds `managingOrganization` and Location id |
| `nppes_npi.Provider First Line Business Practice Location Address` (seq=0) | `address.line[0]` |
| `nppes_npi.Provider Second Line Business Practice Location Address` (seq=0) | `address.line[1]` |
| `nppes_npi.Provider Business Practice Location Address City Name` (seq=0) | `address.city` |
| `nppes_npi.Provider Business Practice Location Address State Name` (seq=0) | `address.state` |
| `nppes_npi.Provider Business Practice Location Address Postal Code` (seq=0) | `address.postalCode` |
| `nppes_npi.Provider Business Practice Location Address Country Code` (seq=0) | `address.country` |
| `nppes_npi.Provider Business Practice Location Address Telephone Number` (seq=0) | `telecom[0]` (system=`phone`,use=`work`,rank=1) |
| `nppes_npi.Provider Business Practice Location Address Fax Number` (seq=0) | `telecom[1]` (system=`fax`,use=`work`) |
| `nppes_pracloc.NPI` (seq>=1) | seed for `id` + `identifier[0]` |
| `nppes_pracloc.Provider Secondary Practice Location Address- Address Line 1` | `address.line[0]` |
| `nppes_pracloc.Provider Secondary Practice Location Address-  Address Line 2` | `address.line[1]` (note double-space header) |
| `nppes_pracloc.Provider Secondary Practice Location Address - City Name` | `address.city` |
| `nppes_pracloc.Provider Secondary Practice Location Address - State Name` | `address.state` |
| `nppes_pracloc.Provider Secondary Practice Location Address - Postal Code` | `address.postalCode` |
| `nppes_pracloc.Provider Secondary Practice Location Address - Country Code (If outside U.S.)` | `address.country` |
| `nppes_pracloc.Provider Secondary Practice Location Address - Telephone Number` | `telecom[0]` (system=`phone`) |
| `nppes_pracloc.Provider Secondary Practice Location Address - Telephone Extension` | `telecom[0].extension[.../phone-extension].valueString` |
| `nppes_pracloc.Provider Practice Location Address - Fax Number` | `telecom[1]` (system=`fax`) |
| derived (NPPES record's Entity Type Code = 2) | `managingOrganization.reference = 'Organization/<NPI>'`; for Type 1 -> NULL |
| `nppes_npi.NPI Deactivation Date` | `status = 'inactive'`, `_is_deleted=true` (cascades to all locations of that NPI) |
| `nppes_npi.NPI Reactivation Date` | `status = 'active'` |
| `nppes_npi.Provider Enumeration Date` | `meta.lastUpdated` (with Last Update Date) |
| (constant) | `mode='instance'`; `physicalType.coding={system='http://terminology.hl7.org/CodeSystem/location-physical-type', code='bu', display='Building'}` |

Always set:
- `meta.profile[0] = 'http://hl7.org/fhir/us/core/StructureDefinition/us-core-location'`
- `_hash_natural_key = sha256(NPI || ':' || seq)`

---

### silver.fhir_practitioner_role  (US Core PractitionerRole)

One row per `(Practitioner NPI, Organization NPI, Location id, taxonomy_code)`. For Type 1 NPPES rows with no Organization affiliation, generate a self-PractitionerRole with `organization=NULL`, `location=[Reference(Location/nppes-pl-<NPI>-0)]`.

```sql
CREATE TABLE lakehouse.silver.fhir_practitioner_role (
  id              STRING NOT NULL,                          -- <practNPI>-<orgNPI|self>-<locId>-<seq>
  meta            STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,
                         security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                         tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
  implicitRules   STRING,
  language        STRING,
  text            STRUCT<status:STRING,div:STRING>,
  identifier      ARRAY<STRUCT<use:STRING,
                    type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    system:STRING,value:STRING,
                    period:STRUCT<start:DATE,end:DATE>,
                    assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
  active          BOOLEAN,
  period          STRUCT<start:TIMESTAMP,end:TIMESTAMP>,
  practitioner    STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  organization    STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  code            ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  specialty       ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  location        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
  healthcareService ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
  telecom         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
  availableTime   ARRAY<STRUCT<daysOfWeek:ARRAY<STRING>,allDay:BOOLEAN,availableStartTime:STRING,availableEndTime:STRING>>,
  notAvailable    ARRAY<STRUCT<description:STRING,during:STRUCT<start:TIMESTAMP,end:TIMESTAMP>>>,
  availabilityExceptions STRING,
  endpoint        ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
  _silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP,
  _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN
)
USING iceberg
PARTITIONED BY (bucket(64, practitioner.identifier.value))
TBLPROPERTIES (
  'write.format.default'='parquet',
  'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read',
  'format-version'='2','commit.retry.num-retries'='5'
);
```

NPPES -> FHIR mapping (PractitionerRole):

| Bronze source column | FHIR target path |
|---|---|
| derived `<practNPI>-<orgNPI|self>-<locId>-<seq>` | `id` |
| `nppes_npi.NPI` (where Entity Type=1) | `practitioner.reference='Practitioner/<NPI>'`, `practitioner.identifier={system=us-npi,value=NPI}` |
| `nppes_npi.NPI` (where Entity Type=2) | `organization.reference='Organization/<NPI>'`, `organization.identifier={system=us-npi,value=NPI}` |
| Type 1 with no affiliation | `organization=NULL`, `location=[Reference(Location/nppes-pl-<NPI>-0)]` |
| `nppes_npi.Healthcare Provider Taxonomy Code_<n>` | one PractitionerRole row per taxonomy slot; `code[0]={coding=[{system=NUCC,code=<taxonomy>}]}` AND `specialty[0]={coding=[{system=NUCC,code=<taxonomy>}]}` |
| `nppes_npi.Healthcare Provider Primary Taxonomy Switch_<n>` | when `Y` -> `extension[.../primary-role].valueBoolean=true` |
| `nppes_npi.Provider License Number_<n>` | `extension[.../license].valueIdentifier.value` |
| `nppes_npi.Provider License Number State Code_<n>` | `extension[.../license-state].valueCode` |
| `nppes_npi.Healthcare Provider Taxonomy Group_<n>` | additional `specialty[]` entries (system=NUCC taxonomy group) |
| `nppes_npi.Certification Date` | `period.start` (when primary taxonomy switch=Y for that slot) |
| `nppes_npi.Provider Enumeration Date` | `period.start` fallback when Certification Date is NULL |
| `nppes_npi.NPI Deactivation Date` | `active=false`, `period.end`, `_is_deleted=true` |
| `nppes_npi.NPI Reactivation Date` | `active=true` |
| derived Location id list | `location[]` = primary location + every secondary practice location for the NPI; for Type 2 -> all locations linked to that org NPI |
| `nppes_npi.Provider Business Practice Location Address Telephone Number` | `telecom[0]` (use=`work`) |
| `nppes_npi.Provider Business Practice Location Address Fax Number` | `telecom[1]` (system=`fax`) |
| derived from `nppes_endpoint` | `endpoint[]` = all Endpoints with affiliation NPI matching this practitioner's or organization's NPI |

Always set:
- `meta.profile[0] = 'http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitionerrole'`
- `_hash_natural_key = sha256(practNPI || ':' || coalesce(orgNPI,'self') || ':' || locId || ':' || taxonomyCode)`

---

### silver.fhir_endpoint  (US Core Endpoint)

One row per `nppes_endpoint` Bronze row.

```sql
CREATE TABLE lakehouse.silver.fhir_endpoint (
  id              STRING NOT NULL,                          -- nppes-ep-<NPI>-<seq>
  meta            STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,
                         security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                         tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
  implicitRules   STRING,
  language        STRING,
  text            STRUCT<status:STRING,div:STRING>,
  identifier      ARRAY<STRUCT<use:STRING,
                    type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    system:STRING,value:STRING,
                    period:STRUCT<start:DATE,end:DATE>,
                    assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
  status          STRING,                                   -- active | suspended | error | off | entered-in-error | test
  connectionType  STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>,
  name            STRING,
  managingOrganization STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  contact         ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
  period          STRUCT<start:TIMESTAMP,end:TIMESTAMP>,
  payloadType     ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>>,
  payloadMimeType ARRAY<STRING>,
  address         STRING,                                   -- the URL/URI itself
  header          ARRAY<STRING>,
  extension       ARRAY<STRUCT<url:STRING,valueString:STRING,valueDecimal:DECIMAL(18,6),valueBoolean:BOOLEAN,valueInteger:INT,valueDate:DATE,valueDateTime:TIMESTAMP,
                    valueCodeableConcept:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>, text:STRING>,
                    valueIdentifier:STRUCT<system:STRING,value:STRING>,
                    valueQuantity:STRUCT<value:DECIMAL(18,6),comparator:STRING,unit:STRING,system:STRING,code:STRING>,
                    valueMoney:STRUCT<value:DECIMAL(18,2),currency:STRING>>>,
  _silver_ingest_ts TIMESTAMP, _src_bronze_table STRING, _src_event_ts TIMESTAMP,
  _src_dataset_ver STRING, _hash_natural_key STRING, _is_deleted BOOLEAN
)
USING iceberg
PARTITIONED BY (bucket(32, id))
TBLPROPERTIES (
  'write.format.default'='parquet',
  'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read',
  'format-version'='2','commit.retry.num-retries'='5'
);
```

NPPES -> FHIR mapping (Endpoint):

| Bronze source column | FHIR target path |
|---|---|
| derived `nppes-ep-<NPI>-<seq>` | `id` |
| `nppes_endpoint.NPI` | `identifier[0]` (system=us-npi), drives `managingOrganization.reference='Organization/<NPI>'` (or `Practitioner/<NPI>` if Type 1) |
| `nppes_endpoint.Endpoint Type` | `connectionType.code`, `connectionType.system='http://terminology.hl7.org/CodeSystem/endpoint-connection-type'` (DIRECT -> `direct-project`; SOAP -> `hl7-fhir-msg`; FHIR -> `hl7-fhir-rest`; REST -> `hl7-fhir-rest`; CONNECT -> `ihe-xcpd`); raw NPPES code preserved at `connectionType.extension[.../raw-endpoint-type].valueString` |
| `nppes_endpoint.Endpoint Type Description` | `connectionType.display` |
| `nppes_endpoint.Endpoint` | `address` |
| `nppes_endpoint.Affiliation` (Y/N) | `extension[.../affiliated].valueBoolean`; when Y -> managingOrganization populated |
| `nppes_endpoint.Endpoint Description` | `name`, fallback `extension[.../endpoint-description].valueString` |
| `nppes_endpoint.Affiliation Legal Business Name` | `managingOrganization.display` |
| `nppes_endpoint.Use Code` | drives `status`: `HOME` -> `active`; `WORK` -> `active`; `DIR` -> `active`; `PUB` -> `active`; NULL -> `active`; any deactivation -> `off`. Raw code preserved at `extension[.../use-code].valueString` |
| `nppes_endpoint.Use Description` | `extension[.../use-description].valueString` |
| `nppes_endpoint.Other Use Description` | `extension[.../other-use-description].valueString` |
| `nppes_endpoint.Content Type` | `payloadType[0].coding[0]` (system=`urn:oid:1.3.6.1.4.1.19376.1.2.3` for IHE content types; raw NPPES at `payloadType[0].coding[0].code`) |
| `nppes_endpoint.Content Description` | `payloadType[0].text` |
| `nppes_endpoint.Other Content Description` | `payloadType[0].extension[.../other-content-description].valueString` |
| `nppes_endpoint.Affiliation Address Line One` | `extension[.../affiliation-address].extension[url=line0].valueString` (Endpoint has no address struct beyond URL) |
| `nppes_endpoint.Affiliation Address Line Two` | `extension[.../affiliation-address].extension[url=line1].valueString` |
| `nppes_endpoint.Affiliation Address City` | `extension[.../affiliation-address].extension[url=city].valueString` |
| `nppes_endpoint.Affiliation Address State` | `extension[.../affiliation-address].extension[url=state].valueString` |
| `nppes_endpoint.Affiliation Address Country` | `extension[.../affiliation-address].extension[url=country].valueString` |
| `nppes_endpoint.Affiliation Address Postal Code` | `extension[.../affiliation-address].extension[url=postalCode].valueString` |
| derived from NPPES record deactivation | `status='off'`, `period.end`, `_is_deleted=true` |
| `payloadMimeType` | derived: if `Content Type` indicates CCDA -> `['application/xml','text/xml']`; FHIR -> `['application/fhir+json','application/fhir+xml']`; default unset |

Always set:
- `meta.profile[0] = 'http://hl7.org/fhir/us/core/StructureDefinition/us-core-endpoint'`
- `_hash_natural_key = sha256(NPI || ':' || endpoint_url || ':' || endpoint_type)`

---

## Bronze -> FHIR column map (consolidated per resource — examples)

Already given inline per resource above. Columns intentionally dropped:
- `nppes_npi.Replacement NPI` retained as extension+drives active=false; NOT silently dropped.
- `nppes_npi.NPI Deactivation Reason Code` retained as extension; NOT dropped.
- Provider Other Last Name Type Code = "3" (Former) handled via name.use=`old`.
- No NPPES column other than these is dropped without an extension stash.

Columns we DO drop (housekeeping / not meaningful):
- For Practitioner rows: Authorized Official * cols (only present on Type 2).
- For Organization rows: individual name cols (only present on Type 1), Provider Sex Code.
- For both: `Healthcare Provider Taxonomy Group_<n>` is retained as extra qualification entry; not dropped.

---

## MERGE INTO pattern (silver.fhir_practitioner)

```sql
-- Staging produced by upstream Spark job (one row per NPI with full FHIR payload + hash + lineage cols).
-- ON MATCH:
--   - update payload columns
--   - bump meta.versionId (string-incremented)
--   - flip _is_deleted true if NPI Deactivation Date is now populated and previously was not
--   - keep prior meta.versionId when no payload field changed (idempotent re-run)
-- ON NO MATCH:
--   - insert with versionId='1'

MERGE INTO lakehouse.silver.fhir_practitioner AS tgt
USING (
  SELECT
    s.id,
    s.identifier,
    s.active,
    s.name,
    s.telecom,
    s.address,
    s.gender,
    s.birthDate,
    s.qualification,
    s.communication,
    s.extension,
    s._src_bronze_table,
    s._src_event_ts,
    s._src_dataset_ver,
    s._hash_natural_key,
    s._is_deleted_new,
    s._payload_hash,                                     -- sha256 of canonicalized FHIR payload (no envelope)
    current_timestamp() AS _silver_ingest_ts
  FROM staging.fhir_practitioner_delta s
) AS src
ON tgt.id = src.id

WHEN MATCHED AND (
       tgt._payload_hash IS NULL
    OR tgt._payload_hash <> src._payload_hash
    OR coalesce(tgt._is_deleted,false) <> coalesce(src._is_deleted_new,false)
) THEN UPDATE SET
  tgt.identifier      = src.identifier,
  tgt.active          = CASE WHEN src._is_deleted_new THEN false ELSE src.active END,
  tgt.name            = src.name,
  tgt.telecom         = src.telecom,
  tgt.address         = src.address,
  tgt.gender          = src.gender,
  tgt.birthDate       = src.birthDate,
  tgt.qualification   = src.qualification,
  tgt.communication   = src.communication,
  tgt.extension       = src.extension,
  tgt.meta            = named_struct(
                          'versionId',    cast(cast(coalesce(tgt.meta.versionId,'0') as int) + 1 as string),
                          'lastUpdated',  src._src_event_ts,
                          'source',       src._src_bronze_table,
                          'profile',      array('http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitioner'),
                          'security',     tgt.meta.security,
                          'tag',          tgt.meta.tag
                        ),
  tgt._silver_ingest_ts = src._silver_ingest_ts,
  tgt._src_bronze_table = src._src_bronze_table,
  tgt._src_event_ts     = src._src_event_ts,
  tgt._src_dataset_ver  = src._src_dataset_ver,
  tgt._hash_natural_key = src._hash_natural_key,
  tgt._is_deleted       = src._is_deleted_new

WHEN NOT MATCHED THEN INSERT (
  id, meta, identifier, active, name, telecom, address, gender, birthDate,
  qualification, communication, extension,
  _silver_ingest_ts, _src_bronze_table, _src_event_ts, _src_dataset_ver,
  _hash_natural_key, _is_deleted
) VALUES (
  src.id,
  named_struct(
    'versionId',   '1',
    'lastUpdated', src._src_event_ts,
    'source',      src._src_bronze_table,
    'profile',     array('http://hl7.org/fhir/us/core/StructureDefinition/us-core-practitioner'),
    'security',    cast(null as array<struct<system:string,version:string,code:string,display:string,userSelected:boolean>>),
    'tag',         cast(null as array<struct<system:string,version:string,code:string,display:string,userSelected:boolean>>)
  ),
  src.identifier,
  CASE WHEN src._is_deleted_new THEN false ELSE coalesce(src.active,true) END,
  src.name, src.telecom, src.address, src.gender, src.birthDate,
  src.qualification, src.communication, src.extension,
  src._silver_ingest_ts, src._src_bronze_table, src._src_event_ts, src._src_dataset_ver,
  src._hash_natural_key, src._is_deleted_new
);
```

Same skeleton applies to Organization / Location / PractitionerRole / Endpoint — only the profile URL, payload-hash columns, and natural-key composition change.

---

## Partition strategy per table

| Table | Partition transform | Rationale |
|---|---|---|
| `silver.fhir_practitioner` | `bucket(64, id)` | id = NPI is a high-cardinality hash-friendly key; most queries are NPI lookup OR full scans. 64 buckets ~150k rows each on 9.55M rows -> good MERGE parallelism, avoids small-file proliferation on monthly refresh. No date partitioning because NPPES monthly full file rewrites everything anyway. |
| `silver.fhir_organization` | `bucket(32, id)` | Same logic as Practitioner but smaller cardinality (~2M Type 2 NPIs); 32 buckets keeps file sizes ~64 MB. |
| `silver.fhir_location` | `truncate(2, address.state), bucket(32, id)` | Geo-locality queries ("all locations in VA / NC / TX") are first-class for the PDA/HiPR network adequacy use cases. State-prefix partition prunes 51-way; bucket within keeps MERGE shuffle bounded. address.state is at most 2 chars so truncate(2,...) acts as a passthrough. |
| `silver.fhir_practitioner_role` | `bucket(64, practitioner.identifier.value)` | PractitionerRole is the largest table (taxonomy + multi-location explosion can yield 30-60M rows). Bucketing by the practitioner NPI co-locates all roles for a practitioner -> cheap downstream gold joins. |
| `silver.fhir_endpoint` | `bucket(32, id)` | Only 0.60M rows; small table; bucket keeps it pruning-friendly with no time/geo skew. |

For all tables: `write.target-file-size-bytes = 134217728` (128 MB) and `sort-order = id`.

---

## Open questions / non-obvious choices

1. **EIN as Identifier vs Organization.alias.** Chose `identifier[]` with `system=urn:oid:2.16.840.1.113883.4.4` and `type.coding={system='http://terminology.hl7.org/CodeSystem/v2-0203', code='TAX'}` rather than `alias[]`. Rationale: EIN is a stable government-issued identifier suitable for joins (Open Payments uses TIN/EIN, DAC payment cycle keys off TIN). `alias[]` is FHIR-string only and would lose the system tagging needed for cross-source matching. Same call for Provider Other Org Name = goes to `alias[]`, but EIN never.

2. **`Provider Other Last Name Type Code` mapping to `name.use`.** NPPES has codes 1 (Former), 2 (Professional), 3 (Maiden), 4 (Other), 5 (Other). FHIR `name.use` doesn't have "professional". Chose: 1->`old`, 2->`usual`, 3->`maiden`, 4->`anonymous`, 5->`anonymous`. Raw NPPES code preserved at `name[].extension[.../other-name-type-code].valueString` so we never lose it. Alternative would have been to crash code 2 into `official` but that conflicts with the legal-name entry.

3. **PractitionerRole explosion: one per taxonomy vs one per affiliation.** Chose **one PractitionerRole row per (NPI, taxonomy slot, location)**, not one per NPI. Justification: A US Core PractitionerRole's `code`+`specialty` are intended to scope a single role at a single org; one row per taxonomy mirrors how downstream HiPR and Network Adequacy will query (by specialty). Cost is row-count blowup (~25-30M rows). Mitigated by partition transform on practitioner NPI bucket.

4. **For Type 1 NPPES with no Organization affiliation, do we still emit a PractitionerRole?** Yes — emit a "self-role" with `organization=NULL` and `location=[primary_location_ref]`. Otherwise the PractitionerRole table is missing ~60% of practitioners (the solo/independent ones). FHIR allows `organization` to be absent; US Core marks it must-support but not 1..1.

5. **`Parent Organization LBN`/`TIN` -> `partOf` reference resolution.** NPPES does NOT give the parent's NPI directly — only LBN and TIN. We populate `partOf.identifier={system=oid-EIN, value=TIN}` and `partOf.display=LBN`, leaving `partOf.reference` NULL. A downstream gold-tier job is expected to resolve TIN->NPI by joining against `silver.fhir_organization` and patching `partOf.reference` (separate scheduled task). Documenting now to avoid silent NULL references when validators run on silver.

6. **`Healthcare Provider Taxonomy Group_<n>` are dual-purposed.** They go onto Practitioner.qualification (slots 16-30) AND onto PractitionerRole.specialty[]. They are NOT NUCC taxonomy codes — they're NUCC taxonomy *group* codes (broader). Kept separate via `system=http://nucc.org/provider-taxonomy-group` so downstream queries can filter group vs leaf taxonomy.

7. **NPPES Other Provider Identifier Type Code 01 ("Other")**: NPPES doesn't standardize the issuer system. We copy the raw `Issuer` string into `identifier[].assigner.display` and set `identifier[].system='http://hl7.org/fhir/sid/us-npes-other'` (a placeholder URI documented for our datalake) so the row is round-trippable but not falsely typed.