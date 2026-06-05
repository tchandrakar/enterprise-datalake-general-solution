# FHIR Silver — authoritative source index

Silver layer is FHIR R4 + US Core 6.x normalized: each FHIR Resource type lives in its own Iceberg table under namespace `silver`. The synthesizer that was supposed to produce a unified design doc was truncated by output token limits; the three source-to-FHIR mapper docs are individually complete and serve as the authoritative spec. This file maps each Silver table to where its DDL, Bronze-to-FHIR column map, and MERGE INTO pattern live.

## Silver table → authoritative source

| Silver table | FHIR Resource | US Core profile | Created in | Enriched in |
|---|---|---|---|---|
| `silver.fhir_practitioner` | Practitioner | us-core-practitioner | `03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_practitioner" | `03-fhir-silver-2-dac-to-fhir.md` §"Enrichment to silver.fhir_practitioner" |
| `silver.fhir_organization` | Organization | us-core-organization | `03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_organization" | `03-fhir-silver-2-dac-to-fhir.md` §"Enrichment / creation: silver.fhir_organization (Group-level)" + `03-fhir-silver-3-openpayments-to-fhir.md` §"Manufacturer Organization rows" |
| `silver.fhir_location` | Location | us-core-location | `03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_location" | `03-fhir-silver-2-dac-to-fhir.md` §"New / merged silver.fhir_location rows from DAC" |
| `silver.fhir_practitioner_role` | PractitionerRole | us-core-practitionerrole | `03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_practitioner_role" | `03-fhir-silver-2-dac-to-fhir.md` §"Enrichment to silver.fhir_practitioner_role" |
| `silver.fhir_endpoint` | Endpoint | us-core-endpoint | `03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_endpoint" | — |
| `silver.fhir_healthcare_service` | HealthcareService | us-core-healthcareservice | `03-fhir-silver-2-dac-to-fhir.md` §"New: silver.fhir_healthcare_service" | — |
| `silver.fhir_payment_notice` | PaymentNotice (custom `SunshineActPayment` profile) | (custom) | `03-fhir-silver-3-openpayments-to-fhir.md` §"Target table: silver.fhir_payment_notice" | — |
| `silver.id_systems_dictionary` | (auxiliary) | — | `03-fhir-silver-2-dac-to-fhir.md` §"Identifier system catalog" | — |
| `silver.fhir_dead_letters` | (DLQ for validation failures) | — | spec only — owned by silver-transformer code | — |

## Materialization order (for streaming dependency wiring)

```
Bronze ──────────► silver.fhir_organization      (no FHIR deps)
                   silver.fhir_endpoint           (depends on Organization for managingOrganization)
                   silver.fhir_practitioner       (no FHIR deps)
                   silver.fhir_location           (depends on Organization for managingOrganization)
                   silver.fhir_healthcare_service (depends on Organization)
                   silver.fhir_practitioner_role  (depends on Practitioner + Organization + Location + HealthcareService)
                   silver.fhir_payment_notice     (depends on Practitioner + Organization; also UPSERTS manufacturer Organizations)
                   silver.id_systems_dictionary   (seeded once + topped up; no FHIR deps)
                   silver.fhir_dead_letters       (validation rejects; no FHIR deps)
```

## Custom profiles minted in this design

- `http://cms.gov/sunshine-act/StructureDefinition/sunshine-act-payment` — extends FHIR R4 PaymentNotice for Open Payments general-payment records. Defined in `03-fhir-silver-3-openpayments-to-fhir.md` §"New profile: SunshineActPayment".

## Custom Identifier.system URIs minted in this design

(see `silver.id_systems_dictionary` DDL in `03-fhir-silver-2-dac-to-fhir.md` for the full registry)

- `http://cms.gov/identifiers/pac-id` — Medicare PECOS PAC ID
- `http://cms.gov/identifiers/enrollment-id` — Medicare Enrollment ID
- `http://cms.gov/identifiers/group-pac-id` — Group practice PAC ID
- `http://cms.gov/identifiers/ccn` — Hospital CCN (CMS Certification Number)
- `http://cms.gov/identifiers/op-profile-id` — Open Payments Physician Profile ID
- `http://cms.gov/identifiers/op-manufacturer-id` — Open Payments manufacturer/GPO id
- `http://cms.gov/sunshine-act/record-id` — Open Payments Record_ID

Standard URIs we use (recap):
- `http://hl7.org/fhir/sid/us-npi` — National Provider Identifier
- `urn:oid:2.16.840.1.113883.4.4` — US Employer Identification Number (EIN/TIN)
- `http://nucc.org/provider-taxonomy` — NUCC Healthcare Provider Taxonomy

## Open questions

See `03-fhir-silver-open-questions.md` — 25 numbered items aggregated from the three mappers + cross-cutting policy decisions.

## When the silver-transformer Scala module is built

Once the scaffolding workflow lands, the `silver-transformer` sub-project gets populated. Each FHIR resource gets a transform object that:
1. Reads `CREATE TABLE` DDL from the authoritative mapper doc above
2. Implements the Bronze → FHIR column map as Spark column expressions
3. Implements the MERGE INTO body using `lakehouse-common.MergeHelpers`
4. Wires the streaming dependency per the materialization order

That work happens automatically — the agent will pull DDLs directly from these mapper files.
