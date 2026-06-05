# Source-to-FHIR mapping: openpayments-to-fhir

# FHIR Mapping: CMS Open Payments General Payments → Silver Layer

## FHIR resource choice — analysis

| Criteria | A: PaymentNotice + ext | B: ChargeItem | C: ExplanationOfBenefit | D: Basic + ext | E: Custom Resource |
|---|---|---|---|---|---|
| Semantic fit (payment status/amount/payee/payer) | High — `paymentStatus`, `amount`, `recipient`, `provider`, `paymentDate` all map | Low — billing-side; meant for chargeable items | Medium — covers claim-line payments but bound to Claim | None — Basic carries no semantics | Perfect (custom) but breaks conformance |
| US Core conformance possible | Yes (profile extends R4 base) | Awkward (US Core has no ChargeItem profile) | Yes but heavyweight | No (Basic is escape hatch) | No |
| Required fields easily populated | Mostly (status, created, amount) | No (subject = Patient is required and absent) | No (Claim reference required) | n/a (all extensions) | n/a |
| Industry payment semantics ≠ insurance | Repurposable via profile narrative + extensions | Wrong direction (provider→patient) | Insurance domain only | Loses everything | Free |
| Interoperability with downstream FHIR servers | High (standard resource) | Medium | High | Very low (analyzers ignore Basic) | Zero |
| Validator support | Yes | Yes | Yes | Yes | None |
| Query ergonomics (`PaymentNotice?recipient=...`) | Native | Indirect | Heavy | None | None |
| Storage overhead | Low | Medium | Very high (15M EOBs is wasteful) | Low | Low |
| Extension count needed | ~11 | ~15+ | ~10 | ~all fields | 0 |

**Recommendation: Option A — PaymentNotice + custom SunshineActPayment profile.**

PaymentNotice in R4 is the only base resource whose core semantics (`amount`, `paymentDate`, `paymentStatus`, `recipient`, `provider`, `created`) map 1:1 to Sunshine Act transfer-of-value semantics — every required Sunshine field has a natural home or attaches as a typed Extension. Although PaymentNotice was authored for payer→provider remittance, the direction of value (payer = manufacturer, recipient = covered recipient) is structurally identical to industry→physician transfers, so reuse keeps us in standard R4 without inventing a resource type. ChargeItem and EOB drag in mandatory Patient/Claim references that we don't have and would force synthetic placeholders, degrading data quality and validator pass rates. Basic + extensions throws away every queryable predicate FHIR clients expect (`?recipient=`, `?paymentDate=`, `?amount=gt1000`) and is widely regarded as anti-pattern. A custom resource is technically permitted by FHIR but immediately breaks server validation, terminology services, and US Core tooling — a hard veto for a regulated dataset. The custom profile (`SunshineActPayment`) lets us narrow PaymentNotice's open extensibility points, document the reuse explicitly in the profile narrative, and bind Sunshine-specific concepts (nature-of-payment, dispute-status, associated products, manufacturer GPO identity) to typed Extensions on the same resource. Net result: 1 resource type, US-Core-adjacent, fully validatable, with all 91 Bronze columns recoverable.

## New profile: SunshineActPayment

**Profile URL:** `http://cms.gov/sunshine-act/StructureDefinition/sunshine-act-payment`
**Base:** `PaymentNotice` (FHIR R4)
**Derivation:** constraint
**Status:** draft (POC)

### Cardinality constraints (differential from base PaymentNotice)

| Element | Base card. | Profile card. | Constraint |
|---|---|---|---|
| `identifier` | 0..* | 1..* | MUST include slice `record-id` (system `http://cms.gov/sunshine-act/record-id`) |
| `status` | 1..1 | 1..1 | Bound to `{active, cancelled}` only |
| `created` | 1..1 | 1..1 | Set from Payment_Publication_Date |
| `paymentDate` | 0..1 | 1..1 | Set from Date_of_Payment |
| `amount` | 1..1 | 1..1 | Currency must be USD |
| `recipient` | 1..1 | 1..1 | Reference(Practitioner \| Organization) — Organization only for teaching hospitals |
| `provider` | 0..1 | 1..1 | Reference(Organization) — manufacturer or GPO |
| `payment` | 1..1 | 0..1 | Profile relaxes — left null (no PaymentReconciliation) |
| `request` | 0..1 | 0..0 | Prohibited |
| `response` | 0..1 | 0..0 | Prohibited |
| `paymentStatus` | 0..1 | 1..1 | Required; bound to terminology.hl7.org/CodeSystem/paymentstatus |
| `extension:natureOfPayment` | 0..0 | 1..1 | See below |
| `extension:manufacturerIdentifier` | 0..0 | 1..1 | |
| `extension:formOfPayment` | 0..0 | 1..1 | |
| `extension:delayInPublication` | 0..0 | 0..1 | |
| `extension:disputeStatus` | 0..0 | 0..1 | |
| `extension:travelContext` | 0..0 | 0..1 | |
| `extension:associatedProducts` | 0..0 | 0..* | (up to 5 in OP schema) |
| `extension:thirdPartyRecipient` | 0..0 | 0..1 | |
| `extension:charityIndicator` | 0..0 | 0..1 | |
| `extension:contextualInformation` | 0..0 | 0..1 | |
| `extension:programYear` | 0..0 | 1..1 | |

### Required Extension URLs

| Extension | URL | Value type |
|---|---|---|
| nature-of-payment | `http://cms.gov/sunshine-act/StructureDefinition/nature-of-payment` | CodeableConcept (bound to CMS Nature of Payment value set) |
| manufacturer-identifier | `http://cms.gov/sunshine-act/StructureDefinition/manufacturer-identifier` | Identifier (system `http://cms.gov/identifiers/op-manufacturer-id`) |
| form-of-payment | `http://cms.gov/sunshine-act/StructureDefinition/form-of-payment` | CodeableConcept |
| delay-in-publication-flag | `http://cms.gov/sunshine-act/StructureDefinition/delay-in-publication` | boolean |
| dispute-status | `http://cms.gov/sunshine-act/StructureDefinition/dispute-status` | CodeableConcept |
| travel-context | `http://cms.gov/sunshine-act/StructureDefinition/travel-context` | complex: `city`, `state`, `country` (sub-extensions) |
| associated-product | `http://cms.gov/sunshine-act/StructureDefinition/associated-product` | complex: `type`, `name`, `ndc`, `therapeuticArea`, `indicator` (sub-extensions) |
| third-party-recipient | `http://cms.gov/sunshine-act/StructureDefinition/third-party-recipient` | Reference(Practitioner \| Organization) |
| charity-indicator | `http://cms.gov/sunshine-act/StructureDefinition/charity-indicator` | boolean |
| contextual-information | `http://cms.gov/sunshine-act/StructureDefinition/contextual-information` | string |
| program-year | `http://cms.gov/sunshine-act/StructureDefinition/program-year` | positiveInt |

## Target table: silver.fhir_payment_notice

```sql
CREATE TABLE lakehouse.silver.fhir_payment_notice (
  id                STRING NOT NULL COMMENT 'OP Record_ID',
  meta              STRUCT<
                      versionId: STRING,
                      lastUpdated: TIMESTAMP,
                      source: STRING,
                      profile: ARRAY<STRING>,
                      security: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                      tag: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>
                    >,
  identifier        ARRAY<STRUCT<
                      use: STRING,
                      type: STRUCT<
                        coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                        text: STRING
                      >,
                      system: STRING,
                      value: STRING,
                      period: STRUCT<start:DATE,end:DATE>,
                      assigner: STRUCT<reference:STRING,type:STRING,display:STRING>
                    >>,
  status            STRING COMMENT 'active | cancelled',
  request           STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  response          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  created           TIMESTAMP COMMENT 'Payment_Publication_Date',
  provider          STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
                      COMMENT 'Reference(Organization) — manufacturer / GPO',
  payment           STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
                      COMMENT 'Null — no PaymentReconciliation in Sunshine domain',
  paymentDate       DATE COMMENT 'Date_of_Payment',
  payee             STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
                      COMMENT 'Same as recipient in 99% of cases; populated for legibility',
  recipient         STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>
                      COMMENT 'Reference(Practitioner | Organization)',
  amount            STRUCT<value:DECIMAL(18,2), currency:STRING>
                      COMMENT 'Total_Amount_of_Payment_USDollars',
  paymentStatus     STRUCT<
                      coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                      text: STRING
                    >,
  -- Profile extensions inlined as a single array
  extension         ARRAY<STRUCT<
                      url: STRING,
                      valueString: STRING,
                      valueBoolean: BOOLEAN,
                      valueInteger: INT,
                      valuePositiveInt: INT,
                      valueDate: DATE,
                      valueDateTime: TIMESTAMP,
                      valueDecimal: DECIMAL(18,6),
                      valueCodeableConcept: STRUCT<
                        coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                        text: STRING
                      >,
                      valueIdentifier: STRUCT<
                        use:STRING,
                        type:STRUCT<
                          coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                          text:STRING
                        >,
                        system:STRING,
                        value:STRING,
                        period:STRUCT<start:DATE,end:DATE>,
                        assigner:STRUCT<reference:STRING,type:STRING,display:STRING>
                      >,
                      valueReference: STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
                      -- Complex extensions have nested sub-extensions:
                      extension: ARRAY<STRUCT<
                        url: STRING,
                        valueString: STRING,
                        valueBoolean: BOOLEAN,
                        valueDecimal: DECIMAL(18,6),
                        valueCodeableConcept: STRUCT<
                          coding: ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                          text: STRING
                        >
                      >>
                    >>,
  -- Silver envelope (lineage; not part of FHIR resource)
  _silver_ingest_ts  TIMESTAMP,
  _src_bronze_table  STRING,
  _src_event_ts      TIMESTAMP,
  _src_dataset_ver   STRING,
  _hash_natural_key  STRING,
  _is_deleted        BOOLEAN
)
USING iceberg
PARTITIONED BY (
  bucket(64, id),                                   -- even distribution across writers (15.4M rows)
  truncate(4, _src_dataset_ver)                     -- program year prefix (e.g. "2023")
)
TBLPROPERTIES (
  'write.format.default' = 'parquet',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode' = 'merge-on-read',
  'format-version' = '2',
  'commit.retry.num-retries' = '5',
  'write.parquet.compression-codec' = 'zstd',
  'write.target-file-size-bytes' = '536870912'
);
```

## Cross-references generated

**recipient resolution rules**
1. If `Covered_Recipient_Type` = `Covered Recipient Physician` AND `Covered_Recipient_NPI` is present → `Reference(Practitioner/{NPI})`, `identifier.system = http://hl7.org/fhir/sid/us-npi`, `identifier.value = NPI`.
2. If `Covered_Recipient_Type` = `Covered Recipient Teaching Hospital` → `Reference(Organization/{teaching-hospital-id})` where id is sourced from `Teaching_Hospital_CCN` (system `http://cms.gov/identifiers/ccn`) or `Teaching_Hospital_ID` (system `http://cms.gov/identifiers/op-teaching-hospital-id`).
3. If NPI absent but Covered_Recipient_Profile_ID present (non-physician resident/intern in non-physician extension rows) → `Reference(Practitioner)` with `identifier.system = http://cms.gov/identifiers/op-profile-id`, `identifier.value = Covered_Recipient_Profile_ID`. Reference target may dangle (Practitioner row not yet built) — that is acceptable per FHIR (logical reference by identifier).

**provider resolution (manufacturer / GPO)**
1. Always emit `Reference(Organization)` with `identifier.system = http://cms.gov/identifiers/op-manufacturer-id`, `identifier.value = Submitting_Applicable_Manufacturer_or_Applicable_GPO_ID`.
2. As a side effect, upsert a row into `silver.fhir_organization` for the manufacturer/GPO so the reference resolves. Name comes from `Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name`; country from `Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Country`; state from `Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_State`.

**third-party-recipient extension**
- Populated when `Third_Party_Payment_Recipient_Indicator` = `Yes` and `Name_of_Third_Party_Entity_Receiving_Payment_or_Transfer_of_Not` present. Resolved as `Reference(Organization)` if entity is a charity/other org; left as bare display string when no identifier available.

## Bronze → FHIR column map

All 91 OP columns:

| Bronze column | FHIR path on PaymentNotice (SunshineActPayment profile) |
|---|---|
| Change_Type | Drives `status` (`New`/`Add`/`Change` → `active`; `Delete` → `_is_deleted=true`, `status='cancelled'`) |
| Covered_Recipient_Type | Selects target type of `recipient` (Practitioner vs Organization) |
| Teaching_Hospital_CCN | `recipient.identifier.value` (when teaching hospital) with `system=http://cms.gov/identifiers/ccn` |
| Teaching_Hospital_ID | `recipient.identifier.value` (when teaching hospital, no CCN) with `system=http://cms.gov/identifiers/op-teaching-hospital-id` |
| Teaching_Hospital_Name | `recipient.display` |
| Covered_Recipient_Profile_ID | Secondary `identifier` on Practitioner (built side-effect) with `system=http://cms.gov/identifiers/op-profile-id`; also `recipient.identifier.value` when no NPI |
| Covered_Recipient_NPI | `recipient.identifier.value` with `system=http://hl7.org/fhir/sid/us-npi`; `recipient.reference="Practitioner/{NPI}"` |
| Covered_Recipient_First_Name | Drives Practitioner side-effect row only (not stored on PaymentNotice) |
| Covered_Recipient_Middle_Name | Drives Practitioner side-effect row |
| Covered_Recipient_Last_Name | `recipient.display` (concat of first+last); Practitioner side-effect |
| Covered_Recipient_Name_Suffix | Practitioner side-effect |
| Recipient_Primary_Business_Street_Address_Line1 | Practitioner.address side-effect |
| Recipient_Primary_Business_Street_Address_Line2 | Practitioner.address side-effect |
| Recipient_City | Practitioner.address.city side-effect |
| Recipient_State | Practitioner.address.state side-effect |
| Recipient_Zip_Code | Practitioner.address.postalCode side-effect |
| Recipient_Country | Practitioner.address.country side-effect |
| Recipient_Province | Practitioner.address.district side-effect |
| Recipient_Postal_Code | Practitioner.address.postalCode side-effect (international) |
| Covered_Recipient_Primary_Type_1 | Practitioner.qualification side-effect (primary type code) |
| Covered_Recipient_Primary_Type_2 | Practitioner.qualification side-effect |
| Covered_Recipient_Primary_Type_3 | Practitioner.qualification side-effect |
| Covered_Recipient_Primary_Type_4 | Practitioner.qualification side-effect |
| Covered_Recipient_Primary_Type_5 | Practitioner.qualification side-effect |
| Covered_Recipient_Primary_Type_6 | Practitioner.qualification side-effect |
| Covered_Recipient_Specialty_1 | Practitioner.qualification.code (taxonomy) side-effect |
| Covered_Recipient_Specialty_2 | Practitioner.qualification side-effect |
| Covered_Recipient_Specialty_3 | Practitioner.qualification side-effect |
| Covered_Recipient_Specialty_4 | Practitioner.qualification side-effect |
| Covered_Recipient_Specialty_5 | Practitioner.qualification side-effect |
| Covered_Recipient_Specialty_6 | Practitioner.qualification side-effect |
| Covered_Recipient_License_State_code1 | Practitioner.qualification side-effect (license, US-Core practitioner license code) |
| Covered_Recipient_License_State_code2 | Practitioner.qualification side-effect |
| Covered_Recipient_License_State_code3 | Practitioner.qualification side-effect |
| Covered_Recipient_License_State_code4 | Practitioner.qualification side-effect |
| Covered_Recipient_License_State_code5 | Practitioner.qualification side-effect |
| Submitting_Applicable_Manufacturer_or_Applicable_GPO_Name | `provider.display`; Organization side-effect row name |
| Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID | `provider.identifier.value` with `system=http://cms.gov/identifiers/op-manufacturer-id`; also `extension[manufacturer-identifier].valueIdentifier.value` |
| Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name | `provider.display`; Organization side-effect row name |
| Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_State | Organization side-effect row address.state |
| Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Country | Organization side-effect row address.country |
| Total_Amount_of_Payment_USDollars | `amount.value`; `amount.currency='USD'` |
| Date_of_Payment | `paymentDate` |
| Number_of_Payments_Included_in_Total_Amount | `extension[contextual-information].valueString` (free-form note) OR `extension[program-year]` siblings — modeled as a structured note in extension array under URL `…/payment-count` (additional optional ext) |
| Form_of_Payment_or_Transfer_of_Value | `extension[form-of-payment].valueCodeableConcept` (CMS form-of-payment value set) |
| Nature_of_Payment_or_Transfer_of_Value | `extension[nature-of-payment].valueCodeableConcept` |
| City_of_Travel | `extension[travel-context].extension[city].valueString` |
| State_of_Travel | `extension[travel-context].extension[state].valueString` |
| Country_of_Travel | `extension[travel-context].extension[country].valueString` |
| Physician_Ownership_Indicator | `extension[contextual-information].valueString` (boolean stringified) — also surfaced separately as `…/physician-ownership-indicator` valueBoolean if a richer profile is needed |
| Third_Party_Payment_Recipient_Indicator | Drives whether `extension[third-party-recipient]` is emitted |
| Name_of_Third_Party_Entity_Receiving_Payment_or_Transfer_of_Not | `extension[third-party-recipient].valueReference.display` |
| Charity_Indicator | `extension[charity-indicator].valueBoolean` |
| Third_Party_Equals_Covered_Recipient_Indicator | `extension[contextual-information].valueString` (small flag; can be lifted to its own ext) |
| Contextual_Information | `extension[contextual-information].valueString` |
| Delay_in_Publication_Indicator | `extension[delay-in-publication-flag].valueBoolean` |
| Record_ID | `id` and `identifier[0].value` with `system=http://cms.gov/sunshine-act/record-id` |
| Dispute_Status_for_Publication | `extension[dispute-status].valueCodeableConcept` |
| Related_Product_Indicator | If `No`, suppress `associated-product` extensions |
| Covered_or_Noncovered_Indicator_1 | `extension[associated-product][0].extension[indicator].valueString` |
| Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_1 | `extension[associated-product][0].extension[type].valueCodeableConcept` |
| Product_Category_or_Therapeutic_Area_1 | `extension[associated-product][0].extension[therapeuticArea].valueString` |
| Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_1 | `extension[associated-product][0].extension[name].valueString` |
| Associated_Drug_or_Biological_NDC_1 | `extension[associated-product][0].extension[ndc].valueString` |
| Associated_Device_or_Medical_Supply_PDI_1 | `extension[associated-product][0].extension[pdi].valueString` |
| Covered_or_Noncovered_Indicator_2 | `extension[associated-product][1].extension[indicator]` |
| Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_2 | `extension[associated-product][1].extension[type]` |
| Product_Category_or_Therapeutic_Area_2 | `extension[associated-product][1].extension[therapeuticArea]` |
| Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_2 | `extension[associated-product][1].extension[name]` |
| Associated_Drug_or_Biological_NDC_2 | `extension[associated-product][1].extension[ndc]` |
| Associated_Device_or_Medical_Supply_PDI_2 | `extension[associated-product][1].extension[pdi]` |
| Covered_or_Noncovered_Indicator_3 | `extension[associated-product][2].extension[indicator]` |
| Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_3 | `extension[associated-product][2].extension[type]` |
| Product_Category_or_Therapeutic_Area_3 | `extension[associated-product][2].extension[therapeuticArea]` |
| Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_3 | `extension[associated-product][2].extension[name]` |
| Associated_Drug_or_Biological_NDC_3 | `extension[associated-product][2].extension[ndc]` |
| Associated_Device_or_Medical_Supply_PDI_3 | `extension[associated-product][2].extension[pdi]` |
| Covered_or_Noncovered_Indicator_4 | `extension[associated-product][3].extension[indicator]` |
| Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_4 | `extension[associated-product][3].extension[type]` |
| Product_Category_or_Therapeutic_Area_4 | `extension[associated-product][3].extension[therapeuticArea]` |
| Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_4 | `extension[associated-product][3].extension[name]` |
| Associated_Drug_or_Biological_NDC_4 | `extension[associated-product][3].extension[ndc]` |
| Associated_Device_or_Medical_Supply_PDI_4 | `extension[associated-product][3].extension[pdi]` |
| Covered_or_Noncovered_Indicator_5 | `extension[associated-product][4].extension[indicator]` |
| Indicate_Drug_or_Biological_or_Device_or_Medical_Supply_5 | `extension[associated-product][4].extension[type]` |
| Product_Category_or_Therapeutic_Area_5 | `extension[associated-product][4].extension[therapeuticArea]` |
| Name_of_Drug_or_Biological_or_Device_or_Medical_Supply_5 | `extension[associated-product][4].extension[name]` |
| Associated_Drug_or_Biological_NDC_5 | `extension[associated-product][4].extension[ndc]` |
| Associated_Device_or_Medical_Supply_PDI_5 | `extension[associated-product][4].extension[pdi]` |
| Program_Year | `extension[program-year].valuePositiveInt`; also `_src_dataset_ver` |
| Payment_Publication_Date | `created`; `meta.lastUpdated` |

## MERGE INTO pattern

```sql
WITH staged AS (
  SELECT
    Record_ID                                                        AS id,
    NAMED_STRUCT(
      'versionId',     NULL,
      'lastUpdated',   CAST(Payment_Publication_Date AS TIMESTAMP),
      'source',        'bronze.op_general_payments',
      'profile',       ARRAY('http://cms.gov/sunshine-act/StructureDefinition/sunshine-act-payment'),
      'security',      CAST(NULL AS ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>),
      'tag',           CAST(NULL AS ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>)
    )                                                                AS meta,
    ARRAY(
      NAMED_STRUCT(
        'use',     'official',
        'type',    CAST(NULL AS STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>),
        'system',  'http://cms.gov/sunshine-act/record-id',
        'value',   CAST(Record_ID AS STRING),
        'period',  CAST(NULL AS STRUCT<start:DATE,end:DATE>),
        'assigner',CAST(NULL AS STRUCT<reference:STRING,type:STRING,display:STRING>)
      )
    )                                                                AS identifier,
    CASE WHEN UPPER(Change_Type) = 'DELETE' THEN 'cancelled' ELSE 'active' END  AS status,
    CAST(NULL AS STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>) AS request,
    CAST(NULL AS STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>) AS response,
    CAST(Payment_Publication_Date AS TIMESTAMP)                      AS created,
    NAMED_STRUCT(
      'reference', CONCAT('Organization/op-mfg-', Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID),
      'type',      'Organization',
      'identifier',NAMED_STRUCT('system','http://cms.gov/identifiers/op-manufacturer-id','value', Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID),
      'display',   Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name
    )                                                                AS provider,
    CAST(NULL AS STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>) AS payment,
    CAST(Date_of_Payment AS DATE)                                    AS paymentDate,
    CASE
      WHEN Covered_Recipient_Type LIKE '%Physician%' AND Covered_Recipient_NPI IS NOT NULL THEN
        NAMED_STRUCT(
          'reference', CONCAT('Practitioner/', Covered_Recipient_NPI),
          'type',      'Practitioner',
          'identifier',NAMED_STRUCT('system','http://hl7.org/fhir/sid/us-npi','value', Covered_Recipient_NPI),
          'display',   CONCAT_WS(' ', Covered_Recipient_First_Name, Covered_Recipient_Last_Name)
        )
      WHEN Covered_Recipient_Type LIKE '%Teaching Hospital%' THEN
        NAMED_STRUCT(
          'reference', CONCAT('Organization/teach-', COALESCE(Teaching_Hospital_CCN, Teaching_Hospital_ID)),
          'type',      'Organization',
          'identifier',NAMED_STRUCT(
                          'system', CASE WHEN Teaching_Hospital_CCN IS NOT NULL THEN 'http://cms.gov/identifiers/ccn' ELSE 'http://cms.gov/identifiers/op-teaching-hospital-id' END,
                          'value',  COALESCE(Teaching_Hospital_CCN, Teaching_Hospital_ID)
                       ),
          'display',   Teaching_Hospital_Name
        )
      ELSE
        NAMED_STRUCT(
          'reference', CONCAT('Practitioner/op-profile-', Covered_Recipient_Profile_ID),
          'type',      'Practitioner',
          'identifier',NAMED_STRUCT('system','http://cms.gov/identifiers/op-profile-id','value', Covered_Recipient_Profile_ID),
          'display',   CONCAT_WS(' ', Covered_Recipient_First_Name, Covered_Recipient_Last_Name)
        )
    END                                                              AS recipient,
    NAMED_STRUCT(
      'reference', NULL, 'type', NULL,
      'identifier', NULL, 'display', NULL
    )                                                                AS payee,  -- left null; same as recipient
    NAMED_STRUCT('value', CAST(Total_Amount_of_Payment_USDollars AS DECIMAL(18,2)), 'currency', 'USD') AS amount,
    NAMED_STRUCT(
      'coding', ARRAY(NAMED_STRUCT(
        'system','http://terminology.hl7.org/CodeSystem/paymentstatus',
        'version',NULL,
        'code', CASE WHEN UPPER(Change_Type) = 'DELETE' THEN 'cleared' ELSE 'paid' END,
        'display', CASE WHEN UPPER(Change_Type) = 'DELETE' THEN 'Cleared' ELSE 'Paid' END,
        'userSelected', false
      )),
      'text', NULL
    )                                                                AS paymentStatus,
    -- Extensions assembled by a helper UDF / SQL builder; one row in array per profile extension
    build_sunshine_extensions(struct(*))                             AS extension,
    current_timestamp()                                              AS _silver_ingest_ts,
    'bronze.op_general_payments'                                     AS _src_bronze_table,
    CAST(Payment_Publication_Date AS TIMESTAMP)                      AS _src_event_ts,
    CAST(Program_Year AS STRING)                                     AS _src_dataset_ver,
    sha2(CONCAT_WS('|',
        Record_ID,
        COALESCE(Change_Type,''),
        COALESCE(CAST(Total_Amount_of_Payment_USDollars AS STRING),''),
        COALESCE(CAST(Date_of_Payment AS STRING),''),
        COALESCE(Dispute_Status_for_Publication,''),
        COALESCE(Delay_in_Publication_Indicator,'')
    ), 256)                                                          AS _hash_natural_key,
    (UPPER(Change_Type) = 'DELETE')                                  AS _is_deleted
  FROM bronze.op_general_payments
  WHERE Record_ID IS NOT NULL
)
MERGE INTO lakehouse.silver.fhir_payment_notice tgt
USING staged src
ON tgt.id = src.id
WHEN MATCHED AND tgt._hash_natural_key = src._hash_natural_key THEN
  -- Idempotent no-op: same content, do not bump _silver_ingest_ts
  UPDATE SET tgt._silver_ingest_ts = tgt._silver_ingest_ts
WHEN MATCHED AND src._is_deleted = true THEN
  UPDATE SET
    tgt.status            = 'cancelled',
    tgt._is_deleted       = true,
    tgt.meta              = src.meta,
    tgt._src_event_ts     = src._src_event_ts,
    tgt._hash_natural_key = src._hash_natural_key,
    tgt._silver_ingest_ts = src._silver_ingest_ts
WHEN MATCHED THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *;
```

Notes:
- `build_sunshine_extensions(struct(*))` is a Spark Scala/Python UDF (registered alongside the pipeline) that assembles the `ARRAY<STRUCT<…>>` extension column from the Bronze row. SQL alternative: a long `ARRAY(NAMED_STRUCT(...), NAMED_STRUCT(...), ...)` literal block — readable but ~200 lines.
- The first MATCHED branch (hash equal) is the idempotency guard — replay of the same Bronze partition is a true no-op.
- Soft delete preserved by `_is_deleted=true` AND `status='cancelled'`; the row is never physically removed (required for Sunshine Act audit retention).

## Partition + clustering

```
PARTITIONED BY (
  bucket(64, id),                       -- spread the 15.4M rows across 64 partitions; even writer parallelism
  truncate(4, _src_dataset_ver)         -- "2020","2021","2022","2023" — program year prefix
)
```

**Justification:**
- **Bucket on `id` (Record_ID)** — Record_ID is a perfectly uniform numeric surrogate from CMS; bucketing gives flat write parallelism (64 ~ writer count target) and avoids hot-spot files. We deliberately do **not** bucket on `recipient.identifier.value` (NPI) because NPI cardinality is moderate (~1M distinct) but heavily skewed — top 1% of physicians receive ~30% of payments, which would create stragglers.
- **Truncate on `_src_dataset_ver`** — Program_Year is the dominant filter predicate for analytics ("show me 2023 payments to Dr. X") and CMS releases a new year annually; partitioning by year gives full-partition prune for the most common query pattern and clean drop/replace per year if CMS reissues.
- **Why not partition by `recipient.identifier.value` prefix (`truncate(2, …)`)** — produces 100 partitions of wildly uneven size (NPIs starting `15` and `16` dominate) and adds runtime cost: queries that filter only on Record_ID or amount don't benefit. Rejected in favor of bucketing.
- **Sort within partition (Z-order or sort on `paymentDate`)** — recommended as a maintenance step: `OPTIMIZE silver.fhir_payment_notice ZORDER BY (paymentDate, recipient.identifier.value)` to accelerate the next most common query pattern (date-range scans per provider). This is orthogonal to the partition spec.

## Manufacturer Organization rows

Manufacturers and GPOs that appear in `provider` must exist in `silver.fhir_organization` so the Reference resolves. Side-effect upsert:

```sql
CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_organization (
  id                STRING NOT NULL,
  meta              STRUCT<versionId:STRING,lastUpdated:TIMESTAMP,source:STRING,profile:ARRAY<STRING>,
                            security:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,
                            tag:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>>,
  identifier        ARRAY<STRUCT<use:STRING,type:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,system:STRING,value:STRING,period:STRUCT<start:DATE,end:DATE>,assigner:STRUCT<reference:STRING,type:STRING,display:STRING>>>,
  active            BOOLEAN,
  type              ARRAY<STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>>,
  name              STRING,
  alias             ARRAY<STRING>,
  telecom           ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,
  address           ARRAY<STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>,
  partOf            STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>,
  contact           ARRAY<STRUCT<purpose:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,name:STRUCT<use:STRING,text:STRING,family:STRING,given:ARRAY<STRING>,prefix:ARRAY<STRING>,suffix:ARRAY<STRING>,period:STRUCT<start:DATE,end:DATE>>,telecom:ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,address:STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>>,
  endpoint          ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>,
  _silver_ingest_ts TIMESTAMP,
  _src_bronze_table STRING,
  _src_event_ts     TIMESTAMP,
  _src_dataset_ver  STRING,
  _hash_natural_key STRING,
  _is_deleted       BOOLEAN
)
USING iceberg
PARTITIONED BY (bucket(32, id))
TBLPROPERTIES (
  'write.format.default' = 'parquet',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode' = 'merge-on-read',
  'format-version' = '2'
);
```

```sql
-- Side-effect MERGE to backfill manufacturer Organizations from Open Payments
WITH manufacturers AS (
  SELECT DISTINCT
    CONCAT('op-mfg-', Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID)        AS id,
    Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID                            AS mfg_id,
    FIRST(Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Name)                   AS mfg_name,
    FIRST(Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_State)                  AS mfg_state,
    FIRST(Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_Country)                AS mfg_country,
    MAX(CAST(Payment_Publication_Date AS TIMESTAMP))                                       AS last_seen
  FROM bronze.op_general_payments
  WHERE Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID IS NOT NULL
  GROUP BY Applicable_Manufacturer_or_Applicable_GPO_Making_Payment_ID
),
staged AS (
  SELECT
    id,
    NAMED_STRUCT(
      'versionId',NULL,
      'lastUpdated', last_seen,
      'source','bronze.op_general_payments',
      'profile',ARRAY('http://hl7.org/fhir/us/core/StructureDefinition/us-core-organization'),
      'security',CAST(NULL AS ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>),
      'tag',CAST(NULL AS ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>)
    ) AS meta,
    ARRAY(NAMED_STRUCT(
      'use','official',
      'type',CAST(NULL AS STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>),
      'system','http://cms.gov/identifiers/op-manufacturer-id',
      'value',mfg_id,
      'period',CAST(NULL AS STRUCT<start:DATE,end:DATE>),
      'assigner',CAST(NULL AS STRUCT<reference:STRING,type:STRING,display:STRING>)
    )) AS identifier,
    true AS active,
    ARRAY(NAMED_STRUCT(
      'coding',ARRAY(NAMED_STRUCT(
        'system','http://terminology.hl7.org/CodeSystem/organization-type',
        'version',NULL,'code','prov','display','Healthcare Provider','userSelected',false
      )),
      'text','Applicable Manufacturer or GPO (CMS Sunshine Act reporting entity)'
    )) AS type,
    mfg_name AS name,
    CAST(NULL AS ARRAY<STRING>) AS alias,
    CAST(NULL AS ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>) AS telecom,
    ARRAY(NAMED_STRUCT(
      'use','work','type','postal','text',NULL,
      'line',CAST(NULL AS ARRAY<STRING>),'city',NULL,'district',NULL,
      'state',mfg_state,'postalCode',NULL,'country',mfg_country,
      'period',CAST(NULL AS STRUCT<start:DATE,end:DATE>)
    )) AS address,
    CAST(NULL AS STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>) AS partOf,
    CAST(NULL AS ARRAY<STRUCT<purpose:STRUCT<coding:ARRAY<STRUCT<system:STRING,version:STRING,code:STRING,display:STRING,userSelected:BOOLEAN>>,text:STRING>,name:STRUCT<use:STRING,text:STRING,family:STRING,given:ARRAY<STRING>,prefix:ARRAY<STRING>,suffix:ARRAY<STRING>,period:STRUCT<start:DATE,end:DATE>>,telecom:ARRAY<STRUCT<system:STRING,value:STRING,use:STRING,rank:INT,period:STRUCT<start:DATE,end:DATE>>>,address:STRUCT<use:STRING,type:STRING,text:STRING,line:ARRAY<STRING>,city:STRING,district:STRING,state:STRING,postalCode:STRING,country:STRING,period:STRUCT<start:DATE,end:DATE>>>>) AS contact,
    CAST(NULL AS ARRAY<STRUCT<reference:STRING,type:STRING,identifier:STRUCT<system:STRING,value:STRING>,display:STRING>>) AS endpoint,
    current_timestamp() AS _silver_ingest_ts,
    'bronze.op_general_payments' AS _src_bronze_table,
    last_seen AS _src_event_ts,
    'op-manufacturer' AS _src_dataset_ver,
    sha2(CONCAT_WS('|', mfg_id, COALESCE(mfg_name,''), COALESCE(mfg_state,''), COALESCE(mfg_country,'')), 256) AS _hash_natural_key,
    false AS _is_deleted
  FROM manufacturers
)
MERGE INTO lakehouse.silver.fhir_organization tgt
USING staged src
ON tgt.id = src.id AND tgt._src_bronze_table = 'bronze.op_general_payments'
WHEN MATCHED AND tgt._hash_natural_key = src._hash_natural_key THEN
  UPDATE SET tgt._silver_ingest_ts = tgt._silver_ingest_ts            -- no-op
WHEN MATCHED THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *;
```

Key design points:
- Manufacturer rows are written **before** the PaymentNotice merge (pipeline ordering), so PaymentNotice's `provider.reference` always resolves.
- The same Organization id (`op-mfg-<ID>`) is used across years — the merge updates the name only if it changed (rare; CMS rarely renames).
- The `_src_bronze_table` predicate on the merge ON clause is intentional: if an NPPES Organization with the same NPI happens to coexist (e.g. a manufacturer is also a Type-2 NPPES org), we keep them as separate FHIR Organizations and let downstream HiPR-style enrichment link them — Open Payments uses its own opaque manufacturer ID, not NPI.
- Teaching-hospital recipients (`Reference(Organization/teach-…)`) are *not* backfilled by the OP pipeline because CMS publishes a separate Teaching Hospital List file; that is a separate ingest path.

## Open questions

1. **Associated products as Extension array vs separate Resource (MedicationKnowledge / DeviceDefinition)** — current design inlines up to 5 products as a nested-extension array on PaymentNotice, which keeps one row per payment and preserves CMS column ordering, but breaks if CMS expands the schema beyond 5 products (already discussed in the Sunshine Act program reviews) and prevents reuse of the product master across payments. Alternative: emit one row per (Record_ID, product_seq) in a sidecar table `silver.fhir_payment_notice_product` and reference them via `Reference(MedicationKnowledge|DeviceDefinition)` in the extension. Recommend extension-array for v1 (simpler analytics SQL); revisit if multi-product joins become common.
2. **Recipient resolution when NPI absent and Profile_ID is the only identifier** — we synthesize `Practitioner/op-profile-<id>` references that dangle until/unless a Practitioner row with that secondary identifier exists. Should the PaymentNotice pipeline *also* upsert a stub Practitioner row from OP demographics (Recipient_First_Name, License_State, Specialty) when NPI is missing? Trade-off: cleaner reference resolution vs. polluting Practitioner master with non-canonical (non-NPPES) entries that may later be reconciled.
3. **paymentStatus terminology binding** — `http://terminology.hl7.org/CodeSystem/paymentstatus` has `paid` / `cleared` / `partially-paid`. Industry payments are always "executed" — there is no payer remittance cycle. We mapped `Change_Type='Delete'` → `cleared` to mean "withdrawn"; this is semantically wrong (the HL7 codeset assumes positive workflow). Should we instead constrain the binding to a custom CMS code system `http://cms.gov/sunshine-act/payment-status` with `published`, `withdrawn`, `disputed`?
4. **Currency** — all OP general payments are USD per regulation today, but research-payments file allows non-USD. Hard-coding `currency='USD'` here is safe for `op_general_payments`; if research payments are added later we need to read currency from the Bronze row.
5. **Idempotency hash coverage** — current `_hash_natural_key` covers only a subset of columns (amount, date, dispute status, delay flag, change type). Risk: CMS re-publishes the same Record_ID with corrected Nature_of_Payment or Form_of_Payment and we miss the change. Safer option: hash all 91 columns (or all extension-feeding columns) at the cost of more frequent rewrites. Recommend expanding hash to include `Nature_of_Payment_or_Transfer_of_Value`, `Form_of_Payment_or_Transfer_of_Value`, and the 5×6 associated-product columns before production.