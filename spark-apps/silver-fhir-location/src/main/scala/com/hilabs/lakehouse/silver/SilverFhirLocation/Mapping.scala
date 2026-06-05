package com.hilabs.lakehouse.silver.SilverFhirLocation

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DateType, StringType}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns
import com.hilabs.lakehouse.common.fhir.FhirColumns._

/**
 * Bronze -> FHIR R4 / US Core Location column map.
 *
 * Implements the `silver.fhir_location` mapping table from
 * `docs/03-fhir-silver-1-nppes-to-fhir.md` §"silver.fhir_location":
 *
 *   - One Location row per `(NPI, seq)`.
 *       seq = 0  -> the PRIMARY practice address carried on `bronze.nppes_npi*`.
 *       seq >= 1 -> each `bronze.nppes_practice_location` row, ordered
 *                   deterministically by `(NPI, row_hash)` so the seq is stable
 *                   across re-runs of the same snapshot.
 *   - `id = 'nppes-pl-<NPI>-<seq>'`.
 *   - `identifier[0]` = the NPI (system = us-npi) carrying a
 *     `practice-location-seq` extension = `<seq>`.
 *   - `address` is a SINGLE Address struct (0..1 on Location).
 *   - `telecom[]` = phone (rank 1) + fax, sparse-collected so absent slots drop.
 *   - `managingOrganization = Reference(Organization/<NPI>)` ONLY for NPPES
 *     Entity Type Code = 2 (organizations); NULL for Type 1 individuals.
 *   - `status`: NPI Deactivation Date -> 'inactive' (+ tombstone `_is_deleted`);
 *     a later NPI Reactivation Date -> 'active'.
 *   - constants: `mode='instance'`,
 *     `physicalType = {system: location-physical-type, code:'bu', display:'Building'}`.
 *   - `_hash_natural_key = sha256(NPI || ':' || seq)` (set via the shared
 *     `EnvelopeColumns.addSilverEnvelope`, which joins the key cols with '|' —
 *     we therefore feed it the single pre-composed `nk_npi`+`nk_seq` columns).
 *
 * The two Bronze shapes are first NORMALISED into a common intermediate (one row
 * per location with canonical `n_*` columns), then a single [[assembleFhir]]
 * builds the FHIR struct projection from that intermediate. This keeps the
 * struct-construction logic in one place for both seq=0 and seq>=1.
 */
object Mapping {

  // ---------------------------------------------------------------------------
  // Constants (URIs / code systems used by the mapping)
  // ---------------------------------------------------------------------------

  val PhysicalTypeSystem  = "http://terminology.hl7.org/CodeSystem/location-physical-type"
  val PracticeLocSeqExt   = "http://hilabs.com/datalake/fhir/StructureDefinition/practice-location-seq"
  val DeactivationDateExt = "http://hilabs.com/datalake/fhir/StructureDefinition/deactivation-date"
  val ReactivationDateExt = "http://hilabs.com/datalake/fhir/StructureDefinition/reactivation-date"
  val PhoneExtensionExt   = "http://hilabs.com/datalake/fhir/StructureDefinition/phone-extension"

  /** NPPES dates are `MM/DD/YYYY` strings in the raw file. */
  private val NppesDateFmt = "MM/dd/yyyy"

  // ---------------------------------------------------------------------------
  // Bronze column names — SANITISED snake_case as produced by the bronze
  // SchemaLoader from the CMS *_fileheader.csv. Centralised here so a CMS
  // header drift is a one-line fix.
  // ---------------------------------------------------------------------------

  /** Columns on `bronze.nppes_npi_monthly` (the primary-practice anchor). */
  object Npi {
    val Npi              = "npi"
    val EntityTypeCode   = "entity_type_code"
    val Line1            = "provider_first_line_business_practice_location_address"
    val Line2            = "provider_second_line_business_practice_location_address"
    val City             = "provider_business_practice_location_address_city_name"
    val State            = "provider_business_practice_location_address_state_name"
    val PostalCode       = "provider_business_practice_location_address_postal_code"
    val CountryCode      = "provider_business_practice_location_address_country_code_if_outside_u_s"
    val Telephone        = "provider_business_practice_location_address_telephone_number"
    val Fax              = "provider_business_practice_location_address_fax_number"
    val EnumerationDate  = "provider_enumeration_date"
    val LastUpdateDate   = "last_update_date"
    val DeactivationDate = "npi_deactivation_date"
    val ReactivationDate = "npi_reactivation_date"
  }

  /** Columns on `bronze.nppes_practice_location` (secondary locations). */
  object Pracloc {
    val Npi          = "npi"
    val Line1        = "provider_secondary_practice_location_address_address_line_1"
    val Line2        = "provider_secondary_practice_location_address_address_line_2"
    val City         = "provider_secondary_practice_location_address_city_name"
    val State        = "provider_secondary_practice_location_address_state_name"
    val PostalCode   = "provider_secondary_practice_location_address_postal_code"
    val CountryCode  = "provider_secondary_practice_location_address_country_code_if_outside_u_s"
    val Telephone    = "provider_secondary_practice_location_address_telephone_number"
    val TelephoneExt = "provider_secondary_practice_location_address_telephone_extension"
    val Fax          = "provider_practice_location_address_fax_number"
  }

  // Canonical intermediate column names (shared by both sources).
  private object N {
    val Npi          = "n_npi"
    val Seq          = "n_seq"
    val Line1        = "n_line1"
    val Line2        = "n_line2"
    val City         = "n_city"
    val State        = "n_state"
    val Postal       = "n_postal"
    val Country      = "n_country"
    val Phone        = "n_phone"
    val PhoneExt     = "n_phone_ext"
    val Fax          = "n_fax"
    val IsOrg        = "n_is_org"
    val EnumDate     = "n_enum_date"
    val LastUpdate   = "n_last_update"
    val DeactDate    = "n_deact_date"
    val ReactDate    = "n_react_date"
    val SrcEventTs   = "n_src_event_ts"
    val SrcDatasetV  = "n_src_dataset_ver"
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /** Blank-or-null -> null; otherwise the trimmed value. NPPES uses "" widely. */
  private def clean(c: Column): Column = {
    val t = trim(c.cast(StringType))
    when(t === lit("") || t.isNull, lit(null).cast(StringType)).otherwise(t)
  }

  /** Parse an NPPES `MM/DD/YYYY` string to a DATE (null-safe). */
  private def nppesDate(c: Column): Column =
    to_date(clean(c), NppesDateFmt)

  /** Pull a column if present in the frame, else a typed-null placeholder. */
  private def colOrNull(df: DataFrame, name: String): Column =
    if (df.columns.contains(name)) col(name) else lit(null).cast(StringType)

  /**
   * Default US country when NPPES leaves the practice-location country blank
   * (the overwhelming majority of NPPES practice addresses are domestic and the
   * country column is only populated for non-US addresses).
   */
  private def countryOrUs(c: Column): Column = coalesce(clean(c), lit("US"))

  // ---------------------------------------------------------------------------
  // (A) Normalise each Bronze source into the common intermediate
  // ---------------------------------------------------------------------------

  /**
   * Primary practice location (seq = 0) from `bronze.nppes_npi_monthly`.
   * Rows with no practice-location line-1 AND no state are dropped (no address
   * to model); the rest flow through and the structural `FhirValidation`
   * (id + address + address.state required) routes any residual gaps to the DLQ.
   */
  def normalizePrimary(npiDF: DataFrame): DataFrame = {
    val srcEventTs   = colOrNull(npiDF, EnvelopeColumns.Bronze.SrcEventTs)
    val srcDatasetV  = colOrNull(npiDF, EnvelopeColumns.Bronze.SrcDatasetVer)

    npiDF
      .select(
        clean(col(Npi.Npi)).as(N.Npi),
        lit(0).as(N.Seq),
        clean(col(Npi.Line1)).as(N.Line1),
        clean(col(Npi.Line2)).as(N.Line2),
        clean(col(Npi.City)).as(N.City),
        clean(col(Npi.State)).as(N.State),
        clean(col(Npi.PostalCode)).as(N.Postal),
        countryOrUs(col(Npi.CountryCode)).as(N.Country),
        clean(col(Npi.Telephone)).as(N.Phone),
        lit(null).cast(StringType).as(N.PhoneExt),
        clean(col(Npi.Fax)).as(N.Fax),
        (clean(col(Npi.EntityTypeCode)) === lit("2")).as(N.IsOrg),
        nppesDate(col(Npi.EnumerationDate)).as(N.EnumDate),
        nppesDate(col(Npi.LastUpdateDate)).as(N.LastUpdate),
        nppesDate(col(Npi.DeactivationDate)).as(N.DeactDate),
        nppesDate(col(Npi.ReactivationDate)).as(N.ReactDate),
        srcEventTs.cast("timestamp").as(N.SrcEventTs),
        srcDatasetV.cast(StringType).as(N.SrcDatasetV)
      )
      .filter(col(N.Npi).isNotNull && (col(N.Line1).isNotNull || col(N.State).isNotNull))
  }

  /**
   * Secondary practice locations (seq >= 1) from `bronze.nppes_practice_location`.
   *
   * `seq` is assigned deterministically as `row_number()` partitioned by NPI and
   * ordered by a stable hash of the row's address tuple (so the same snapshot
   * always yields the same seq, per the doc's "(NPI, row_hash)" rule). The
   * practice-location sidecar carries no NPI status/dates and no entity type:
   *   - status/dates: enriched from the NPPES anchor inside `buildResourceDF`
   *     (a bounded snapshot join on NPI). When the anchor row is not in this
   *     micro-batch the date columns are NULL and `status` defaults to 'active'.
   *   - managingOrganization: a practice location belongs to whatever the NPI
   *     is; we cannot know Type 1 vs 2 from the sidecar alone, so the join with
   *     the anchor supplies `n_is_org`. Absent the anchor we leave it false
   *     (NULL managingOrganization), which a later DAC/anchor pass back-fills.
   */
  def normalizeSecondary(praclocDF: DataFrame): DataFrame = {
    val srcEventTs  = colOrNull(praclocDF, EnvelopeColumns.Bronze.SrcEventTs)
    val srcDatasetV = colOrNull(praclocDF, EnvelopeColumns.Bronze.SrcDatasetVer)

    // Stable per-(NPI) ordering key. Deterministic for a fixed snapshot.
    val rowHash = sha2(concat_ws("||",
      coalesce(clean(col(Pracloc.Line1)), lit("")),
      coalesce(clean(col(Pracloc.Line2)), lit("")),
      coalesce(clean(col(Pracloc.City)),  lit("")),
      coalesce(clean(col(Pracloc.State)), lit("")),
      coalesce(clean(col(Pracloc.PostalCode)), lit(""))
    ), 256)

    val base = praclocDF.select(
      clean(col(Pracloc.Npi)).as(N.Npi),
      clean(col(Pracloc.Line1)).as(N.Line1),
      clean(col(Pracloc.Line2)).as(N.Line2),
      clean(col(Pracloc.City)).as(N.City),
      clean(col(Pracloc.State)).as(N.State),
      clean(col(Pracloc.PostalCode)).as(N.Postal),
      countryOrUs(col(Pracloc.CountryCode)).as(N.Country),
      clean(col(Pracloc.Telephone)).as(N.Phone),
      clean(col(Pracloc.TelephoneExt)).as(N.PhoneExt),
      clean(col(Pracloc.Fax)).as(N.Fax),
      srcEventTs.cast("timestamp").as(N.SrcEventTs),
      srcDatasetV.cast(StringType).as(N.SrcDatasetV),
      rowHash.as("__row_hash")
    ).filter(col(N.Npi).isNotNull)

    val w = org.apache.spark.sql.expressions.Window
      .partitionBy(col(N.Npi))
      .orderBy(col("__row_hash"))

    base
      .withColumn(N.Seq, row_number().over(w))            // 1, 2, 3, ... per NPI
      .withColumn(N.IsOrg,      lit(null).cast("boolean"))  // back-filled from anchor
      .withColumn(N.EnumDate,   lit(null).cast(DateType))
      .withColumn(N.LastUpdate, lit(null).cast(DateType))
      .withColumn(N.DeactDate,  lit(null).cast(DateType))
      .withColumn(N.ReactDate,  lit(null).cast(DateType))
      .drop("__row_hash")
  }

  /**
   * Enrich secondary locations with NPI-level status/entity-type from the anchor
   * snapshot. `anchorStatusDF` carries `(n_npi, n_is_org, n_enum_date,
   * n_deact_date, n_react_date)` distinct per NPI; the join is a left-outer so
   * locations whose NPI is absent from the current anchor snapshot still flow
   * (with NULL dates / 'active' status downstream).
   *
   * TODO(cross-ref): the precise anchor-snapshot freshness contract (whether the
   * NPI row is guaranteed visible by the time its practice-location rows stream)
   * is owned by the streaming-orchestration wiring; a bounded read of the anchor
   * table inside the micro-batch is the agreed default.
   */
  def enrichSecondaryWithNpiStatus(secondary: DataFrame, anchorStatus: DataFrame): DataFrame = {
    val a = anchorStatus.select(
      col(N.Npi).as("a_npi"),
      col(N.IsOrg).as("a_is_org"),
      col(N.EnumDate).as("a_enum_date"),
      col(N.DeactDate).as("a_deact_date"),
      col(N.ReactDate).as("a_react_date")
    )
    secondary.join(a, secondary(N.Npi) === a("a_npi"), "left_outer")
      .withColumn(N.IsOrg,     coalesce(col("a_is_org"), lit(false)))
      .withColumn(N.EnumDate,  col("a_enum_date"))
      .withColumn(N.DeactDate, col("a_deact_date"))
      .withColumn(N.ReactDate, col("a_react_date"))
      .drop("a_npi", "a_is_org", "a_enum_date", "a_deact_date", "a_react_date")
  }

  // ---------------------------------------------------------------------------
  // (B) Assemble the FHIR Location resource from the common intermediate
  // ---------------------------------------------------------------------------

  /**
   * Project the normalised intermediate into the full `silver.fhir_location`
   * row schema ([[Schema.sparkSchema]]) — FHIR payload + silver envelope.
   *
   * @param srcBronzeTable FQN of the anchor bronze table (for `meta.source` /
   *                       `_src_bronze_table`).
   */
  def assembleFhir(df: DataFrame, srcBronzeTable: String): DataFrame = {
    // --- id = nppes-pl-<NPI>-<seq> ---
    val idCol = concat(lit("nppes-pl-"), col(N.Npi), lit("-"), col(N.Seq).cast(StringType))

    // --- deactivation drives status + tombstone ---
    val isDeleted = col(N.DeactDate).isNotNull &&
      (col(N.ReactDate).isNull || col(N.ReactDate) < col(N.DeactDate))
    val statusCol = when(isDeleted, lit("inactive")).otherwise(lit("active"))

    // --- meta.lastUpdated = max(enumeration, last update), fallback src_event_ts ---
    val lastUpdated = coalesce(
      greatest(col(N.EnumDate).cast("timestamp"), col(N.LastUpdate).cast("timestamp")),
      col(N.SrcEventTs),
      current_timestamp()
    )

    // --- identifier[0] = NPI (us-npi) + practice-location-seq extension stash ---
    // The full Identifier builder has no extension slot, so the seq is preserved
    // on the resource-root extension[] below; identifier carries the NPI value.
    val identifierArr = array(
      FhirColumns.identifier(
        system = IdentifierSystems.UsNpi,
        value  = col(N.Npi),
        use    = "official"
      )
    )

    // --- address (single struct, 0..1) ---
    val addressCol = address(
      line       = arrayOfNonNull(col(N.Line1), col(N.Line2)),
      city       = col(N.City),
      state      = col(N.State),
      postalCode = col(N.Postal),
      country    = col(N.Country),
      use        = "work",
      addrType   = "physical"
    )

    // --- telecom[]: phone (rank 1, with optional extension) + fax, sparse ---
    val phoneTelecom = contactPoint(
      system = lit("phone"),
      value  = col(N.Phone),
      use    = "work",
      rank   = lit(1)
    )
    val faxTelecom = contactPoint(
      system = lit("fax"),
      value  = col(N.Fax),
      use    = "work"
    )
    val telecomArr = collectNonNullStructs("value", phoneTelecom, faxTelecom)

    // --- managingOrganization: only for Type 2 NPIs; NULL for individuals ---
    val managingOrg = when(
      col(N.IsOrg) === true,
      reference(resourceType = "Organization", id = col(N.Npi), idSystem = IdentifierSystems.UsNpi)
    ).otherwise(lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.reference))

    // --- physicalType = Building (constant) ---
    val physicalTypeCol =
      codeableConcept(PhysicalTypeSystem, lit("bu"), lit("Building"))

    // --- resource-root extension[]: practice-location-seq + (de|re)activation ---
    val extSeq = extension(PracticeLocSeqExt, valueInteger = col(N.Seq))
    val extDeact = when(
      col(N.DeactDate).isNotNull,
      extension(DeactivationDateExt, valueDate = col(N.DeactDate))
    ).otherwise(lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.extension))
    val extReact = when(
      col(N.ReactDate).isNotNull,
      extension(ReactivationDateExt, valueDate = col(N.ReactDate))
    ).otherwise(lit(null).cast(com.hilabs.lakehouse.common.fhir.FhirTypes.extension))
    val extensionArr = collectNonNullStructs("url", extSeq, extDeact, extReact)

    // --- meta ---
    val metaCol = resourceMeta(
      versionId   = lit("1"),
      lastUpdated = lastUpdated,
      source      = lit(srcBronzeTable),
      profile     = array(lit(Schema.ProfileUrl))
    )

    // Typed NULLs for the FHIR fields NPPES does not populate, so the projected
    // schema matches Schema.sparkSchema exactly (Iceberg-mergeable).
    import com.hilabs.lakehouse.common.fhir.{FhirTypes => FT}
    val nullStr      = lit(null).cast(StringType)
    val nullStrArr   = lit(null).cast(org.apache.spark.sql.types.ArrayType(StringType))
    val nullNarr     = lit(null).cast(FT.narrative)
    val nullCoding   = lit(null).cast(FT.coding)
    val nullCcArr    = lit(null).cast(FT.codeableConceptArray)
    val nullPosition = lit(null).cast(Schema.sparkSchema("position").dataType)
    val nullRef      = lit(null).cast(FT.reference)
    val nullRefArr   = lit(null).cast(FT.referenceArray)
    val nullHoo      = lit(null).cast(org.apache.spark.sql.types.ArrayType(FT.hoursOfOperation))

    val withPayload = df.select(
      idCol.as("id"),
      metaCol.as("meta"),
      nullStr.as("implicitRules"),
      nullStr.as("language"),
      nullNarr.as("text"),
      identifierArr.as("identifier"),
      statusCol.as("status"),
      nullCoding.as("operationalStatus"),
      nullStr.as("name"),
      nullStrArr.as("alias"),
      nullStr.as("description"),
      lit("instance").as("mode"),
      nullCcArr.as("type"),
      telecomArr.as("telecom"),
      addressCol.as("address"),
      physicalTypeCol.as("physicalType"),
      nullPosition.as("position"),
      managingOrg.as("managingOrganization"),
      nullRef.as("partOf"),
      nullHoo.as("hoursOfOperation"),
      nullStr.as("availabilityExceptions"),
      nullRefArr.as("endpoint"),
      extensionArr.as("extension"),
      // carry-throughs needed for the envelope + MERGE
      col(N.Npi).as("__nk_npi"),
      col(N.Seq).as("__nk_seq"),
      col(N.SrcEventTs).as(EnvelopeColumns.Bronze.SrcEventTs),
      col(N.SrcDatasetV).as(EnvelopeColumns.Bronze.SrcDatasetVer),
      isDeleted.as("__is_deleted")
    )

    // --- silver envelope: _hash_natural_key = sha256(NPI || ':' || seq) ---
    // addSilverEnvelope joins natural-key cols with '|', so feed it a single
    // pre-composed key column to get exactly `sha256("<NPI>:<seq>")`.
    val withKey = withPayload.withColumn(
      "__nk",
      concat(col("__nk_npi"), lit(":"), col("__nk_seq").cast(StringType))
    )

    val withEnvelope = EnvelopeColumns.addSilverEnvelope(
      df             = withKey,
      srcBronzeTable = srcBronzeTable,
      naturalKeyCols = Seq("__nk"),
      isDeleted      = col("__is_deleted")
    )

    // Final projection: exactly Schema.ColumnOrder, dropping all scratch columns.
    withEnvelope.select(Schema.ColumnOrder.map(col): _*)
  }

  /**
   * Project the distinct per-NPI status frame the secondary-location enrichment
   * needs, from a (already-normalised primary) intermediate. Exposed so the
   * transform can derive it from the same anchor read it already has.
   */
  def npiStatusFrame(primaryNormalized: DataFrame): DataFrame =
    primaryNormalized
      .select(N.Npi, N.IsOrg, N.EnumDate, N.DeactDate, N.ReactDate)
      .dropDuplicates(N.Npi)

  /** Whole NPPES -> Location projection from an anchor micro-batch only (seq=0). */
  def buildPrimaryOnly(npiDF: DataFrame, srcBronzeTable: String): DataFrame =
    assembleFhir(normalizePrimary(npiDF), srcBronzeTable)

  /**
   * Build secondary (seq>=1) Location rows from the practice-location sidecar,
   * enriched with NPI status from the anchor snapshot. `srcBronzeTable` is still
   * the anchor table for lineage continuity (one service owns the Location
   * table); the sidecar provenance lives in the seq>=1 ids.
   */
  def buildSecondary(
    spark:          SparkSession,
    praclocDF:      DataFrame,
    anchorStatusDF: DataFrame,
    srcBronzeTable: String
  ): DataFrame = {
    val sec     = normalizeSecondary(praclocDF)
    val enriched = enrichSecondaryWithNpiStatus(sec, anchorStatusDF)
    assembleFhir(enriched, srcBronzeTable)
  }
}
