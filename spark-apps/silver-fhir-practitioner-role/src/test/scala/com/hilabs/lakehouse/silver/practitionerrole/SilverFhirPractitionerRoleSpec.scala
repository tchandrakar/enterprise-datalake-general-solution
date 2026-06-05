package com.hilabs.lakehouse.silver.practitionerrole

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.hilabs.lakehouse.common.EnvelopeColumns
import com.hilabs.lakehouse.common.fhir.{FhirTypes, FhirValidation}

/**
 * Unit tests for `silver-fhir-practitioner-role`.
 *
 * No live Iceberg/Kafka/MinIO is needed: a local single-JVM [[SparkSession]]
 * exercises the schema contract and the Bronze->FHIR [[Mapping]] projection
 * directly on in-memory DataFrames. This mirrors the foundation modules'
 * test style (lakehouse-common's MergeHelpersSpec) and keeps CI hermetic.
 */
class SilverFhirPractitionerRoleSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .appName("silver-fhir-practitioner-role-test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit =
    if (spark != null) spark.stop()

  // ---------------------------------------------------------------------------
  // Minimal Bronze input — only the columns Mapping reads, all StringType (the
  // bronze layer keeps everything string). All 15 taxonomy slots' columns are
  // present (the explode references every slot).
  // ---------------------------------------------------------------------------

  private val baseCols: Seq[String] = Seq(
    "npi", "entity_type_code",
    "provider_enumeration_date", "npi_deactivation_date", "npi_reactivation_date",
    "certification_date",
    "provider_business_practice_location_address_telephone_number",
    "provider_business_practice_location_address_fax_number"
  )

  private def slotCols: Seq[String] = (1 to Mapping.TaxonomySlots).flatMap { n =>
    Seq(
      s"healthcare_provider_taxonomy_code_$n",
      s"provider_license_number_$n",
      s"provider_license_number_state_code_$n",
      s"healthcare_provider_primary_taxonomy_switch_$n",
      s"healthcare_provider_taxonomy_group_$n"
    )
  }

  /** Bronze schema: every Mapping-referenced column + the two carried lineage cols. */
  private def bronzeSchema: StructType = {
    val business = (baseCols ++ slotCols).map(c => StructField(c, StringType, nullable = true))
    val lineage = Seq(
      StructField(EnvelopeColumns.Bronze.SrcEventTs,    TimestampType, nullable = true),
      StructField(EnvelopeColumns.Bronze.SrcDatasetVer, StringType,    nullable = true)
    )
    StructType(business ++ lineage)
  }

  /** Build a one-row Bronze DataFrame from a (col -> value) map (missing cols = null). */
  private def bronzeRow(values: Map[String, Any]): DataFrame = {
    val schema = bronzeSchema
    val rowVals = schema.fields.map(f => values.getOrElse(f.name, null))
    val row = Row.fromSeq(rowVals.toIndexedSeq)
    spark.createDataFrame(java.util.Collections.singletonList(row), schema)
  }

  private val Ts = java.sql.Timestamp.valueOf("2026-01-15 00:00:00")

  // A Type-1 individual with two populated taxonomy slots (slot 1 is primary).
  private def type1TwoTaxonomies: DataFrame = bronzeRow(Map(
    "npi"                      -> "1003000126",
    "entity_type_code"         -> "1",
    "provider_enumeration_date" -> "05202005",          // MMDDYYYY
    "certification_date"       -> "06152010",
    "provider_business_practice_location_address_telephone_number" -> "5715551234",
    "healthcare_provider_taxonomy_code_1"            -> "207Q00000X",  // Family Medicine
    "healthcare_provider_primary_taxonomy_switch_1"  -> "Y",
    "provider_license_number_1"                      -> "MD12345",
    "provider_license_number_state_code_1"           -> "VA",
    "healthcare_provider_taxonomy_group_1"           -> "193400000X",
    "healthcare_provider_taxonomy_code_2"            -> "208D00000X",  // General Practice
    "healthcare_provider_primary_taxonomy_switch_2"  -> "N",
    EnvelopeColumns.Bronze.SrcEventTs                -> Ts,
    EnvelopeColumns.Bronze.SrcDatasetVer             -> "2026-01"
  ))

  // ===========================================================================
  // 1) Schema contract tests
  // ===========================================================================

  test("DDL targets silver.fhir_practitioner_role with MoR + correct partition spec") {
    val ddl = Schema.createTableDdl("lakehouse.silver.fhir_practitioner_role")
    ddl should include ("CREATE TABLE IF NOT EXISTS lakehouse.silver.fhir_practitioner_role")
    ddl should include ("USING iceberg")
    ddl should include ("PARTITIONED BY (bucket(64, practitioner.identifier.value))")
    ddl should include ("'write.merge.mode'='merge-on-read'")
    ddl should include ("'format-version'='2'")
    // The doc's "for all tables" file-size + sort-order knobs.
    ddl should include ("'write.target-file-size-bytes'='134217728'")
    ddl should include ("'sort-order'='id'")
  }

  test("DDL declares the US Core PractitionerRole top-level elements") {
    val ddl = Schema.createTableDdl("lakehouse.silver.fhir_practitioner_role")
    Seq("practitioner", "organization", "code", "specialty", "location",
        "healthcareService", "period", "active", "identifier", "extension",
        "_hash_natural_key", "_is_deleted").foreach { c =>
      ddl should include (c)
    }
  }

  test("sparkSchema id is the non-null business key and matches the DDL column set") {
    val idField = Schema.sparkSchema("id")
    idField.nullable shouldBe false
    idField.dataType shouldBe StringType

    Schema.BusinessKey shouldBe Seq("id")

    // The projected schema column set must equal the declared columnNames list.
    Schema.sparkSchema.fieldNames.toSeq shouldBe Schema.columnNames
  }

  test("sparkSchema nested FHIR datatypes are composed from FhirTypes (no drift)") {
    Schema.sparkSchema("practitioner").dataType shouldBe FhirTypes.reference
    Schema.sparkSchema("organization").dataType shouldBe FhirTypes.reference
    Schema.sparkSchema("code").dataType        shouldBe FhirTypes.codeableConceptArray
    Schema.sparkSchema("specialty").dataType   shouldBe FhirTypes.codeableConceptArray
    Schema.sparkSchema("location").dataType    shouldBe FhirTypes.referenceArray
    Schema.sparkSchema("identifier").dataType  shouldBe FhirTypes.identifierArray
    Schema.sparkSchema("period").dataType      shouldBe FhirTypes.periodDateTime
    Schema.sparkSchema("meta").dataType        shouldBe FhirTypes.resourceMeta
  }

  // ===========================================================================
  // 2) Mapping (Bronze -> FHIR) tests
  // ===========================================================================

  /**
   * Recursively rebuild a [[DataType]] with every nested field/element marked
   * nullable. This is the public-API equivalent of Spark's `private[spark]`
   * `DataType.asNullable`, and models exactly the Iceberg/Spark MERGE
   * write-compatibility rule: a non-null source column may always land into a
   * nullable target column, so the meaningful schema-equality is "equal once
   * nullability is normalised".
   */
  private def normalizeNullable(dt: DataType): DataType = dt match {
    case StructType(fields) =>
      StructType(fields.map(f => f.copy(dataType = normalizeNullable(f.dataType), nullable = true)))
    case ArrayType(el, _)        => ArrayType(normalizeNullable(el), containsNull = true)
    case MapType(k, v, _)        => MapType(normalizeNullable(k), normalizeNullable(v), valueContainsNull = true)
    case other                   => other
  }

  test("buildResourceDF output schema matches the target table schema exactly") {
    val out = Mapping.buildResourceDF(spark, type1TwoTaxonomies)
    out.schema.fieldNames.toSeq shouldBe Schema.columnNames
    // Field-by-field datatype equality with the storage contract, comparing with
    // nullability normalised: literal-sourced columns (id, meta.versionId, ...)
    // are non-nullable in the projection but nullable in the storage schema; the
    // MERGE write-compatibility check is exactly an asNullable match.
    out.schema.fields.foreach { f =>
      normalizeNullable(f.dataType) shouldBe normalizeNullable(Schema.sparkSchema(f.name).dataType)
    }
  }

  test("a Type-1 NPI explodes into one PractitionerRole per populated taxonomy slot") {
    val out = Mapping.buildResourceDF(spark, type1TwoTaxonomies).cache()
    out.count() shouldBe 2

    val byId = out.select("id").collect().map(_.getString(0)).toSet
    // id = <practNPI>-self-nppes-pl-<NPI>-0-<seq>
    byId should contain ("1003000126-self-nppes-pl-1003000126-0-1")
    byId should contain ("1003000126-self-nppes-pl-1003000126-0-2")
  }

  test("self-role: organization is NULL and location references the primary practice loc") {
    val out  = Mapping.buildResourceDF(spark, type1TwoTaxonomies)
    val rows = out.select("organization", "location", "practitioner").collect()
    rows.foreach { r =>
      r.isNullAt(0) shouldBe true // organization == NULL  (self-role)
      val locRef = r.getSeq[Row](1).head.getAs[String]("reference")
      locRef shouldBe "Location/nppes-pl-1003000126-0"
      r.getStruct(2).getAs[String]("reference") shouldBe "Practitioner/1003000126"
    }
  }

  test("code[] is the slot's NUCC taxonomy; specialty[] mirrors it and adds the taxonomy group") {
    val out = Mapping.buildResourceDF(spark, type1TwoTaxonomies)
    val slot1 = out.filter("id = '1003000126-self-nppes-pl-1003000126-0-1'").head()

    // code[0].coding[0] = {system: NUCC, code: 207Q00000X}.
    // Use Row.getSeq (returns scala.collection.Seq) — Spark backs array columns
    // with mutable ArraySeq, which won't cast to immutable Seq via getAs[Seq[_]].
    val code0   = slot1.getSeq[Row](slot1.fieldIndex("code")).head
    val coding0 = code0.getSeq[Row](code0.fieldIndex("coding")).head
    coding0.getAs[String]("system") shouldBe "http://nucc.org/provider-taxonomy"
    coding0.getAs[String]("code")   shouldBe "207Q00000X"

    // specialty has the NUCC taxonomy AND the NUCC taxonomy-group entry.
    val specialties = slot1.getSeq[Row](slot1.fieldIndex("specialty"))
    val systems = specialties.map { cc =>
      cc.getSeq[Row](cc.fieldIndex("coding")).head.getAs[String]("system")
    }.toSet
    systems should contain ("http://nucc.org/provider-taxonomy")
    systems should contain ("http://nucc.org/provider-taxonomy-group")
  }

  test("primary taxonomy switch Y stamps the primary-role extension and certification-date period") {
    val out   = Mapping.buildResourceDF(spark, type1TwoTaxonomies)
    val slot1 = out.filter("id = '1003000126-self-nppes-pl-1003000126-0-1'").head()
    val slot2 = out.filter("id = '1003000126-self-nppes-pl-1003000126-0-2'").head()

    def hasPrimaryRoleExt(r: Row): Boolean =
      r.getSeq[Row](r.fieldIndex("extension")).exists { e =>
        val url = e.getAs[String]("url")
        val vbIdx = e.fieldIndex("valueBoolean")
        url != null && url.endsWith("primary-role") &&
          !e.isNullAt(vbIdx) && e.getBoolean(vbIdx)
      }

    hasPrimaryRoleExt(slot1) shouldBe true   // switch_1 = Y
    hasPrimaryRoleExt(slot2) shouldBe false  // switch_2 = N

    // period.start for the primary slot uses Certification Date (2010-06-15).
    val periodStart = slot1.getAs[Row]("period").getAs[java.sql.Timestamp]("start")
    periodStart.toString should startWith ("2010-06-15")
  }

  test("Type-2 organization rows do NOT seed a PractitionerRole here") {
    val type2 = bronzeRow(Map(
      "npi"               -> "1104000005",
      "entity_type_code"  -> "2",
      "healthcare_provider_taxonomy_code_1" -> "261Q00000X",
      EnvelopeColumns.Bronze.SrcEventTs -> Ts
    ))
    Mapping.buildResourceDF(spark, type2).count() shouldBe 0
  }

  test("an active Type-1 role passes US Core PractitionerRole validation") {
    val out = Mapping.buildResourceDF(spark, type1TwoTaxonomies)
    val (valid, dlq) = FhirValidation.partition(out, FhirValidation.practitionerRoleRules)
    valid.count() shouldBe 2
    dlq.count()   shouldBe 0
  }

  test("a deactivated NPI yields active=false and an _is_deleted tombstone") {
    val deactivated = bronzeRow(Map(
      "npi"                     -> "1205000004",
      "entity_type_code"        -> "1",
      "provider_enumeration_date" -> "01012010",
      "npi_deactivation_date"   -> "03012024",
      "healthcare_provider_taxonomy_code_1" -> "207Q00000X",
      EnvelopeColumns.Bronze.SrcEventTs -> Ts
    ))
    val r = Mapping.buildResourceDF(spark, deactivated).head()
    r.getAs[Boolean]("active") shouldBe false
    r.getAs[Boolean](EnvelopeColumns.Silver.IsDeleted) shouldBe true
  }

  test("envelope: natural-key hash is populated and source bronze table is stamped") {
    val out = Mapping.buildResourceDF(spark, type1TwoTaxonomies).head()
    Option(out.getAs[String](EnvelopeColumns.Silver.HashNaturalKey)).exists(_.nonEmpty) shouldBe true
    out.getAs[String](EnvelopeColumns.Silver.SrcBronzeTable) shouldBe Mapping.BronzeSource
  }
}
