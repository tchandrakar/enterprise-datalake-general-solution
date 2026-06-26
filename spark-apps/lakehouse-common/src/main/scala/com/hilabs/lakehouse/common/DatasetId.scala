package com.hilabs.lakehouse.common

/**
 * The full enumeration of datasets the lakehouse ingests. Every Kafka pointer
 * message carries a `dataset_id` matching one of these `wireId` strings; the
 * bronze ingestor routes records to the matching bronze table.
 *
 * Adding a dataset:
 *   1. Add a new case object below with a stable `wireId` (snake_case).
 *   2. Update `parse` table by adding to `All`.
 *   3. Wire a producer in producer-svc and a Kafka topic in docker-compose.
 *   4. Add the bronze table DDL to docs/bronze_ddl.sql.
 *   5. If the producer side emits a different `dataset_id` spelling than the
 *      bronze table name, list it in `aliases` so `parse` still resolves it.
 */
sealed trait DatasetId {
  /** Stable identifier used on the wire (Kafka envelope `dataset_id`). */
  def wireId: String

  /**
   * Alternate wire `dataset_id` spellings that also resolve to this dataset.
   *
   * The producer side of the contract — producer-svc `dataset-mapping`,
   * control-plane-api `dataset-inference`, and the authoritative
   * `schemas/dataset-id.values.json` + `pointer-message.schema.json` enum — settled
   * on a few names that differ from the bronze table names used as `wireId` here
   * (e.g. wire `nppes_pracloc` vs bronze `nppes_practice_location`). Listing those
   * spellings here lets `parse` accept the wire contract verbatim without renaming
   * bronze tables or touching the authoritative envelope schema.
   */
  def aliases: Set[String] = Set.empty

  /** The bronze Iceberg table this dataset lands in (qualified at call-site). */
  def bronzeTable: String

  /** The Kafka topic carrying pointer messages for this dataset. */
  def kafkaTopic: String

  /** The dataset family (NPPES, DAC, OPEN_PAYMENTS) - used for grouping in UI. */
  def family: DatasetId.Family
}

object DatasetId {

  sealed trait Family { def name: String }
  object Family {
    case object Nppes         extends Family { val name = "NPPES" }
    case object DAC           extends Family { val name = "DAC" }
    case object OpenPayments  extends Family { val name = "OPEN_PAYMENTS" }
  }

  // ---------------------------------------------------------------------------
  // NPPES family - National Plan & Provider Enumeration System
  // ---------------------------------------------------------------------------
  case object NppesNpiMonthly extends DatasetId {
    val wireId      = "nppes_npi_monthly"
    val bronzeTable = "nppes_npi_monthly"
    val kafkaTopic  = "ingest.events.nppes"
    val family      = Family.Nppes
  }
  case object NppesOthername extends DatasetId {
    val wireId      = "nppes_othername"
    val bronzeTable = "nppes_othername"
    val kafkaTopic  = "ingest.events.nppes"
    val family      = Family.Nppes
  }
  case object NppesPracticeLocation extends DatasetId {
    val wireId      = "nppes_practice_location"
    // Producer/control-plane/envelope-schema emit the short form `nppes_pracloc`.
    override val aliases = Set("nppes_pracloc")
    val bronzeTable = "nppes_practice_location"
    val kafkaTopic  = "ingest.events.nppes"
    val family      = Family.Nppes
  }
  case object NppesEndpoint extends DatasetId {
    val wireId      = "nppes_endpoint"
    val bronzeTable = "nppes_endpoint"
    val kafkaTopic  = "ingest.events.nppes"
    val family      = Family.Nppes
  }

  // ---------------------------------------------------------------------------
  // DAC family - Doctors and Clinicians national downloadable file
  // ---------------------------------------------------------------------------
  case object DacNationalDownloadable extends DatasetId {
    val wireId      = "dac_national_downloadable"
    // Producer/control-plane/envelope-schema emit the short form `dac_national`.
    override val aliases = Set("dac_national")
    val bronzeTable = "dac_national_downloadable"
    val kafkaTopic  = "ingest.events.dac"
    val family      = Family.DAC
  }

  // ---------------------------------------------------------------------------
  // Open Payments family
  // ---------------------------------------------------------------------------
  case object OpenPaymentsGeneral extends DatasetId {
    val wireId      = "open_payments_general"
    // Producer/control-plane/envelope-schema emit `op_general_payments_yearly`.
    override val aliases = Set("op_general_payments_yearly")
    val bronzeTable = "open_payments_general"
    val kafkaTopic  = "ingest.events.openpayments"
    val family      = Family.OpenPayments
  }
  case object OpenPaymentsResearch extends DatasetId {
    val wireId      = "open_payments_research"
    val bronzeTable = "open_payments_research"
    val kafkaTopic  = "ingest.events.openpayments"
    val family      = Family.OpenPayments
  }
  case object OpenPaymentsOwnership extends DatasetId {
    val wireId      = "open_payments_ownership"
    val bronzeTable = "open_payments_ownership"
    val kafkaTopic  = "ingest.events.openpayments"
    val family      = Family.OpenPayments
  }

  // ---------------------------------------------------------------------------
  // Registry
  // ---------------------------------------------------------------------------
  val All: Seq[DatasetId] = Seq(
    NppesNpiMonthly,
    NppesOthername,
    NppesPracticeLocation,
    NppesEndpoint,
    DacNationalDownloadable,
    OpenPaymentsGeneral,
    OpenPaymentsResearch,
    OpenPaymentsOwnership
  )

  /**
   * Lookup table by wire id (lowercased) — the canonical `wireId` plus any
   * producer-side `aliases`. Built defensively: a duplicate key across datasets
   * (a copy-paste alias clash) fails fast at class-load rather than silently
   * shadowing one dataset with another.
   */
  private val byWireId: Map[String, DatasetId] = {
    val pairs: Seq[(String, DatasetId)] =
      All.flatMap(d => (d.wireId +: d.aliases.toSeq).map(_.toLowerCase -> d))
    val dupes = pairs.groupBy(_._1).collect { case (k, vs) if vs.size > 1 => k }
    require(dupes.isEmpty, s"Duplicate DatasetId wire id/alias(es): ${dupes.mkString(", ")}")
    pairs.toMap
  }

  /** Parse a wire id into a `DatasetId`. */
  def parse(s: String): Either[String, DatasetId] = {
    val key = Option(s).map(_.trim.toLowerCase).getOrElse("")
    byWireId.get(key) match {
      case Some(d) => Right(d)
      case None    =>
        val known = byWireId.keys.toSeq.sorted.mkString(", ")
        Left(s"Unknown dataset_id '$s' (known: $known)")
    }
  }

  /** Parse with throw - convenient for tests / startup. */
  def parseUnsafe(s: String): DatasetId =
    parse(s).fold(msg => throw new IllegalArgumentException(msg), identity)

  /** All datasets in a given family. */
  def byFamily(f: Family): Seq[DatasetId] = All.filter(_.family == f)

  /** All datasets that share a Kafka topic. */
  def byTopic(topic: String): Seq[DatasetId] = All.filter(_.kafkaTopic == topic)
}
