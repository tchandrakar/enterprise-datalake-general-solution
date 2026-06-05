package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.{IntegerType, StructField, StringType, StructType}

/**
 * Placeholder bronze schema for the CMS Open Payments Research file
 * (`OP_DTL_RSRCH_*`).
 *
 * The POC does not ship a sidecar header for this dataset yet - when the file
 * lands under `landing/open_payments/`, copy the header line into
 * `resources/schemas/open_payments_research.fileheader.csv` and the schema
 * will populate without code changes.
 *
 * Until then we expose a minimal best-effort placeholder of
 *   (record_id string, program_year int)
 * so the BronzeTables DDL helper still has something to bootstrap the table
 * with. The writer routine NO-OPs when the sidecar is absent.
 */
object OpenPaymentsResearchSchema {
  val HeaderResource: String = "schemas/open_payments_research.fileheader.csv"
  val TableName:      String = "open_payments_research"
  val PartitionColumn:String = "program_year"

  lazy val schema: StructType = {
    val classLoader = Thread.currentThread.getContextClassLoader
    if (classLoader.getResource(HeaderResource) != null)
      SchemaLoader.withOverrides(
        SchemaLoader.stringStructFromHeader(HeaderResource),
        Map("program_year" -> IntegerType)
      )
    else
      StructType(Array(
        StructField("record_id",    StringType,  nullable = true),
        StructField("program_year", IntegerType, nullable = true)
      ))
  }
}
