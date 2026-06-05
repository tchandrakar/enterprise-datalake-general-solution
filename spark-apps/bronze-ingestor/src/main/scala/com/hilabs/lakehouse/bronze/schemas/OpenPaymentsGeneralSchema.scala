package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.{IntegerType, StructType}

/**
 * Bronze schema for the CMS Open Payments General-payments yearly file
 * (e.g. `OP_DTL_GNRL_PGYR2024_*.csv`).
 *
 * Layout (~91 cols) - cached under
 * `resources/schemas/open_payments_general.fileheader.csv`.
 *
 * Bronze keeps everything string EXCEPT `program_year`, which is promoted to
 * INT so the bronze table can be partitioned by it. The publication year is
 * baked into both the file name and a column - we trust the column for
 * partition routing.
 */
object OpenPaymentsGeneralSchema {
  val HeaderResource: String = "schemas/open_payments_general.fileheader.csv"
  val TableName:      String = "open_payments_general"

  lazy val schema: StructType =
    SchemaLoader.withOverrides(
      SchemaLoader.stringStructFromHeader(HeaderResource),
      Map("program_year" -> IntegerType)
    )

  val ExpectedColumnCount: Int = 91
  val PartitionColumn:     String = "program_year"
}
