package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.StructType

/**
 * Bronze schema for the NPPES NPI (`npidata_pfile_*`) monthly full file.
 *
 * Authoritative source: NPPES Data Dissemination file header sidecar shipped
 * by CMS - we cache a copy under `resources/schemas/nppes_npi.fileheader.csv`
 * and rebuild the StructType at runtime so CMS column-set drift is caught at
 * the next deploy rather than silently dropping cells.
 *
 * The current CMS publication has 330 columns. We keep them ALL as `string`
 * in bronze (the silver layer does the typing).
 *
 * Column-naming policy: original CMS names are mixed-case, contain spaces,
 * parens, and underscores. We sanitise to snake_case (see SchemaLoader) and
 * preserve the original via the StructField metadata so consumers can still
 * display the human label.
 */
object NppesNpiSchema {

  /** Classpath path of the header sidecar. */
  val HeaderResource: String = "schemas/nppes_npi.fileheader.csv"

  /** Bronze table name (unqualified). */
  val TableName: String = "nppes_npi_monthly"

  /** Lazily evaluated to avoid Spark dependency for object loading in tests. */
  lazy val schema: StructType = SchemaLoader.stringStructFromHeader(HeaderResource)

  /** Number of business columns expected in the current CMS publication. */
  val ExpectedColumnCount: Int = 330
}
