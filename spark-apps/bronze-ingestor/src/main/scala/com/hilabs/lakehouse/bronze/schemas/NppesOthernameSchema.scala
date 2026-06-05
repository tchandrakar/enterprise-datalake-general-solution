package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.StructType

/**
 * Bronze schema for the NPPES "Other Name" sidecar (`othername_pfile_*`).
 *
 * Layout (4 cols, all string):
 *   NPI,
 *   Provider Other Organization Name,
 *   Provider Other Organization Name Type Code,
 *   Created Date
 *
 * Loaded from `resources/schemas/nppes_othername.fileheader.csv` to keep
 * everything header-driven.
 */
object NppesOthernameSchema {
  val HeaderResource: String = "schemas/nppes_othername.fileheader.csv"
  val TableName:      String = "nppes_othername"

  lazy val schema: StructType = SchemaLoader.stringStructFromHeader(HeaderResource)
  val ExpectedColumnCount: Int = 4
}
