package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.StructType

/**
 * Bronze schema for the NPPES practice-location (`pl_pfile_*`) sidecar.
 *
 * Layout (10 cols, all string):
 *   NPI, Address Line 1, Address Line 2, City, State, Postal Code,
 *   Country Code, Telephone, Telephone Extension, Fax Number
 *
 * Loaded from `resources/schemas/nppes_practice_location.fileheader.csv`.
 */
object NppesPracticeLocationSchema {
  val HeaderResource: String = "schemas/nppes_practice_location.fileheader.csv"
  val TableName:      String = "nppes_practice_location"

  lazy val schema: StructType = SchemaLoader.stringStructFromHeader(HeaderResource)
  val ExpectedColumnCount: Int = 10
}
