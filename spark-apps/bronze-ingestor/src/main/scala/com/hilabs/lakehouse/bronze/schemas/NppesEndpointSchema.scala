package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.StructType

/**
 * Bronze schema for the NPPES `endpoint_pfile_*` sidecar.
 *
 * Layout (19 cols, all string) - covers FHIR/Direct/MIPS/Other endpoint
 * publication for organisations and individuals.
 *
 * Loaded from `resources/schemas/nppes_endpoint.fileheader.csv`.
 */
object NppesEndpointSchema {
  val HeaderResource: String = "schemas/nppes_endpoint.fileheader.csv"
  val TableName:      String = "nppes_endpoint"

  lazy val schema: StructType = SchemaLoader.stringStructFromHeader(HeaderResource)
  val ExpectedColumnCount: Int = 19
}
