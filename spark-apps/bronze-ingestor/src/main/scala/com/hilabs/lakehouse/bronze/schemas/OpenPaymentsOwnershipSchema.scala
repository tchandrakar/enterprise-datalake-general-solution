package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.{IntegerType, StructField, StringType, StructType}

/**
 * Placeholder bronze schema for the CMS Open Payments Ownership file
 * (`OP_DTL_OWNRSHP_*`). Same approach as `OpenPaymentsResearchSchema` -
 * driven by a sidecar `.fileheader.csv` resource when present, fallback to a
 * minimal stub otherwise.
 */
object OpenPaymentsOwnershipSchema {
  val HeaderResource: String = "schemas/open_payments_ownership.fileheader.csv"
  val TableName:      String = "open_payments_ownership"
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
