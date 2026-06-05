package com.hilabs.lakehouse.bronze.schemas

import org.apache.spark.sql.types.StructType

/**
 * Bronze schema for the CMS Doctors-and-Clinicians (DAC) "National
 * Downloadable" file (`DAC_NationalDownloadableFile.csv`).
 *
 * Refresh cadence is weekly (full snapshot), so the bronze writer treats this
 * dataset's `ingest_mode = full_snapshot` and rewrites partitions every drop.
 *
 * Layout (31 cols, all string) - cached under
 * `resources/schemas/dac_national.fileheader.csv`.
 */
object DacNationalSchema {
  val HeaderResource: String = "schemas/dac_national.fileheader.csv"
  val TableName:      String = "dac_national_downloadable"

  lazy val schema: StructType = SchemaLoader.stringStructFromHeader(HeaderResource)
  val ExpectedColumnCount: Int = 31
}
