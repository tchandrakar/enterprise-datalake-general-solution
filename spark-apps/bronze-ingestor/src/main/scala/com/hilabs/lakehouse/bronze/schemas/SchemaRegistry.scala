package com.hilabs.lakehouse.bronze.schemas

import com.hilabs.lakehouse.common.DatasetId
import org.apache.spark.sql.types.StructType

/**
 * Single source of truth mapping every supported `DatasetId` -> the
 * `StructType` used to project the bronze table.
 *
 * Adding a dataset:
 *   1. Add a sidecar `<name>.fileheader.csv` under `src/main/resources/schemas/`
 *   2. Add an entry to `byDataset` below
 *   3. Wire the routine in `BronzeWriter`
 *
 * Keeping the wiring here means routines never re-discover their own schema.
 */
object SchemaRegistry {

  final case class BronzeSchemaSpec(
    tableName:    String,
    schema:       StructType,
    partitionCol: Option[String]
  )

  /** Resolve the bronze spec for a `DatasetId`. None when unmapped. */
  def specFor(dataset: DatasetId): Option[BronzeSchemaSpec] = dataset match {
    case DatasetId.NppesNpiMonthly =>
      Some(BronzeSchemaSpec(NppesNpiSchema.TableName, NppesNpiSchema.schema, None))
    case DatasetId.NppesOthername =>
      Some(BronzeSchemaSpec(NppesOthernameSchema.TableName, NppesOthernameSchema.schema, None))
    case DatasetId.NppesPracticeLocation =>
      Some(BronzeSchemaSpec(NppesPracticeLocationSchema.TableName,
        NppesPracticeLocationSchema.schema, None))
    case DatasetId.NppesEndpoint =>
      Some(BronzeSchemaSpec(NppesEndpointSchema.TableName, NppesEndpointSchema.schema, None))
    case DatasetId.DacNationalDownloadable =>
      Some(BronzeSchemaSpec(DacNationalSchema.TableName, DacNationalSchema.schema, None))
    case DatasetId.OpenPaymentsGeneral =>
      Some(BronzeSchemaSpec(OpenPaymentsGeneralSchema.TableName,
        OpenPaymentsGeneralSchema.schema, Some(OpenPaymentsGeneralSchema.PartitionColumn)))
    case DatasetId.OpenPaymentsResearch =>
      Some(BronzeSchemaSpec(OpenPaymentsResearchSchema.TableName,
        OpenPaymentsResearchSchema.schema, Some(OpenPaymentsResearchSchema.PartitionColumn)))
    case DatasetId.OpenPaymentsOwnership =>
      Some(BronzeSchemaSpec(OpenPaymentsOwnershipSchema.TableName,
        OpenPaymentsOwnershipSchema.schema, Some(OpenPaymentsOwnershipSchema.PartitionColumn)))
  }

  /**
   * Convenience: schema only. Throws when the dataset is unmapped - useful from
   * test fixtures where unmapped datasets are bugs.
   */
  def schemaFor(dataset: DatasetId): StructType =
    specFor(dataset).map(_.schema).getOrElse(
      throw new IllegalStateException(s"No bronze schema registered for $dataset"))
}
