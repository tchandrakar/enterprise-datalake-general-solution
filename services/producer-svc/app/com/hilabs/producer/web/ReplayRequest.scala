package com.hilabs.producer.web

import com.hilabs.producer.model.IngestMode
import play.api.libs.json.*

/**
 * Body of `POST /api/v1/replay`. The control-plane-api's IngestionService POSTs this to
 * re-emit a pointer envelope for an object already present in S3.
 *
 * `datasetId` and `s3Path` are required; the rest override the values inferred from the
 * filename embedded in `s3Path`. Field names are snake_case on the wire.
 */
final case class ReplayRequest(
    datasetId: String,
    s3Path: String,
    ingestMode: Option[IngestMode],
    format: Option[String],
    primaryFileInZip: Option[String],
    schemaHintUri: Option[String],
    rowCountHint: Option[Long],
    checksumMd5: Option[String]
)

object ReplayRequest:

  private val S3PathRegex = "^s3a?://[a-z0-9][a-z0-9\\.-]{1,61}[a-z0-9]/.+".r
  private val Md5Regex = "^[a-f0-9]{32}$".r

  given Reads[ReplayRequest] = new Reads[ReplayRequest]:
    def reads(json: JsValue): JsResult[ReplayRequest] =
      val datasetId = (json \ "dataset_id").asOpt[String].map(_.trim).filter(_.nonEmpty)
      val s3Path = (json \ "s3_path").asOpt[String].map(_.trim).filter(_.nonEmpty)
      val ingestMode = (json \ "ingest_mode").asOpt[IngestMode]
      val format = (json \ "format").asOpt[String]
      val primaryFileInZip = (json \ "primary_file_in_zip").asOpt[String]
      val schemaHintUri = (json \ "schema_hint_uri").asOpt[String]
      val rowCountHint = (json \ "row_count_hint").asOpt[Long]
      val checksumMd5 = (json \ "checksum_md5").asOpt[String]

      val errors = scala.collection.mutable.ListBuffer.empty[String]
      if datasetId.isEmpty then errors += "datasetId: must not be blank"
      s3Path match
        case None => errors += "s3Path: must not be blank"
        case Some(p) if S3PathRegex.findFirstIn(p).isEmpty =>
          errors += "s3Path: must be s3://... or s3a://..."
        case _ => ()
      checksumMd5.foreach { md5 =>
        if Md5Regex.findFirstIn(md5).isEmpty then
          errors += "checksumMd5: must be 32 lowercase hex chars"
      }

      if errors.nonEmpty then JsError(errors.map(e => JsPath -> Seq(JsonValidationError(e))).toSeq)
      else
        JsSuccess(
          ReplayRequest(
            datasetId = datasetId.get,
            s3Path = s3Path.get,
            ingestMode = ingestMode,
            format = format,
            primaryFileInZip = primaryFileInZip,
            schemaHintUri = schemaHintUri,
            rowCountHint = rowCountHint,
            checksumMd5 = checksumMd5
          )
        )
