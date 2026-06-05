package com.hilabs.lakehouse.common

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.{DataFrame, DataFrameReader, SparkSession}
import org.apache.spark.sql.types._

/**
 * Schema-aware CSV reader tuned for the public-domain datasets the lakehouse
 * ingests (NPPES, DAC, Open Payments).
 *
 * Key behaviours:
 *   - quote/escape defaults that work for NPPES (commas inside quoted fields,
 *     embedded backslashes).
 *   - permissive parse with a corrupt-record column so bronze never drops a
 *     row silently.
 *   - optional `schema_hint_uri` consumes a JSON Schema document and converts
 *     it to a Spark StructType so we don't depend on Spark's runtime
 *     inference (slow + brittle for 8M-row NPPES files).
 */
object CsvReader extends StrictLogging {

  /** Default CSV options reused by every dataset. */
  val DefaultOptions: Map[String, String] = Map(
    "header"                  -> "true",
    "quote"                   -> "\"",
    "escape"                  -> "\"",
    "multiLine"               -> "false",
    "ignoreLeadingWhiteSpace" -> "true",
    "ignoreTrailingWhiteSpace"-> "true",
    "mode"                    -> "PERMISSIVE",
    "columnNameOfCorruptRecord" -> "_corrupt_record",
    "nullValue"               -> "",
    "emptyValue"              -> "",
    "dateFormat"              -> "yyyy-MM-dd",
    "timestampFormat"         -> "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]"
  )

  /**
   * Read a CSV from `path` with the given schema. If `schema` is `None`,
   * Spark inference is used (only acceptable for small / one-off reads).
   */
  def read(
    spark:        SparkSession,
    path:         String,
    schema:       Option[StructType]      = None,
    extraOptions: Map[String, String]     = Map.empty
  ): DataFrame = {
    val merged = DefaultOptions ++ extraOptions
    logger.info(s"Reading CSV path=$path schemaProvided=${schema.isDefined} options=${merged.keys.mkString(",")}")
    val r0: DataFrameReader = spark.read.format("csv").options(merged)
    val r1 = schema.fold(r0.option("inferSchema", "true"))(s => r0.schema(s))
    r1.load(path)
  }

  // ---------------------------------------------------------------------------
  // JSON Schema -> Spark StructType converter
  // ---------------------------------------------------------------------------

  /**
   * Convert a JSON Schema (draft 2020-12) loaded as a string into a Spark
   * StructType. Recognises:
   *   - top-level `properties` map -> StructType fields
   *   - top-level `required` array -> nullability
   *   - per-property `type` ("string", "integer", "number", "boolean", "object",
   *     "array") and `format` ("date", "date-time")
   *
   * Anything unrecognised falls back to StringType - bronze never blocks on
   * type ambiguity.
   */
  def jsonSchemaToStruct(jsonSchemaText: String): StructType = {
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    val root   = mapper.readTree(jsonSchemaText)
    val props  = Option(root.get("properties"))
      .getOrElse(throw new IllegalArgumentException("schema lacks top-level 'properties'"))

    val required: Set[String] = {
      val arr = root.get("required")
      if (arr == null || !arr.isArray) Set.empty
      else {
        val it = arr.elements()
        val b  = Set.newBuilder[String]
        while (it.hasNext) b += it.next().asText()
        b.result()
      }
    }

    val fields = scala.collection.mutable.ArrayBuffer.empty[StructField]
    val it     = props.fields()
    while (it.hasNext) {
      val e        = it.next()
      val name     = e.getKey
      val typeNode = e.getValue
      val sparkType = mapJsonType(
        typeNode.path("type").asText("string"),
        Option(typeNode.path("format").asText(null))
      )
      val nullable = !required.contains(name)
      fields += StructField(name, sparkType, nullable = nullable)
    }
    StructType(fields.toArray)
  }

  private def mapJsonType(jsonType: String, format: Option[String]): DataType = {
    (jsonType.toLowerCase, format.map(_.toLowerCase)) match {
      case ("string",  Some("date"))      => DateType
      case ("string",  Some("date-time")) => TimestampType
      case ("string",  _)                 => StringType
      case ("integer", _)                 => LongType
      case ("number",  _)                 => DoubleType
      case ("boolean", _)                 => BooleanType
      case ("object",  _)                 => StringType  // store opaque JSON as text in bronze
      case ("array",   _)                 => StringType
      case (_,         _)                 => StringType
    }
  }
}
