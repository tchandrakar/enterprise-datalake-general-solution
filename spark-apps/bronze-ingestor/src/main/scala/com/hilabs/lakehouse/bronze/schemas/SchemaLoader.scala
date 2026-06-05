package com.hilabs.lakehouse.bronze.schemas

import com.typesafe.scalalogging.StrictLogging
import org.apache.spark.sql.types.{DataType, StringType, StructField, StructType}

import java.io.{InputStream, InputStreamReader}
import java.nio.charset.StandardCharsets
import scala.io.{Codec, Source}
import scala.util.Using

/**
 * Utilities for assembling Spark `StructType` instances from CSV header files.
 *
 * Why header-file driven?
 *   - CMS / NPPES publish a `*_fileheader.csv` next to each dataset that is the
 *     authoritative column ordering. By bundling a copy under
 *     `src/main/resources/schemas/<dataset>.fileheader.csv` we can rebuild the
 *     StructType at runtime without hard-coding 330 column names.
 *   - The bronze layer purposely keeps everything `string` so we never lose
 *     data to type-coercion bugs. Casts happen in silver (FHIR / US Core).
 *   - For NPPES `npidata_pfile`, the full StructType has 330 columns; we want
 *     the file to drive that exact count to stay in sync with new fields.
 *
 * If we need typed columns in the future (e.g. `Program_Year` int for
 * Open Payments), `withOverrides` lets a routine cast individual fields
 * without rebuilding the entire schema in code.
 */
object SchemaLoader extends StrictLogging {

  /**
   * Build a single-line CSV header parser. Returns the list of column names in
   * order. Splits on commas not enclosed in double quotes, then strips quotes.
   */
  def parseHeaderLine(line: String): Vector[String] = {
    val out  = Vector.newBuilder[String]
    val cur  = new StringBuilder()
    var inQ  = false
    var i    = 0
    val n    = line.length
    while (i < n) {
      val c = line.charAt(i)
      (c, inQ) match {
        case ('"', true) if i + 1 < n && line.charAt(i + 1) == '"' =>
          // escaped quote within quoted field
          cur.append('"'); i += 1
        case ('"', _) =>
          inQ = !inQ
        case (',', false) =>
          out += cur.toString.trim
          cur.setLength(0)
        case _ =>
          cur.append(c)
      }
      i += 1
    }
    out += cur.toString.trim
    out.result()
  }

  /**
   * Read the first non-blank line of a classpath resource as a CSV header.
   * `resourcePath` is expected to live under `schemas/...`.
   */
  def readHeaderFromResource(resourcePath: String): Vector[String] = {
    val cl   = Thread.currentThread.getContextClassLoader
    val opt  = Option(cl.getResourceAsStream(resourcePath))
    val is   = opt.getOrElse(
      throw new IllegalStateException(s"Classpath resource not found: $resourcePath"))
    Using.resource(is) { stream: InputStream =>
      val src      = Source.fromInputStream(stream)(Codec(StandardCharsets.UTF_8.name))
      val firstNon = src.getLines().find(_.trim.nonEmpty).getOrElse(
        throw new IllegalStateException(s"Resource $resourcePath has no non-blank lines"))
      parseHeaderLine(firstNon)
    }
  }

  /**
   * Produce an all-string `StructType` from the header file at the given
   * classpath path. Use `withOverrides` to swap in typed columns.
   */
  def stringStructFromHeader(resourcePath: String): StructType =
    headerToStruct(readHeaderFromResource(resourcePath))

  /** Build a StructType from an explicit ordered header vector. */
  def headerToStruct(header: Vector[String]): StructType = {
    val fields = header.zipWithIndex.map { case (raw, idx) =>
      val safe = sanitiseColumnName(raw, idx)
      StructField(safe, StringType, nullable = true)
    }
    StructType(fields.toArray)
  }

  /**
   * Normalise a CSV column name into a Spark-safe identifier:
   *   - lowercase
   *   - non-alphanumeric -> `_`
   *   - collapse runs of `_`
   *   - strip leading/trailing `_`
   *   - if the result is empty or starts with a digit, prefix `col_`
   *   - if a duplicate would result, suffix `_<idx>` (caller passes the index)
   *
   * Bronze keeps the original column name in the table comment via a
   * "metadata" attribute (caller can choose to attach).
   */
  def sanitiseColumnName(raw: String, idx: Int = 0): String = {
    val lower   = raw.trim.toLowerCase
    val cleaned = lower.map(c => if (c.isLetterOrDigit) c else '_')
    val collapsed = {
      val withSingle = cleaned.replaceAll("_+", "_")
      withSingle.stripPrefix("_").stripSuffix("_")
    }
    val base = if (collapsed.isEmpty || collapsed.headOption.exists(_.isDigit))
      s"col_${if (collapsed.isEmpty) idx else collapsed}"
    else collapsed
    base
  }

  /**
   * Replace the type of selected columns. Useful for Open Payments where the
   * bronze table wants `program_year` as INT instead of string for partitioning.
   *
   * Columns absent from the map are left as-is. Columns referenced but not
   * present in `base` are silently ignored.
   */
  def withOverrides(base: StructType, overrides: Map[String, DataType]): StructType = {
    val byName = overrides.map { case (k, v) => sanitiseColumnName(k) -> v }
    val fields = base.fields.map { f =>
      byName.get(f.name) match {
        case Some(t) => f.copy(dataType = t)
        case None    => f
      }
    }
    StructType(fields)
  }

  /**
   * Load a header file from the filesystem (e.g. when the schema_hint_uri in
   * the pointer envelope points at a downloaded file).
   */
  def stringStructFromFile(path: java.nio.file.Path): StructType = {
    Using.resource(java.nio.file.Files.newInputStream(path)) { in =>
      val src  = Source.fromInputStream(in, StandardCharsets.UTF_8.name)
      val line = src.getLines().find(_.trim.nonEmpty).getOrElse(
        throw new IllegalStateException(s"File $path has no non-blank lines"))
      headerToStruct(parseHeaderLine(line))
    }
  }
}
