package com.hilabs.lakehouse.maintenance

/**
 * The five housekeeping operations supported by maintenance-job.
 *
 * Each value carries:
 *   - `name`  : canonical CLI name (kebab-case, stable contract for cron)
 *   - `description` : single-line human description used in `--help`
 */
object Operations {

  sealed trait Op {
    /** Canonical kebab-case identifier used by --ops. */
    def name: String

    /** Short description shown in help text and logs. */
    def description: String
  }

  case object Compact extends Op {
    val name        = "compact"
    val description = "rewrite_data_files (binpack, 128MB targets)"
  }

  case object RewriteDeletes extends Op {
    val name        = "rewrite-deletes"
    val description = "rewrite_position_delete_files (MoR tables only)"
  }

  case object Expire extends Op {
    val name        = "expire"
    val description = "expire_snapshots subject to RetentionPolicy"
  }

  case object Orphan extends Op {
    val name        = "orphan"
    val description = "remove_orphan_files (older_than = retention - 14d)"
  }

  case object RewriteManifests extends Op {
    val name        = "rewrite-manifests"
    val description = "rewrite_manifests when manifest count exceeds threshold"
  }

  /** All ops, in a stable order. */
  val all: Seq[Op] = Seq(Compact, RewriteDeletes, Expire, Orphan, RewriteManifests)

  /** Default cron run - the destructive ones are pulled in by Main as needed. */
  val defaults: Seq[Op] = Seq(Compact, Expire, Orphan)

  private val byName: Map[String, Op] =
    all.map(o => o.name -> o).toMap

  /** Parse `--ops` CSV. Empty / whitespace tokens are tolerated. */
  def parseCsv(s: String): Either[String, Seq[Op]] = {
    val tokens = s.split(',').iterator.map(_.trim.toLowerCase).filter(_.nonEmpty).toList
    if (tokens.isEmpty) return Left("--ops requires at least one operation")
    val (good, bad) = tokens.partition(byName.contains)
    if (bad.nonEmpty)
      Left(s"unknown ops: ${bad.mkString(",")}. Choices: ${all.map(_.name).mkString(",")}")
    else
      Right(good.distinct.map(byName))
  }
}
