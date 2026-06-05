package com.hilabs.lakehouse.maintenance

import java.time.{Duration => JDuration, Instant}

import com.hilabs.lakehouse.common.IcebergCatalog

/**
 * Per-layer retention policy.
 *
 * Bronze keeps the rawest data and is also where we expect the most
 * compaction churn, so we keep both a snapshot floor (30) and a time floor
 * (30 days). Silver/Gold are more aggressive because they are easy to
 * re-derive from bronze.
 *
 * Orphan-file cleanup always uses (retention - 14 days) so that any in-flight
 * Spark job that wrote a temp file under `_uncommitted/` has time to either
 * commit or get cleaned up by Iceberg's own commit protocol before the
 * remove_orphan_files cutoff catches it. This is the official Iceberg
 * recommendation.
 */
object RetentionPolicy {

  /** Apps stop calling rewrite_manifests until manifests exceed this count. */
  val RewriteManifestsThreshold: Long = 200L

  /** Buffer between the snapshot cutoff and the orphan-file cutoff. */
  val OrphanGuardrail: JDuration = JDuration.ofDays(14)

  /** Hard minimum - we never let a CLI flag drive retention below this. */
  val MinRetention: JDuration = JDuration.ofDays(1)

  /** Per-namespace retention rule. */
  final case class Policy(retain: JDuration, retainLast: Int)

  /** Documented defaults - bronze keeps more, silver least. */
  val Bronze: Policy = Policy(JDuration.ofDays(30), 30)
  val Silver: Policy = Policy(JDuration.ofDays(7),  10)
  val Gold:   Policy = Policy(JDuration.ofDays(30), 20)

  /** Fallback for any namespace we don't know about (very conservative). */
  val Default: Policy = Policy(JDuration.ofDays(30), 30)

  def forNamespace(ns: String): Policy = ns.toLowerCase match {
    case IcebergCatalog.Namespace.Bronze => Bronze
    case IcebergCatalog.Namespace.Silver => Silver
    case IcebergCatalog.Namespace.Gold   => Gold
    case _                               => Default
  }

  /** retain_last count used by expire_snapshots. */
  def retainLast(ns: String): Int = forNamespace(ns).retainLast

  /**
   * Compute the older_than cutoff for expire_snapshots.
   *
   * We take the *more conservative* of:
   *   - CLI floor (`--older-than`)
   *   - Layer policy retention
   *
   * "More conservative" = larger duration = older timestamp. Then we clamp to
   * `MinRetention` so a misconfigured cron flag can't accidentally wipe
   * snapshots from the last hour.
   */
  def snapshotCutoff(ns: String, cliFloor: JDuration, now: Instant): Instant = {
    val policy   = forNamespace(ns).retain
    val chosen   = if (cliFloor.compareTo(policy) > 0) cliFloor else policy
    val clamped  = if (chosen.compareTo(MinRetention) < 0) MinRetention else chosen
    now.minus(clamped)
  }

  /** Orphan cutoff is always older than the snapshot cutoff. */
  def orphanCutoff(snapshotCutoff: Instant): Instant =
    snapshotCutoff.minus(OrphanGuardrail)
}
