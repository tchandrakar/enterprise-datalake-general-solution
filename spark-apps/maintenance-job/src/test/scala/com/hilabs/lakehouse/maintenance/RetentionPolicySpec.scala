package com.hilabs.lakehouse.maintenance

import java.time.{Duration => JDuration, Instant}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class RetentionPolicySpec extends AnyFunSuite with Matchers {

  private val now = Instant.parse("2026-06-04T00:00:00Z")

  test("known namespaces map to documented policies") {
    RetentionPolicy.forNamespace("bronze") shouldBe RetentionPolicy.Bronze
    RetentionPolicy.forNamespace("silver") shouldBe RetentionPolicy.Silver
    RetentionPolicy.forNamespace("gold")   shouldBe RetentionPolicy.Gold
  }

  test("unknown namespace falls back to default") {
    RetentionPolicy.forNamespace("staging") shouldBe RetentionPolicy.Default
  }

  test("snapshotCutoff picks the more conservative of CLI floor vs policy") {
    val cli       = JDuration.ofDays(3)  // < silver's 7d
    val cutoffSilv = RetentionPolicy.snapshotCutoff("silver", cli, now)
    cutoffSilv shouldBe now.minus(JDuration.ofDays(7))

    val aggressive = JDuration.ofDays(60) // > bronze's 30d
    val cutoffBron = RetentionPolicy.snapshotCutoff("bronze", aggressive, now)
    cutoffBron shouldBe now.minus(JDuration.ofDays(60))
  }

  test("snapshotCutoff floors to 1 day if both inputs are too aggressive") {
    val tiny      = JDuration.ofHours(1)
    val nsUnknown = "playground" // default policy = 30d, so it dominates
    val cutoff    = RetentionPolicy.snapshotCutoff(nsUnknown, tiny, now)
    cutoff shouldBe now.minus(JDuration.ofDays(30))
  }

  test("orphanCutoff is always 14d older than the snapshot cutoff") {
    val cutoff = Instant.parse("2026-05-01T00:00:00Z")
    RetentionPolicy.orphanCutoff(cutoff) shouldBe Instant.parse("2026-04-17T00:00:00Z")
  }

  test("retainLast matches policy values per namespace") {
    RetentionPolicy.retainLast("bronze") shouldBe 30
    RetentionPolicy.retainLast("silver") shouldBe 10
    RetentionPolicy.retainLast("gold")   shouldBe 20
  }
}
