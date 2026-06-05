package com.hilabs.lakehouse.maintenance

import java.time.{Duration => JDuration, Instant}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class MainSpec extends AnyFunSuite with Matchers {

  test("parseArgs accepts the cron's canonical invocation") {
    val r = Main.parseArgs(List("--ops", "compact,expire,orphan", "--tables", ".*", "--older-than", "7d"))
    val a = r.toOption.get
    a.ops.map(_.name) shouldBe Seq("compact", "expire", "orphan")
    a.tableRx         shouldBe ".*"
    a.olderThan       shouldBe JDuration.ofDays(7)
    a.dryRun          shouldBe false
  }

  test("parseArgs defaults fill in for missing flags") {
    val a = Main.parseArgs(Nil).toOption.get
    a.ops shouldBe Operations.defaults
    a.tableRx shouldBe ".*"
    a.olderThan shouldBe JDuration.ofDays(7)
  }

  test("parseArgs flips dry-run") {
    val a = Main.parseArgs(List("--dry-run")).toOption.get
    a.dryRun shouldBe true
  }

  test("parseArgs surfaces unknown flags") {
    Main.parseArgs(List("--banana")).isLeft shouldBe true
  }

  test("parseDuration handles short forms and ISO-8601") {
    Main.parseDuration("7d").toOption.get  shouldBe JDuration.ofDays(7)
    Main.parseDuration("24h").toOption.get shouldBe JDuration.ofHours(24)
    Main.parseDuration("30m").toOption.get shouldBe JDuration.ofMinutes(30)
    Main.parseDuration("PT72H").toOption.get shouldBe JDuration.ofHours(72)
  }

  test("parseDuration rejects garbage") {
    Main.parseDuration("abc").isLeft  shouldBe true
    Main.parseDuration("").isLeft     shouldBe true
  }

  test("Calls.expireSnapshots renders a TIMESTAMP literal and retain_last") {
    val sql = Main.Calls.expireSnapshots("lakehouse.bronze.x", Instant.parse("2026-06-01T00:00:00Z"), 5)
    sql should include ("CALL lakehouse.system.expire_snapshots")
    sql should include ("TIMESTAMP '2026-06-01T00:00:00Z'")
    sql should include ("retain_last => 5")
  }

  test("Calls.rewriteDataFiles uses 128 MB binpack target") {
    val sql = Main.Calls.rewriteDataFiles("lakehouse.silver.y")
    sql should include ("rewrite_data_files")
    sql should include ("target-file-size-bytes")
    sql should include ("134217728")
  }
}
