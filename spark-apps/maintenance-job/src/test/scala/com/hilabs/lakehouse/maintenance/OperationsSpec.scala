package com.hilabs.lakehouse.maintenance

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class OperationsSpec extends AnyFunSuite with Matchers {

  test("parseCsv returns defaults for the canonical list") {
    val r = Operations.parseCsv("compact,expire,orphan")
    r.toOption.get.map(_.name) shouldBe Seq("compact", "expire", "orphan")
  }

  test("parseCsv is whitespace and case tolerant") {
    val r = Operations.parseCsv(" Compact , EXPIRE , orphan ")
    r.toOption.get should contain theSameElementsAs Seq(
      Operations.Compact, Operations.Expire, Operations.Orphan
    )
  }

  test("parseCsv deduplicates while preserving order") {
    val r = Operations.parseCsv("compact,compact,expire").toOption.get
    r.map(_.name) shouldBe Seq("compact", "expire")
  }

  test("parseCsv rejects an empty string") {
    Operations.parseCsv("").isLeft shouldBe true
  }

  test("parseCsv rejects unknown op names") {
    val Left(msg) = Operations.parseCsv("compact,nope"): @unchecked
    msg should include ("nope")
  }

  test("defaults are compact,expire,orphan") {
    Operations.defaults.map(_.name) shouldBe Seq("compact", "expire", "orphan")
  }
}
