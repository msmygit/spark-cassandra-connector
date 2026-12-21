/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.datastax.spark.connector.benchmarks

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The expected results the benchmarks check against, and the inputs they write. No Cassandra needed. */
class BenchmarkDataSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private lazy val spark = SparkSession.builder().master("local[2]").appName(getClass.getSimpleName)
    .config("spark.ui.enabled", "false").getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private val sizes = Seq(1, 99, 100, 101, 2000, 500000)

  "The expected results" should "match the rows of the main table" in {
    for (rows <- sizes) {
      val table = (1 to rows).map(BenchmarkData.kvRow)
      BenchmarkData.nSum(rows) shouldBe table.map(_._3.toLong).sum
      BenchmarkData.distinctN(rows) shouldBe table.map(_._3).distinct.size
    }
    BenchmarkData.kvRow(7) shouldBe ((7, "value-7", 7))
  }

  "The lookup keys" should "be every 10th key of the main table" in {
    BenchmarkData.lookupKeys(500000) should have length 50000
    BenchmarkData.lookupKeys(25).toSeq shouldBe Seq(1, 11, 21)
    for (rows <- sizes) all(BenchmarkData.lookupKeys(rows)) should (be >= 1 and be <= rows)
  }

  "The check" should "return the result when it is the expected one and fail otherwise" in {
    BenchmarkData.check("w", 42, 42) shouldBe 42
    val error = the[IllegalStateException] thrownBy BenchmarkData.check("dfFullScanCount", 41, 42)
    error.getMessage shouldBe "dfFullScanCount returned 41, expected 42"
  }

  "The wide write input" should "have distinct keys and the given partition count in every layout" in {
    val rows = 5000
    for (layout <- BenchmarkData.WideLayouts) {
      val keys = BenchmarkData.wideInput(spark, rows, layout).collect().map(r => (r.getInt(0), r.getInt(1)))
      keys should have length rows
      keys.distinct should have length rows
      keys.map(_._1).distinct.length shouldBe (if (layout == "random_500_keys") 500 else rows)
    }
  }

  it should "be sorted by primary key only in the sorted layout" in {
    def keys(layout: String) =
      BenchmarkData.wideInput(spark, 3000, layout).collect().map(r => (r.getInt(0), r.getInt(1))).toSeq
    keys("sorted") shouldBe keys("sorted").sorted
    keys("random_500_keys") should not be keys("random_500_keys").sorted
  }

  it should "reject an unknown layout" in {
    an[IllegalArgumentException] should be thrownBy BenchmarkData.wideInput(spark, 10, "zigzag")
  }
}
