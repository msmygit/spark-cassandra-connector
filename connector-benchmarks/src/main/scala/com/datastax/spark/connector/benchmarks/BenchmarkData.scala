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

import org.apache.spark.sql.functions.rand
import org.apache.spark.sql.{DataFrame, SparkSession}

/** The data the benchmarks write and read, and the results the workloads must return.
  *
  * The main table `kv_<rows>` holds `k = 1..rows`, `v = "value-<k>"` and `n = k % 100`. */
object BenchmarkData {

  /** The values of the main table, as written by the benchmarks */
  def kvRow(k: Int): (Int, String, Int) = (k, s"value-$k", k % 100)

  /** `sum(n)` over the main table */
  def nSum(rows: Int): Long = (1 to rows).iterator.map(k => (k % 100).toLong).sum

  /** The number of distinct `n` values in the main table */
  def distinctN(rows: Int): Long = math.min(rows, 100).toLong

  /** The keys the lookups and joins use: every 10th key of the main table (50k of the default 500k rows) */
  def lookupKeys(rows: Int): Array[Int] = (1 to rows by 10).toArray

  /** The layouts of the wide (clustered) write input */
  val WideLayouts: Seq[String] = Seq("random_25k_keys", "random_500_keys", "sorted")

  /** `rows` rows for a table `(p int, c int, v text, PRIMARY KEY (p, c))` with `partitions` partition keys;
    * every `(p, c)` is distinct */
  def wideRows(spark: SparkSession, rows: Int, partitions: Int): DataFrame = spark.range(rows)
    .selectExpr(
      s"cast(id % $partitions as int) as p", s"cast(id div $partitions as int) as c", "concat('w', id) as v")

  /** The wide write input in the given layout: random order over 25k or 500 partition keys, or sorted by
    * key */
  def wideInput(spark: SparkSession, rows: Int, layout: String): DataFrame = layout match {
    case "random_25k_keys" => wideRows(spark, rows, 25000).orderBy(rand(1))
    case "random_500_keys" => wideRows(spark, rows, 500).orderBy(rand(2))
    case "sorted" => wideRows(spark, rows, 25000).orderBy("p", "c")
    case other => throw new IllegalArgumentException(
      s"Unknown wide write layout '$other', expected one of ${WideLayouts.mkString(", ")}")
  }

  /** Returns `actual`, or fails the benchmark if it is not `expected`: a setting under test must never trade
    * correctness for speed. JMH reports the exception as a failed benchmark. */
  def check(workload: String, actual: Long, expected: Long): Long = {
    if (actual != expected) {
      throw new IllegalStateException(s"$workload returned $actual, expected $expected")
    }
    actual
  }
}
