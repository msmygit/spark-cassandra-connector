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

import com.datastax.spark.connector._
import com.datastax.spark.connector.benchmarks.BenchmarkData.check
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.cassandra.CassandraSourceRelation.DirectJoinSettingParam
import org.apache.spark.sql.cassandra._
import org.apache.spark.sql.functions.{col, sum}
import org.apache.spark.storage.StorageLevel
import org.openjdk.jmh.annotations.Benchmark

/** Reads of the main table: full scans, pushdown, joins, limit, cache and shuffle of Cassandra rows.
  * Every benchmark checks its result (a row count or a checksum) and returns it. */
class ReadBenchmark extends CassandraReadBenchmark {

  private var keys: Array[Int] = _
  private var keyDf: DataFrame = _

  override protected def prepareRead(): Unit = {
    keys = BenchmarkData.lookupKeys(rows)
    keyDf = keyFrame(keys.toSeq)
  }

  @Benchmark
  def rddFullScanCount(): Long =
    check("rddFullScanCount", sc.cassandraTable(keyspace, kvTable).count(), rows)

  /** Reads a column of every row */
  @Benchmark
  def rddFullScanRows(): Long = check("rddFullScanRows",
    sc.cassandraTable(keyspace, kvTable).map(_.getInt("n").toLong).sum().toLong, BenchmarkData.nSum(rows))

  @Benchmark
  def dfFullScanCount(): Long = check("dfFullScanCount", kv.count(), rows)

  @Benchmark
  def dfFullScanAgg(): Long =
    check("dfFullScanAgg", kv.agg(sum("n")).collect().head.getLong(0), BenchmarkData.nSum(rows))

  /** `k IN (5000 keys)`, pushed down to Cassandra */
  @Benchmark
  def dfInPushdown5k(): Long = check("dfInPushdown5k",
    kv.filter(col("k").isin(keys.take(5000).toSeq: _*)).count(), math.min(5000, keys.length).toLong)

  /** Every 10th key joined to the table by a DataFrame direct join */
  @Benchmark
  def dfDirectJoin(): Long = {
    val table = spark.read.cassandraFormat(kvTable, keyspace)
      .option(DirectJoinSettingParam.name, "on").load()
    check("dfDirectJoin", keyDf.join(table, "k").count(), keys.length.toLong)
  }

  @Benchmark
  def rddJoinWithCassandraTable(): Long = check("rddJoinWithCassandraTable",
    sc.parallelize(keys.toSeq, 8).map(Tuple1(_)).joinWithCassandraTable(keyspace, kvTable).count(),
    keys.length.toLong)

  @Benchmark
  def dfLimit100(): Long =
    check("dfLimit100", kv.limit(100).collect().length.toLong, math.min(100, rows).toLong)

  /** Caches the table as `MEMORY_ONLY_SER` and reads it back: shows the effect of `spark.rdd.compress` */
  @Benchmark
  def rddCacheSerBuildAndRead(): Long = {
    val cached = sc.cassandraTable(keyspace, kvTable).persist(StorageLevel.MEMORY_ONLY_SER)
    try {
      cached.count()
      val sumOfN = cached.map(_.getInt("n").toLong).sum().toLong
      check("rddCacheSerBuildAndRead", sumOfN, BenchmarkData.nSum(rows))
    } finally cached.unpersist(blocking = true)
  }

  @Benchmark
  def rddShuffleReduceByKey(): Long = check("rddShuffleReduceByKey",
    sc.cassandraTable(keyspace, kvTable).map(r => (r.getInt("n"), 1L)).reduceByKey(_ + _).count(),
    BenchmarkData.distinctN(rows))

  @Benchmark
  def dfShuffleGroupBy(): Long = check("dfShuffleGroupBy",
    kv.groupBy("n").count().collect().length.toLong, BenchmarkData.distinctN(rows))
}
