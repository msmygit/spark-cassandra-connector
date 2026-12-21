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

import com.datastax.spark.connector.benchmarks.BenchmarkData.check
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.cassandra.CassandraSourceRelation.{DirectJoinSettingParam,
  RuntimeFilteringEnabledParam}
import org.apache.spark.sql.cassandra._
import org.apache.spark.sql.functions.broadcast
import org.openjdk.jmh.annotations.{Benchmark, Param, Scope, State}

/** Joins on the partition key with a small broadcast side that the direct join does not cover, where runtime
  * filtering (`spark.cassandra.sql.runtimeFiltering.enabled`, off by default) lets Spark prune the Cassandra
  * scan. The `runtimeFiltering` parameter runs every join with it off and on. */
@State(Scope.Benchmark)
class RuntimeFilteringBenchmark extends CassandraBenchmark {

  @Param(Array("false", "true"))
  var runtimeFiltering: String = _

  /** Keys on the broadcast side */
  @Param(Array("100", "5000", "50000"))
  var keyCount: Int = _

  private var joinKeys: DataFrame = _
  private var expected: Long = _

  override protected def sessionConf: Map[String, String] =
    Map(RuntimeFilteringEnabledParam.name -> runtimeFiltering)

  override protected def prepare(): Unit = {
    ensureKvTable()
    val keys = BenchmarkData.lookupKeys(rows).take(keyCount)
    joinKeys = keyFrame(keys.toSeq)
    expected = keys.length.toLong
  }

  /** `k IN (SELECT k FROM keys)`: a semi join, never a direct join */
  @Benchmark
  def semiJoin(): Long = check("semiJoin", kv.join(joinKeys, Seq("k"), "left_semi").count(), expected)

  /** An inner join with the direct join turned off */
  @Benchmark
  def broadcastJoinWithoutDirectJoin(): Long = {
    val table = spark.read.cassandraFormat(kvTable, keyspace)
      .option(DirectJoinSettingParam.name, "off").load()
    check("broadcastJoinWithoutDirectJoin", table.join(broadcast(joinKeys), "k").count(), expected)
  }
}
