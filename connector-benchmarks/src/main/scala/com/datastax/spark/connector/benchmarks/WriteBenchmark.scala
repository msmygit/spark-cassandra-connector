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
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.cassandra._
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.infra.BenchmarkParams

/** Writes of `rows` rows to a table without clustering columns, with `saveToCassandra` and the DataFrame
  * writer. Every iteration writes into an empty table, and the number of rows written is checked after it. */
class WriteBenchmark extends CassandraWriteBenchmark {

  private val rddTable = "write_rdd"
  private val dfTable = "write_df"
  private var dfInput: DataFrame = _

  override protected def tables: Seq[String] = Seq(rddTable, dfTable)

  override protected def schema: String = "k int PRIMARY KEY, v text, n int"

  override protected def prepareInput(): Unit = {
    dfInput = spark.range(1, rows + 1L)
      .selectExpr("cast(id as int) as k", "concat('value-', id) as v", "cast(id % 100 as int) as n")
  }

  override protected def tableOf(params: BenchmarkParams): String =
    if (params.getBenchmark.endsWith(".rddWrite")) rddTable else dfTable

  @Benchmark
  def rddWrite(): Unit =
    sc.parallelize(1 to rows, 8).map(BenchmarkData.kvRow)
      .saveToCassandra(keyspace, rddTable, SomeColumns("k", "v", "n"))

  @Benchmark
  def dfWrite(): Unit = dfInput.write.cassandraFormat(dfTable, keyspace).mode("append").save()
}
