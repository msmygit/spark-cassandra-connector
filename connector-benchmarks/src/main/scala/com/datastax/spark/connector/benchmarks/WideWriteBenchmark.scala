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

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.cassandra.CassandraSourceRelation.WriteClusteringParam
import org.apache.spark.sql.cassandra._
import org.openjdk.jmh.annotations.{Benchmark, Param}
import org.openjdk.jmh.infra.BenchmarkParams

/** DataFrame writes of `rows` rows to a table with a clustering column, in three input layouts (see
  * [[BenchmarkData.wideInput]]), with write clustering (`spark.cassandra.sql.writeClustering`) off and on.
  * The input is prepared and cached before the trial, so only the write is measured. Every iteration writes
  * into an empty table, and the number of rows written is checked after it. */
class WideWriteBenchmark extends CassandraWriteBenchmark {

  @Param(Array("off", "on"))
  var writeClustering: String = _

  @Param(Array("random_25k_keys", "random_500_keys", "sorted"))
  var layout: String = _

  private val table = "wide"
  private var input: DataFrame = _

  override protected def sessionConf: Map[String, String] = Map(WriteClusteringParam.name -> writeClustering)

  override protected def tables: Seq[String] = Seq(table)

  override protected def schema: String = "p int, c int, v text, PRIMARY KEY (p, c)"

  override protected def tableOf(params: BenchmarkParams): String = table

  override protected def prepareInput(): Unit = {
    input = BenchmarkData.wideInput(spark, rows, layout).cache()
    BenchmarkData.check(s"$layout input", input.count(), rows)
  }

  override protected def cleanUp(): Unit = if (input != null) input.unpersist(blocking = true)

  @Benchmark
  def write(): Unit = input.write.cassandraFormat(table, keyspace).mode("append").save()
}
