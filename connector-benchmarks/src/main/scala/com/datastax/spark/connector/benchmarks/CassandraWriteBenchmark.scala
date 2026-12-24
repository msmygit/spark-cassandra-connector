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

import org.openjdk.jmh.annotations.{Level, Setup, TearDown}
import org.openjdk.jmh.infra.BenchmarkParams

/** Creates the destination tables and prepares write inputs once per trial.
  * Each iteration truncates and verifies only the table used by the current benchmark. */
abstract class CassandraWriteBenchmark extends CassandraBenchmark {

  protected def tables: Seq[String]

  protected def schema: String

  protected def tableOf(params: BenchmarkParams): String

  protected def prepareInput(): Unit

  final override protected def prepare(): Unit = {
    for (table <- tables) {
      execute(s"CREATE TABLE IF NOT EXISTS $keyspace.$table ($schema)")
    }
    prepareInput()
  }

  @Setup(Level.Iteration)
  final def truncate(params: BenchmarkParams): Unit =
    execute(s"TRUNCATE $keyspace.${tableOf(params)}")

  @TearDown(Level.Iteration)
  final def verify(params: BenchmarkParams): Unit = {
    val table = tableOf(params)
    BenchmarkData.check(s"rows written to $table", countRows(table), rows)
  }
}
