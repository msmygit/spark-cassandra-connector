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

/** Benchmark over the shared key-value read dataset. */
abstract class CassandraReadBenchmark extends CassandraBenchmark {

  /** Prepares any additional inputs after the main table has been loaded. */
  protected def prepareRead(): Unit

  final override protected def prepare(): Unit = {
    ensureKvTable()
    prepareRead()
  }

  /** The main table, see [[BenchmarkData]] */
  protected def kvTable: String = s"kv_$rows"

  protected def kv: DataFrame = spark.read.cassandraFormat(kvTable, keyspace).load()

  /** Writes the main table unless an earlier trial already did: every trial runs in a new JVM, and writing
    * 500k rows each time would take longer than most benchmarks. The `loaded` table records complete
    * loads. */
  private def ensureKvTable(): Unit = {
    execute(s"CREATE TABLE IF NOT EXISTS $keyspace.loaded (name text PRIMARY KEY, rows int)")
    val loaded = connector.withSessionDo { session =>
      val row = session.execute(s"SELECT rows FROM $keyspace.loaded WHERE name = '$kvTable'").one()
      Option(row).map(_.getInt(0))
    }
    if (!loaded.contains(rows)) {
      execute(s"DROP TABLE IF EXISTS $keyspace.$kvTable")
      execute(s"CREATE TABLE $keyspace.$kvTable (k int PRIMARY KEY, v text, n int)")
      sc.parallelize(1 to rows, 8).map(BenchmarkData.kvRow)
        .saveToCassandra(keyspace, kvTable, SomeColumns("k", "v", "n"))
      BenchmarkData.check(s"loading $kvTable", countRows(kvTable), rows)
      execute(s"INSERT INTO $keyspace.loaded (name, rows) VALUES ('$kvTable', $rows)")
    }
  }

  /** A DataFrame of the given join keys, small enough for Spark to broadcast */
  protected def keyFrame(keys: Seq[Int]): DataFrame = spark.createDataFrame(keys.map(Tuple1(_))).toDF("k")
}
