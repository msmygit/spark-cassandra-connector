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

import java.util.concurrent.TimeUnit

import com.datastax.spark.connector._
import com.datastax.spark.connector.cql.CassandraConnector
import org.apache.spark.sql.cassandra._
import org.apache.spark.sql.SparkSession
import org.apache.spark.{SparkConf, SparkContext}
import org.openjdk.jmh.annotations._

import scala.util.control.NonFatal

/** Base of the connector benchmarks: one Spark session and one Cassandra keyspace per JMH trial (one fork for
  * one combination of `@Param` values).
  *
  * Spark settings come from `-Dspark.*` system properties, which `SparkConf` reads, so the Cassandra node is
  * set with e.g. `-jvmArgsAppend -Dspark.cassandra.connection.host=10.0.0.5`. The defaults are a local Spark
  * with 4 threads (`spark.master`, `local[4]`) and a Cassandra node on 127.0.0.1. `-Dbench.keyspace` changes
  * the keyspace (`connector_benchmarks`).
  *
  * Spark jobs take milliseconds to seconds and are not repeatable at the nanosecond level, so every
  * invocation is measured on its own (`SingleShotTime`). The defaults (3 warm-up and 5 measured iterations,
  * 1 fork) can be changed with JMH's `-wi`, `-i` and `-f` options. */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.SingleShotTime))
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@Fork(1)
abstract class CassandraBenchmark {

  /** Rows of the main table (`-p rows=...`) */
  @Param(Array("500000"))
  var rows: Int = _

  protected var spark: SparkSession = _
  protected var connector: CassandraConnector = _

  protected def sc: SparkContext = spark.sparkContext

  protected val keyspace: String = sys.props.getOrElse("bench.keyspace", "connector_benchmarks")

  /** Session settings of the benchmark, usually from its `@Param` fields; set before [[prepare]] */
  protected def sessionConf: Map[String, String] = Map.empty

  /** Creates the tables and inputs of the benchmark; not measured */
  protected def prepare(): Unit

  /** Releases what [[prepare]] created; not measured */
  protected def cleanUp(): Unit = ()

  @Setup(Level.Trial)
  final def setUpTrial(): Unit = {
    require(rows > 0, "rows must be positive")

    val conf = new SparkConf(true) // every -Dspark.* system property
      .setIfMissing("spark.master", "local[4]")
      .setIfMissing("spark.app.name", getClass.getSimpleName)
      .setIfMissing("spark.ui.enabled", "false")
      .setIfMissing("spark.cassandra.connection.host", "127.0.0.1")
      .setIfMissing("spark.sql.extensions", classOf[CassandraSparkExtensions].getName)
    spark = SparkSession.builder().config(conf).getOrCreate()
    try {
      sessionConf.foreach { case (key, value) => spark.conf.set(key, value) }
      connector = CassandraConnector(sc.getConf)
      execute(s"CREATE KEYSPACE IF NOT EXISTS $keyspace " +
        "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
      prepare()
    } catch {
      case NonFatal(e) =>
        // do not leave Spark running if preparation fails in a non-forked trial
        try tearDownTrial() catch {
          case NonFatal(cleanupError) => e.addSuppressed(cleanupError)
        }
        throw e
    }
  }

  @TearDown(Level.Trial)
  final def tearDownTrial(): Unit = {
    if (spark != null) {
      try cleanUp() finally {
        try spark.stop() finally {
          spark = null
          connector = null
        }
      }
    }
  }

  protected def execute(cql: String): Unit = connector.withSessionDo(_.execute(cql))

  /** Rows of a table, counted by Spark (a CQL `count(*)` over many rows can time out) */
  protected def countRows(table: String): Long = sc.cassandraTable(keyspace, table).count()
}
