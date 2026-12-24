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

import com.datastax.spark.connector.SparkCassandraITFlatSpecBase
import com.datastax.spark.connector.cluster.{DefaultCluster, SeparateJVM}
import org.openjdk.jmh.results.RunResult
import org.openjdk.jmh.runner.format.OutputFormatFactory
import org.openjdk.jmh.runner.options.{OptionsBuilder, VerboseMode}
import org.openjdk.jmh.runner.{BenchmarkList, Runner, RunnerException}

import scala.jdk.CollectionConverters._

/** Runs every JMH benchmark of connector-benchmarks through the JMH runner with tiny data against the
  * test cluster, exercising the iteration fixtures repeatedly. Timings are not looked at.
  *
  * SeparateJVM: the benchmarks create and stop their own Spark sessions, which must not touch the shared
  * session of other suites. JMH runs in this JVM (no fork), so the connection settings are system
  * properties. */
class JmhBenchmarksSmokeSpec extends SparkCassandraITFlatSpecBase with DefaultCluster with SeparateJVM {

  private val BenchmarkPackage = "com.datastax.spark.connector.benchmarks"

  /** Every benchmark method with the parameters it must run with, by default */
  private val expectedBenchmarks: Map[String, Int] = Map(
    "ReadBenchmark" -> Seq("dfDirectJoin", "dfFullScanAgg", "dfFullScanCount", "dfInPushdown5k", "dfLimit100",
      "dfShuffleGroupBy", "rddCacheSerBuildAndRead", "rddFullScanCount", "rddFullScanRows",
      "rddJoinWithCassandraTable", "rddShuffleReduceByKey").map(_ -> 1),
    "RuntimeFilteringBenchmark" -> Seq("semiJoin" -> 2, "broadcastJoinWithoutDirectJoin" -> 2), // off, on
    "WriteBenchmark" -> Seq("rddWrite" -> 1, "dfWrite" -> 1),
    "WideWriteBenchmark" -> Seq("write" -> 6) // 2 settings x 3 layouts
  ).flatMap { case (cls, methods) =>
    methods.map { case (method, trials) => s"$BenchmarkPackage.$cls.$method" -> trials }
  }

  private def connectionProperties: Map[String, String] =
    defaultConf.getAll.toMap.filter { case (key, _) => key.startsWith("spark.cassandra.") } ++
      Map("spark.master" -> "local[2]", "bench.keyspace" -> ks)

  private def withSystemProperties[T](props: Map[String, String])(f: => T): T = {
    val previous = props.keys.map(k => k -> sys.props.get(k)).toMap
    props.foreach { case (k, v) => sys.props(k) = v }
    try f finally previous.foreach {
      case (k, Some(v)) => sys.props(k) = v
      case (k, None) => sys.props -= k
    }
  }

  /** The messages of `e`, its causes and what they suppressed: JMH wraps a benchmark's exception (e.g. a
    * failed result check) in a RunnerException, whose own message only says that a benchmark failed. */
  private def messages(e: Throwable): Seq[String] =
    if (e == null) Seq.empty
    else (s"${e.getClass.getSimpleName}: ${e.getMessage}" +: e.getSuppressed.toSeq.flatMap(messages)) ++
      messages(e.getCause)

  "The JMH benchmark list" should "contain every benchmark" in {
    val silent = OutputFormatFactory.createFormatInstance(System.out, VerboseMode.SILENT)
    val listed = BenchmarkList.defaultList().getAll(silent, Seq.empty[String].asJava).asScala
      .map(_.getUsername).toSet
    listed shouldBe expectedBenchmarks.keySet
  }

  "Every JMH benchmark" should "run multiple iterations and return the results it checks" in {
    val options = new OptionsBuilder()
      .include(s"$BenchmarkPackage\\..*")
      .forks(0) // in this JVM, against the test cluster
      .warmupIterations(1)
      .measurementIterations(2)
      .param("rows", "2000")
      .param("keyCount", "100")
      .shouldFailOnError(true) // a failed result check fails the run
      .verbosity(VerboseMode.SILENT)
      .build()

    val results: Seq[RunResult] = withSystemProperties(connectionProperties) {
      try new Runner(options).run().asScala.toSeq catch {
        case e: RunnerException => fail(messages(e).distinct.mkString("A benchmark failed:\n", "\n", ""), e)
      }
    }

    val trials = results.groupBy(_.getParams.getBenchmark).view.mapValues(_.size).toMap
    trials shouldBe expectedBenchmarks
    all(results.map(_.getPrimaryResult.getSampleCount)) shouldBe 2L
  }
}
