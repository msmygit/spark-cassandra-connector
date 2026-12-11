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

// Connector benchmark, run inside spark-shell by run-benchmark.sh (see README.md).
// Every result line starts with "BENCH:" so summarize.sh can collect it.

import java.lang.management.ManagementFactory

import scala.jdk.CollectionConverters._

import com.datastax.spark.connector._
import com.datastax.spark.connector.cql.CassandraConnector
import org.apache.spark.sql.cassandra._
import org.apache.spark.sql.functions.{broadcast, sum}
import org.apache.spark.storage.StorageLevel

val benchTag = sys.env.getOrElse("BENCH_TAG", "local").replaceAll("[^A-Za-z0-9_]", "_")
val rows = sys.env.getOrElse("BENCH_ROWS", "500000").toInt
val runs = sys.env.getOrElse("BENCH_RUNS", "5").toInt
val ks = s"bench_$benchTag"

println(s"BENCH-INFO: tag=$benchTag rows=$rows runs=$runs java=${sys.props("java.version")} spark=${spark.version} " +
  s"rdd.compress=${sc.getConf.get("spark.rdd.compress", "<default>")}")

// In local mode the driver JVM is also the executor, so its GC time covers the whole job.
def gcMillis(): Long = ManagementFactory.getGarbageCollectorMXBeans.asScala.map(_.getCollectionTime.max(0L)).sum

def report(name: String, times: Seq[Long], gc: Long): Unit = {
  val sorted = times.sorted
  println(s"BENCH: $name median_ms=${sorted(sorted.size / 2)} min_ms=${sorted.head} gc_ms_per_run=${gc / times.size} " +
    s"all=${times.mkString(",")}")
}

/** Stops the run, without the "done" line, when a workload returns a wrong result: an optimization (or a setting
  * under test) must never trade correctness for speed. */
def check(name: String, actual: Long, expected: Long): Unit = if (actual != expected) {
  println(s"BENCH-ERROR: $name returned $actual, expected $expected")
  System.exit(1)
}

/** One warm-up run, then `runs` timed runs; every run must return `expected` (a row count or a checksum). */
def time(name: String, expected: Long)(f: => Long): Unit = {
  check(name, f, expected)
  val gc0 = gcMillis()
  val times = (1 to runs).map { _ =>
    val t0 = System.nanoTime(); val result = f; val ms = (System.nanoTime() - t0) / 1000000
    check(name, result, expected)
    ms
  }
  report(name, times, gcMillis() - gc0)
}

/** Runs `f` once (for writes, which change the data), then checks that `table` holds `expectedRows` rows. */
def timeOnce(name: String, table: String, expectedRows: Long)(f: => Unit): Unit = {
  val gc0 = gcMillis()
  val t0 = System.nanoTime(); f
  report(name, Seq((System.nanoTime() - t0) / 1000000), gcMillis() - gc0)
  check(name, sc.cassandraTable(ks, table).count(), expectedRows)
}

val connector = CassandraConnector(sc.getConf)
connector.withSessionDo { s =>
  s.execute(s"DROP KEYSPACE IF EXISTS $ks")
  s.execute(s"CREATE KEYSPACE $ks WITH replication = {'class':'SimpleStrategy','replication_factor':1}")
  s.execute(s"CREATE TABLE $ks.kv (k int PRIMARY KEY, v text, n int)")
  s.execute(s"CREATE TABLE $ks.kv2 (k int PRIMARY KEY, v text, n int)")
  for (t <- Seq("wide_high", "wide_low", "wide_sorted"))
    s.execute(s"CREATE TABLE $ks.$t (p int, c int, v text, PRIMARY KEY (p, c))")
}

// Writes
val rddData = sc.parallelize(1 to rows, 8).map(i => (i, s"value-$i", i % 100))
timeOnce("rdd_write", "kv", rows) { rddData.saveToCassandra(ks, "kv", SomeColumns("k", "v", "n")) }
val dfData = spark.range(1, rows + 1L)
  .selectExpr("cast(id as int) as k", "concat('w', id) as v", "cast(id % 100 as int) as n")
timeOnce("df_write", "kv2", rows) { dfData.write.cassandraFormat("kv2", ks).mode("append").save() }

// Writes to a table with clustering columns (write clustering, spark.cassandra.sql.writeClustering): the input is
// prepared and cached first, so only the write is timed. Random order with many partition keys per task is the
// case where the writer's grouping buffer cannot fill batches.
def wideRows(partitions: Int) = spark.range(rows)
  .selectExpr(s"cast(id % $partitions as int) as p", s"cast(id div $partitions as int) as c", "concat('w', id) as v")
def timeWideWrite(name: String, table: String, input: org.apache.spark.sql.DataFrame): Unit = {
  val cached = input.cache()
  cached.count()
  val tasks = new java.util.concurrent.atomic.AtomicInteger()
  val listener = new org.apache.spark.scheduler.SparkListener {
    override def onTaskEnd(e: org.apache.spark.scheduler.SparkListenerTaskEnd): Unit = tasks.incrementAndGet()
  }
  sc.addSparkListener(listener)
  timeOnce(name, table, rows) { cached.write.cassandraFormat(table, ks).mode("append").save() }
  sc.removeSparkListener(listener)
  println(s"BENCH-INFO: $name tasks=${tasks.get}")
  cached.unpersist(blocking = true)
}
timeWideWrite("df_write_wide_random_25k_keys", "wide_high", wideRows(25000).orderBy(org.apache.spark.sql.functions.rand(1)))
timeWideWrite("df_write_wide_random_500_keys", "wide_low", wideRows(500).orderBy(org.apache.spark.sql.functions.rand(2)))
timeWideWrite("df_write_wide_sorted", "wide_sorted", wideRows(25000).orderBy("p", "c"))

val kv = spark.read.cassandraFormat("kv", ks).load()

// Expected results: kv holds k = 1..rows with n = k % 100
val nSum = (1 to rows).map(k => (k % 100).toLong).sum
val distinctN = math.min(rows, 100).toLong

// Scans
time("rdd_full_scan_count", rows) { sc.cassandraTable(ks, "kv").count() }
time("rdd_full_scan_rows", nSum) { sc.cassandraTable(ks, "kv").map(_.getInt("n").toLong).sum().toLong }
time("df_full_scan_count", rows) { kv.count() }
time("df_full_scan_agg", nSum) { kv.agg(sum("n")).collect().head.getLong(0) }

// Pushdown and joins
val keys = (1 to rows by 10).toArray
time("df_in_pushdown_5k", math.min(5000, keys.length)) { kv.filter(kv("k").isin(keys.take(5000): _*)).count() }
val keyDf = spark.createDataFrame(keys.toSeq.map(Tuple1(_))).toDF("k")
time("df_direct_join", keys.length) { keyDf.join(kv, "k").count() }
time("rdd_join_with_cassandra", keys.length) {
  sc.parallelize(keys.toSeq, 8).map(Tuple1(_)).joinWithCassandraTable(ks, "kv").count()
}
time("df_limit_100", math.min(100, rows)) { kv.limit(100).collect().length }

// Runtime filtering: joins on the partition key with a small broadcast side that the direct join does not cover
// (semi joins, or direct join off). Spark prunes the scan at runtime when the connector allows it, which is off by
// default; compare with --conf spark.cassandra.sql.runtimeFiltering.enabled=true
for ((n, label) <- Seq(100 -> "100", 5000 -> "5k", 50000 -> "50k")) {
  val semiKeys = spark.createDataFrame(keys.take(n).toSeq.map(Tuple1(_))).toDF("k")
  time(s"df_semi_join_$label", math.min(n, keys.length)) { kv.join(semiKeys, Seq("k"), "left_semi").count() }
}
val kvNoDirectJoin = spark.read.cassandraFormat("kv", ks).option("directJoinSetting", "off").load()
val keys5k = spark.createDataFrame(keys.take(5000).toSeq.map(Tuple1(_))).toDF("k")
time("df_broadcast_join_5k_no_direct_join", math.min(5000, keys.length)) { kvNoDirectJoin.join(broadcast(keys5k), "k").count() }

// Cache and shuffle of Cassandra rows: spark.rdd.compress only affects serialized storage levels
time("rdd_cache_ser_build_and_read", nSum) {
  val cached = sc.cassandraTable(ks, "kv").persist(StorageLevel.MEMORY_ONLY_SER)
  try { cached.count(); cached.map(_.getInt("n").toLong).sum().toLong } finally cached.unpersist(blocking = true)
}
time("rdd_shuffle_reduce_by_key", distinctN) { sc.cassandraTable(ks, "kv").map(r => (r.getInt("n"), 1L)).reduceByKey(_ + _).count() }
time("df_shuffle_group_by", distinctN) { kv.groupBy("n").count().collect().length }

connector.withSessionDo(_.execute(s"DROP KEYSPACE $ks"))
println("BENCH-INFO: done")
System.exit(0)
