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

package org.apache.spark.sql.cassandra.execution

import com.datastax.spark.connector._
import com.datastax.spark.connector.cluster.DefaultCluster
import com.datastax.spark.connector.cql.CassandraConnector
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.cassandra.CassandraSourceRelation.{DirectJoinSettingParam, RuntimeFilteringEnabledParam}
import org.apache.spark.sql.cassandra._
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.broadcast

/** Column names that must be quoted (spaces, dots, upper case): joins bind the key columns by name, so their bind
  * markers must be quoted too, and Spark must not parse the names of the partition key columns of a scan. */
class JoinOnQuotedColumnsSpec extends SparkCassandraITFlatSpecBase with DefaultCluster with AdaptiveSparkPlanHelper {

  override lazy val conn = CassandraConnector(defaultConf)

  private val Keys = 20
  private val ClusteringRows = 3

  override def beforeClass {
    conn.withSessionDo { session =>
      createKeyspace(session)
      for (table <- Seq("spaced", "dotted")) {
        val key = if (table == "spaced") "my key" else "my.key"
        session.execute(
          s"""CREATE TABLE $ks.$table ("$key" text, "My Clustering" int, "Value" int,
             |PRIMARY KEY ("$key", "My Clustering"))""".stripMargin)
        val ps = session.prepare(s"""INSERT INTO $ks.$table ("$key", "My Clustering", "Value") VALUES (?, ?, ?)""")
        for (k <- 1 to Keys; c <- 1 to ClusteringRows) session.execute(ps.bind(s"k$k", c: Integer, (k * c): Integer))
      }
    }
  }

  import spark.implicits._

  private def table(name: String): DataFrame = spark.read.cassandraFormat(name, ks).load()

  private def directJoins(df: DataFrame): Seq[CassandraDirectJoinExec] =
    collect(df.queryExecution.executedPlan) { case j: CassandraDirectJoinExec => j }

  for (tableName <- Seq("spaced", "dotted")) {
    val key = if (tableName == "spaced") "my key" else "my.key"

    s"A DataFrame scan of a table with a partition key named '$key'" should "read the table" in {
      val t = table(tableName)
      t.count() shouldBe Keys * ClusteringRows
      t.filter(t(s"`$key`") === "k8").count() shouldBe ClusteringRows
    }

    s"joinWithCassandraTable on a partition key named '$key'" should "read the joined keys" in {
      val joined = sc.parallelize(Seq(Tuple1("k1"), Tuple1("k2"), Tuple1("nope"))).joinWithCassandraTable(ks, tableName)
      joined.count() shouldBe 2 * ClusteringRows
      joined.map(_._2.getInt("Value")).collect().sum shouldBe (1 + 2) * (1 + 2 + 3)
    }

    it should "read the joined primary keys with a quoted clustering column" in {
      val joined = sc.parallelize(Seq(("k3", 2), ("k4", 3), ("k5", 99)))
        .joinWithCassandraTable(ks, tableName, joinColumns = SomeColumns(key, "My Clustering"))
      joined.map(_._2.getInt("Value")).collect().toSet shouldBe Set(6, 12)
    }

    s"A direct join on a partition key named '$key'" should "read the joined keys" in
      withConfig(DirectJoinSettingParam.name -> "on") {
        val keys = Seq("k1", "k2", "nope").toDF("joined")
        val t = table(tableName)
        val joined = keys.join(t, keys("joined") === t(s"`$key`"))
        directJoins(joined) should have size 1
        joined.count() shouldBe 2 * ClusteringRows
      }

    s"Runtime filtering on a partition key named '$key'" should "read the joined keys" in
      withConfig(DirectJoinSettingParam.name -> "off", RuntimeFilteringEnabledParam.name -> true) {
        val keys = Seq("k6", "k7", "nope").toDF("joined")
        val t = table(tableName)
        val joined = t.join(broadcast(keys), t(s"`$key`") === keys("joined"), "left_semi")
        joined.count() shouldBe 2 * ClusteringRows
      }
  }
}
