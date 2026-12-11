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

package com.datastax.spark.connector.datasource

import org.apache.spark.sql.sources.In
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class InClauseKeyGeneratorSpec extends AnyFlatSpec with Matchers {

  "The cross product iterator" should "list every combination in the order of the value sets" in {
    InClauseKeyGenerator.crossIterator(Seq(Seq(1, 2), Seq("a", "b", "c"))).toList shouldBe List(
      List(1, "a"), List(1, "b"), List(1, "c"), List(2, "a"), List(2, "b"), List(2, "c"))
    InClauseKeyGenerator.crossIterator(Seq(Seq(1, 2, 3))).toList shouldBe List(List(1), List(2), List(3))
  }

  it should "have one empty combination for no value sets and none for an empty value set" in {
    InClauseKeyGenerator.crossIterator(Seq.empty[Seq[Int]]).toList shouldBe List(Nil)
    InClauseKeyGenerator.crossIterator(Seq(Seq(1, 2), Seq.empty[Int])).toList shouldBe empty
  }

  it should "not build the product up front" in {
    // 10^18 combinations: only the ones taken are ever built
    val huge = Seq.fill(3)(0 until 1000000)
    InClauseKeyGenerator.crossIterator(huge).take(3).toList shouldBe List(List(0, 0, 0), List(0, 0, 1), List(0, 0, 2))
  }

  "The IN clause keys of a partition" should "be its share of the cross product" in {
    val inClauses = Seq(In("a", Array(1, 2, 3)), In("b", Array("x", "y")))
    val partitions = (0 until 4).map(i => InClauseKeyGenerator.getIterator(i, 4, inClauses).map(_.columnValues.toList).toList)
    partitions.map(_.size) shouldBe Seq(2, 2, 1, 1)
    partitions.flatten should contain theSameElementsAs
      InClauseKeyGenerator.crossIterator(Seq(Seq(1, 2, 3), Seq("x", "y"))).toList
    InClauseKeyGenerator.getIterator(0, 4, inClauses).next().metaData.columnNames shouldBe IndexedSeq("a", "b")
  }
}
