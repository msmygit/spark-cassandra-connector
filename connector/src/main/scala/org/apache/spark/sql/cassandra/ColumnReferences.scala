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

package org.apache.spark.sql.cassandra

import org.apache.spark.sql.connector.expressions.{FieldReference, LogicalExpressions, NamedReference, Transform}

/** Single-part column references, built the way Spark builds them (`FieldReference` is internal to Spark). */
object ColumnReferences {

  /** A reference to the top-level column `name`; the name is not parsed, so dots and quotes stay part of it. */
  def column(name: String): NamedReference = FieldReference.column(name)

  /** The identity transform of the top-level column `name`. Unlike `Expressions.identity(name)`, it does not parse
    * the name, which fails for names with spaces and splits names with dots into nested fields. */
  def identity(name: String): Transform = LogicalExpressions.identity(column(name))
}
