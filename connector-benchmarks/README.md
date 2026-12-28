<!--
 - Licensed to the Apache Software Foundation (ASF) under one or more
 - contributor license agreements.  See the NOTICE file distributed with
 - this work for additional information regarding copyright ownership.
 - The ASF licenses this file to You under the Apache License, Version 2.0
 - (the "License"); you may not use this file except in compliance with
 - the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing, software
 - distributed under the License is distributed on an "AS IS" BASIS,
 - WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 - See the License for the specific language governing permissions and
 - limitations under the License.
 -->

# Connector benchmarks (JMH)

End-to-end benchmarks of the connector with [JMH](https://github.com/openjdk/jmh), run against a Cassandra node:
writes, scans, pushdown, joins, runtime filtering, write clustering, and cache and shuffle of Cassandra rows.
They use a local Spark session per JMH trial, one measured invocation per iteration (`SingleShotTime`), 3 warm-up
and 5 measured iterations in 1 forked JVM, and settings to compare as JMH parameters.

Use them to compare builds, JDKs or settings on the same machine. Spark and Cassandra share one host, so only
the relative difference between runs on the same machine means something, not the absolute numbers.

## Running

1. Start a Cassandra node on 127.0.0.1, for example with [ccm](https://github.com/apache/cassandra-ccm)
   (Cassandra 5.0 runs on Java 11). `auto_snapshot: false` stops Cassandra from keeping a snapshot of every
   table the write benchmarks truncate:

   ```shell
   ccm create bench -v 5.0.9 --config-dir=/tmp/ccm-bench
   ccm populate -n 1 -i 127.0.0. --config-dir=/tmp/ccm-bench
   ccm updateconf 'auto_snapshot: false' --config-dir=/tmp/ccm-bench
   ccm start --jvm-version=11 --wait-for-binary-proto --config-dir=/tmp/ccm-bench
   ```

2. Run benchmarks from the repository root, with JDK 17 or newer (`JAVA_HOME`) and, as for the integration
   tests, `SPARK_LOCAL_IP=127.0.0.1`, so that a change of the machine's network address during a run does not
   break it (see `doc/developers.md`). A regular expression selects them; without one, all of them run (about
   20 minutes with the defaults):

   ```shell
   ./sbt/sbt "connectorBenchmarks/Jmh/run RuntimeFilteringBenchmark"
   ./sbt/sbt "connectorBenchmarks/Jmh/run -rf json -rff /tmp/jmh-result.json"     # all, with a JSON result file
   ./sbt/sbt "connectorBenchmarks/Jmh/run -l"                                     # list the benchmarks
   ```

3. Remove the node: `ccm remove --config-dir=/tmp/ccm-bench`.

The first trial writes the main table (500k rows by default, a few seconds) and records it in the `loaded`
table, so later trials and runs reuse it. Everything lives in the keyspace `connector_benchmarks`; drop it to
start from scratch.

## Running on GitHub Actions

The **JMH Benchmarks** workflow (`.github/workflows/benchmarks.yml`) runs the benchmarks on a GitHub runner, on
demand only: in the repository (or your fork), open Actions > JMH Benchmarks > Run workflow, pick the branch, and set:

| Input | Default | Meaning |
|---|---|---|
| `ref` | empty: the branch picked above | branch, tag or commit to benchmark; it must contain `connector-benchmarks` |
| `cassandra_version` | `5.0.9` | the Cassandra version ccm starts (one node, `auto_snapshot: false`); 3.x and 4.x run on JDK 8, 5.x on JDK 11 |
| `benchmarks` | empty: all | JMH benchmark regex, e.g. `RuntimeFilteringBenchmark` |
| `jmh_options` | empty | extra JMH options, e.g. `-p rows=100000 -wi 1 -i 3 -prof gc` |

From the command line: `gh workflow run benchmarks.yml --ref <branch> -f benchmarks=RuntimeFilteringBenchmark`.

The job shows the results table in its summary and uploads an artifact `jmh-results-<run id>-cassandra-<version>`
(kept 30 days) with `jmh-result.json` (`-rf json`), the full output `jmh-output.txt`, and the Cassandra node logs
if the run failed. A failing result check fails the job (`-foe true`). Runners are small shared machines: compare
runs of this workflow with each other, ideally dispatched one after the other, not with numbers from elsewhere.

## Benchmarks

| Benchmark | Parameters | What is measured |
|---|---|---|
| `ReadBenchmark.rddFullScanCount`, `dfFullScanCount` | `rows` | full table scan, count only (RDD and DataFrame) |
| `ReadBenchmark.rddFullScanRows` | `rows` | full scan that reads a column of every row |
| `ReadBenchmark.dfFullScanAgg` | `rows` | `sum(n)` over the table |
| `ReadBenchmark.dfInPushdown5k` | `rows` | `k IN (5000 keys)`, pushed down to Cassandra |
| `ReadBenchmark.dfDirectJoin`, `rddJoinWithCassandraTable` | `rows` | every 10th key (50k of 500k) joined to the table: DataFrame direct join (forced on) and `joinWithCassandraTable` |
| `ReadBenchmark.dfLimit100` | `rows` | `limit(100)` |
| `ReadBenchmark.rddCacheSerBuildAndRead` | `rows` | cache the table as `MEMORY_ONLY_SER` and read it back (shows `spark.rdd.compress`) |
| `ReadBenchmark.rddShuffleReduceByKey`, `dfShuffleGroupBy` | `rows` | a shuffle of Cassandra rows |
| `RuntimeFilteringBenchmark.semiJoin` | `rows`, `runtimeFiltering` (`false`, `true`), `keyCount` (100, 5000, 50000) | `k IN (SELECT k FROM keys)` with a broadcast key side |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | as above | inner join with a broadcast key side and `directJoinSetting=off` |
| `WriteBenchmark.rddWrite`, `dfWrite` | `rows` | writing `rows` rows with `saveToCassandra` and with the DataFrame writer, into an empty table |
| `WideWriteBenchmark.write` | `rows`, `writeClustering` (`off`, `on`), `layout` (`random_25k_keys`, `random_500_keys`, `sorted`) | DataFrame write into a table with a clustering column; the input is prepared and cached first |

Every benchmark checks its result: the row count or checksum of a read, and the number of rows a write left in
the table (counted after each iteration, not measured). A setting under test that returns wrong results fails
the benchmark with `IllegalStateException: <benchmark> returned X, expected Y`; with `-foe true` (fail on
error) the whole run stops with a non-zero exit code.

## Options

All [JMH options](https://github.com/openjdk/jmh) work; `connectorBenchmarks/Jmh/run -h` lists them. The useful ones:

| Option | Example | Effect |
|---|---|---|
| regex | `ReadBenchmark.df.*` | run only the matching benchmarks; `-e <regex>` excludes |
| `-p name=v1,v2` | `-p rows=100000`, `-p keyCount=100,5000` | set or override a parameter; every combination of values is a separate trial |
| `-wi`, `-i`, `-f` | `-wi 5 -i 10 -f 2` | warm-up iterations, measured iterations, forks (defaults 3, 5, 1) |
| `-rf`, `-rff` | `-rf json -rff result.json` | write the results as JSON or CSV for later comparison |
| `-prof` | `-prof gc`, `-prof jfr`, `-prof async` | allocation and GC per operation, a Java Flight Recorder file per trial, flame graphs (`async` needs [async-profiler](https://github.com/async-profiler/async-profiler) installed) |
| `-jvm` | `-jvm /path/to/jdk21/bin/java` | run the benchmark JVMs on another JDK (sbt itself still needs JDK 17+) |
| `-jvmArgsAppend` | `-jvmArgsAppend -Dspark.cassandra.connection.host=10.0.0.5` | options for the benchmark JVMs |
| `-foe true` | | stop at the first failing benchmark |

The benchmark JVMs read every `-Dspark.*` system property into the Spark configuration, so any Spark or
connector setting can be set with `-jvmArgsAppend`:

```shell
# Another Cassandra node and a bigger local Spark (several options: double quotes, escaped for the shell)
./sbt/sbt "connectorBenchmarks/Jmh/run -jvmArgsAppend \"-Dspark.cassandra.connection.host=10.0.0.5 -Dspark.master=local[8]\" ReadBenchmark"
# A Spark setting under test, e.g. rdd compression
./sbt/sbt "connectorBenchmarks/Jmh/run -jvmArgsAppend -Dspark.rdd.compress=false ReadBenchmark.rddCache.*"
```

Single quotes do not work inside the sbt command: sbt passes them on to JMH, which then fails with
`Error parsing command line`.

`-Dbench.keyspace=<name>` uses another keyspace. Defaults: `spark.master=local[4]`,
`spark.cassandra.connection.host=127.0.0.1`.

## Results

A run of all benchmarks with the defaults (Cassandra 5.0.9 on JDK 11 via ccm, benchmarks on JDK 17, Spark
4.3.0, `local[4]`, one laptop), in ms per operation. `ReadBenchmark.dfDirectJoin` and `RuntimeFilteringBenchmark`
were run again after the direct join was forced on and the semi join key side broadcast explicitly:

| Benchmark | Parameters | Score (ms/op) | ± 99.9% |
|---|---|---:|---:|
| `ReadBenchmark.dfDirectJoin` | - | 1312 | 587 |
| `ReadBenchmark.dfFullScanAgg` | - | 1224 | 145 |
| `ReadBenchmark.dfFullScanCount` | - | 1062 | 86 |
| `ReadBenchmark.dfInPushdown5k` | - | 392 | 164 |
| `ReadBenchmark.dfLimit100` | - | 89 | 27 |
| `ReadBenchmark.dfShuffleGroupBy` | - | 1375 | 238 |
| `ReadBenchmark.rddCacheSerBuildAndRead` | - | 1884 | 139 |
| `ReadBenchmark.rddFullScanCount` | - | 1304 | 168 |
| `ReadBenchmark.rddFullScanRows` | - | 1311 | 245 |
| `ReadBenchmark.rddJoinWithCassandraTable` | - | 1109 | 453 |
| `ReadBenchmark.rddShuffleReduceByKey` | - | 1384 | 195 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=100, runtimeFiltering=false | 1419 | 255 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=100, runtimeFiltering=true | 234 | 115 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=5000, runtimeFiltering=false | 1508 | 569 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=5000, runtimeFiltering=true | 515 | 139 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=50000, runtimeFiltering=false | 1387 | 279 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=50000, runtimeFiltering=true | 1474 | 292 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=100, runtimeFiltering=false | 1343 | 227 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=100, runtimeFiltering=true | 254 | 42 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=5000, runtimeFiltering=false | 1317 | 215 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=5000, runtimeFiltering=true | 446 | 280 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=50000, runtimeFiltering=false | 1428 | 184 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=50000, runtimeFiltering=true | 1456 | 304 |
| `WideWriteBenchmark.write` | layout=random_25k_keys, writeClustering=off | 11735 | 789 |
| `WideWriteBenchmark.write` | layout=random_25k_keys, writeClustering=on | 7459 | 953 |
| `WideWriteBenchmark.write` | layout=random_500_keys, writeClustering=off | 3570 | 453 |
| `WideWriteBenchmark.write` | layout=random_500_keys, writeClustering=on | 6760 | 669 |
| `WideWriteBenchmark.write` | layout=sorted, writeClustering=off | 1880 | 846 |
| `WideWriteBenchmark.write` | layout=sorted, writeClustering=on | 4684 | 420 |
| `WriteBenchmark.dfWrite` | - | 12435 | 757 |
| `WriteBenchmark.rddWrite` | - | 12458 | 1272 |

What they show, in line with the measurements made with the former script for the runtime filtering and write
clustering changes:

- Runtime filtering prunes the scan for small key sides: semi join with 100 keys 1343 -> 254 ms, 5k keys
  1317 -> 446 ms, and the same for the broadcast join without direct join. With 50k keys there are more keys
  than both `maxKeyLookups` (10000) and the token range limit, so the planner keeps every token range; the extra
  time is Spark computing the runtime filter (1428 -> 1456 ms, within the error).
- Write clustering makes random writes over many partition keys faster (25k keys: 11.7 -> 7.5 s) but writes
  over few keys (500 keys: 3.6 -> 6.8 s) and already sorted input (1.9 -> 4.7 s) slower, which is why it is
  opt-in.
- The whole run took 18 minutes; the rerun of the two benchmarks 4 minutes.

## Tests of the benchmarks

- `./sbt/sbt connectorBenchmarks/test`: unit tests of the expected results and the generated data
  (`BenchmarkDataSpec`), without Cassandra.
- `./sbt/sbt "connectorIt/testOnly *JmhBenchmarksSmokeSpec"`: runs every benchmark through the JMH runner,
  with 2000 rows, one warm-up and two measured iterations, against the integration test cluster (see
  `doc/developers.md` for the CCM setup). It fails if a benchmark is missing, fails, or returns a wrong result.
  CI runs it with the other integration tests, so a change that breaks a benchmark breaks the build.

## Adding a benchmark

Extend `CassandraReadBenchmark` for the shared read dataset and prepare any additional inputs in
`prepareRead()`. Extend `CassandraWriteBenchmark` for write workloads: define the destination tables,
their schema and `tableOf(params)`, and prepare the input in `prepareInput()`. The write base class truncates
and verifies the selected table around every iteration. For other workloads, extend `CassandraBenchmark`
and implement `prepare()`. The base class supplies the JMH state and trial lifecycle.
Annotate workload methods with `@Benchmark` and settings to compare with `@Param` (using `sessionConf` for
session settings). Check read results with `BenchmarkData.check`, and add each benchmark to
`expectedBenchmarks` in `JmhBenchmarksSmokeSpec`.
