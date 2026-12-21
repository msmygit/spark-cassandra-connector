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
They follow the [Spark benchmarks of Apache Iceberg](https://github.com/apache/iceberg/blob/main/site/docs/benchmarks.md):
a local Spark session per JMH trial, one measured invocation per iteration (`SingleShotTime`), 3 warm-up and 5
measured iterations in 1 forked JVM, and settings to compare as JMH parameters.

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

2. Run benchmarks from the repository root, with JDK 17 or newer (`JAVA_HOME`). A regular expression selects
   them; without one, all of them run (about 20 minutes with the defaults):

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
demand only, like the JMH workflow of Apache Iceberg: in the repository (or your fork), open Actions > JMH
Benchmarks > Run workflow, pick the branch, and set:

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
| `ReadBenchmark.dfDirectJoin`, `rddJoinWithCassandraTable` | `rows` | every 10th key (50k of 500k) joined to the table: DataFrame direct join and `joinWithCassandraTable` |
| `ReadBenchmark.dfLimit100` | `rows` | `limit(100)` |
| `ReadBenchmark.rddCacheSerBuildAndRead` | `rows` | cache the table as `MEMORY_ONLY_SER` and read it back (shows `spark.rdd.compress`) |
| `ReadBenchmark.rddShuffleReduceByKey`, `dfShuffleGroupBy` | `rows` | a shuffle of Cassandra rows |
| `RuntimeFilteringBenchmark.semiJoin` | `rows`, `runtimeFiltering` (`false`, `true`), `keyCount` (100, 5000, 50000) | `k IN (SELECT k FROM keys)` with a local key side |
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

## Comparing

- **Settings the benchmarks know** (runtime filtering, write clustering) are parameters: one run measures every
  value, and JMH prints them side by side, e.g.

  ```
  Benchmark                           (keyCount)  (rows)  (runtimeFiltering)  Mode  Cnt     Score     Error  Units
  RuntimeFilteringBenchmark.semiJoin         100  500000               false    ss    5  1283.730 ± 106.716  ms/op
  RuntimeFilteringBenchmark.semiJoin         100  500000                true    ss    5   230.494 ± 120.490  ms/op
  ```
- **Other settings, JDKs or builds**: run the same benchmarks twice with `-rf json -rff <name>.json` (switching
  the `-jvmArgsAppend` setting, the `-jvm`, or the checked-out commit in between) and compare the JSON files,
  for example with any JMH result viewer. Prefer `-f 2` or more forks and interleave the runs (A, B, A, B):
  differences within the `Error` (99.9% confidence interval) are noise.
- The first trial on a freshly started node is slower while Cassandra warms up; discard it or run one warm-up
  run first. Keep the machine otherwise idle and prevent sleep (`caffeinate -i` on macOS).

## Results

A run of all benchmarks with the defaults (Cassandra 5.0.9 on JDK 11 via ccm, benchmarks on JDK 17, Spark
4.3.0, `local[4]`, one laptop), in ms per operation:

| Benchmark | Parameters | Score (ms/op) | ± 99.9% |
|---|---|---:|---:|
| `ReadBenchmark.dfDirectJoin` | - | 1168 | 310 |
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
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=100, runtimeFiltering=false | 1290 | 149 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=100, runtimeFiltering=true | 241 | 117 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=5000, runtimeFiltering=false | 1269 | 113 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=5000, runtimeFiltering=true | 401 | 215 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=50000, runtimeFiltering=false | 1408 | 200 |
| `RuntimeFilteringBenchmark.broadcastJoinWithoutDirectJoin` | keyCount=50000, runtimeFiltering=true | 1389 | 217 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=100, runtimeFiltering=false | 1284 | 107 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=100, runtimeFiltering=true | 230 | 120 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=5000, runtimeFiltering=false | 1247 | 98 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=5000, runtimeFiltering=true | 423 | 234 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=50000, runtimeFiltering=false | 1346 | 132 |
| `RuntimeFilteringBenchmark.semiJoin` | keyCount=50000, runtimeFiltering=true | 1447 | 210 |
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

- Runtime filtering prunes the scan for small key sides: semi join with 100 keys 1284 -> 230 ms, 5k keys
  1247 -> 423 ms, and the same for the broadcast join without direct join. With 50k keys there are more keys
  than both `maxKeyLookups` (10000) and the token range limit, so the planner keeps every token range; the extra
  time is Spark computing the runtime filter (1346 -> 1447 ms, within the error).
- Write clustering makes random writes over many partition keys faster (25k keys: 11.7 -> 7.5 s) but writes
  over few keys (500 keys: 3.6 -> 6.8 s) and already sorted input (1.9 -> 4.7 s) slower, which is why it is
  opt-in.
- The whole run took 18 minutes.

## Tests of the benchmarks

- `./sbt/sbt connectorBenchmarks/test`: unit tests of the expected results and the generated data
  (`BenchmarkDataSpec`), without Cassandra.
- `./sbt/sbt "connectorIt/testOnly *JmhBenchmarksSmokeSpec"`: runs every benchmark once through the JMH runner,
  with 2000 rows and no warm-up, against the integration test cluster (see `doc/developers.md` for the CCM
  setup). It fails if a benchmark is missing, fails, or returns a wrong result. CI runs it with the other
  integration tests, so a change that breaks a benchmark breaks the build.

## Adding a benchmark

Extend `CassandraBenchmark`, annotate the class with `@State(Scope.Benchmark)` and its methods with
`@Benchmark`. Create tables and inputs in `prepare()` (not measured), use `ensureKvTable()` for the main table,
and settings to compare as `@Param` fields returned by `sessionConf`. Check the result of every benchmark with
`BenchmarkData.check`, and add the benchmark to `expectedBenchmarks` in `JmhBenchmarksSmokeSpec`.

## Why JMH, and how it fits this build

The benchmarks used to be a `spark-shell` script with its own timing, repetition and summary code. JMH replaces
that harness with the standard one for the JVM, as Apache Iceberg, Apache Cassandra and Apache Kafka use:

| | Former `spark-shell` script | JMH |
|---|---|---|
| Warm-up, iterations, forks | hand-written loop, one JVM | `-wi`, `-i`, `-f`; a fresh JVM per trial |
| Statistics | median and minimum | mean, 99.9% confidence interval, min/max, percentiles |
| Settings to compare | separate runs with tags | `@Param`: every combination in one run, side by side |
| Writes | timed once per run | measured every iteration, each into an empty table |
| Output | `BENCH:` lines, own summarizer | text, JSON, CSV (`-rf`) |
| Profiling | GC time of the driver | `-prof gc`, `jfr`, `async`, `stack`, ... |
| Result checks | yes | yes (kept) |
| Tested | no | unit tests, and a smoke run of every benchmark in CI |

Feasibility notes, as found while building it:

- **sbt 2**: the build uses sbt 2.1.1. [`sbt-jmh`](https://github.com/sbt/sbt-jmh) 0.4.9 is published for sbt 2
  (`sbt-jmh_sbt2_3`) and uses JMH 1.37, the current JMH release. It generates the JMH code from the compiled Scala
  classes, so the benchmarks are written in Scala like the rest of the connector.
- **A separate, unpublished project**: `connectorBenchmarks` is not aggregated by `root` (so `test`, `package`
  and `assembly` do not build it) and has `publish / skip`. JMH is licensed GPLv2 with the Classpath Exception,
  which must not be part of an Apache release; as a build-time tool it is fine, as in the other ASF projects above. Spark is a compile dependency here
  (it is `provided` in the connector), because `Jmh/run` runs on the runtime classpath.
- **JDK 17 options**: JMH starts each benchmark JVM with the options of the JVM that runs it, which sbt forks
  with `JdkOptions.addOpens`, so Spark gets its `--add-opens` without a second copy of the list.
- **Cassandra is external**: unlike Iceberg's benchmarks, which only need local files, these need a Cassandra
  node. Starting one from a JMH `@Setup` would put a node start in every forked trial and tie the benchmarks to
  ccm, so the node is started once beforehand (any node works, also a remote cluster); the smoke test uses the
  integration test cluster.
- **What JMH does not measure**: Spark task metrics (records read, executor time). `-prof gc` and `-prof jfr`
  cover allocation, GC and CPU; a Spark listener such as sparkMeasure could add task metrics to a benchmark
  later if needed.
