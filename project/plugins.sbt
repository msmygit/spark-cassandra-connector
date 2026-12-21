addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.5.0")

// JMH benchmarks (connectorBenchmarks project only). JMH is GPLv2 with the Classpath Exception: it is a build-time
// tool here and must never end up in a published artifact.
addSbtPlugin("com.github.sbt" % "sbt-jmh" % "0.4.9")
