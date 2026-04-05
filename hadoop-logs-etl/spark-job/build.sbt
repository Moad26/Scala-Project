name         := "hadoop-logs-etl"
version      := "1.0"
scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  // Spark — "provided" : available on the cluster, excluded from the fat JAR
  "org.apache.spark" %% "spark-core" % "3.4.1" % "provided",
  "org.apache.spark" %% "spark-sql"  % "3.4.1" % "provided",

  // Testing
  "org.scalatest" %% "scalatest" % "3.2.15" % "test"
)

// ── sbt-assembly : fat JAR merge strategy ───────────────────────────────────
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", _*)             => MergeStrategy.discard
  case "reference.conf"                     => MergeStrategy.concat
  case _                                    => MergeStrategy.first
}

// Exclude Scala standard library from the JAR (already present on the cluster)
assembly / assemblyOption := (assembly / assemblyOption).value
  .withIncludeScala(false)
