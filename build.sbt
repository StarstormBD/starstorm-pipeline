// StarStorm pipeline: one sbt build, one module per pipeline part (ERD §6.4, §6.5). Owner: Omar.
// Others change this file through a pull request.
//
//   sbt compile      compile everything
//   sbt assembly     one runnable jar per module: modules/<module>/target/scala-2.12/<module>.jar
//                    (docker/Dockerfile copies it into the module's container)

ThisBuild / scalaVersion := "2.12.18" // the Scala version Spark 3.5 is built with
ThisBuild / organization := "starstorm"
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked")

// Keep sparkVersion equal to the Spark version of the image in docker/Dockerfile.
val sparkVersion       = "3.5.5"
val mongoSparkVersion  = "10.4.1"
val kafkaVersion       = "3.9.0"
val mongoDriverVersion = "5.1.4"
val circeVersion       = "0.14.10"
val sttpVersion        = "3.10.1"

val slf4jSimple = "org.slf4j" % "slf4j-simple" % "2.0.16"

// Flags Spark needs on Java 17 when it is not started by spark-submit (sbt run, tests).
val java17Opens = Seq(
  "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio",
  "java.util", "java.util.concurrent", "java.util.concurrent.atomic",
  "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar"
).map(p => s"--add-opens=java.base/$p=ALL-UNNAMED")

// `sbt <module>/run` starts a separate JVM in the repo root, so conf/application.conf and data/ are
// found, and prints the program's own output as is (no [info]/[error] prefixes on Spark's logs).
lazy val runSettings = Seq(
  run / fork           := true,
  run / baseDirectory  := (ThisBuild / baseDirectory).value,
  run / outputStrategy := Some(StdoutOutput)
)

// One fat jar per module, named after the module.
lazy val assemblySettings = Seq(
  assembly / assemblyJarName := s"${thisProject.value.id}.jar",
  assembly / assemblyMergeStrategy := {
    // Keep every service registration: without it Spark can't find the "kafka" and "mongodb" sources.
    case PathList("META-INF", "services", _*)  => MergeStrategy.filterDistinctLines
    case PathList("META-INF", _*)              => MergeStrategy.discard
    case "reference.conf"                      => MergeStrategy.concat
    case x if x.endsWith("module-info.class") => MergeStrategy.discard
    case _                                     => MergeStrategy.first
  }
)

// Spark jobs: Spark itself is provided by the image (spark-submit); the Kafka and MongoDB connectors
// are bundled. Hadoop and the Scala library also come with the image, so they are left out of the jar
// (a second Hadoop copy can clash with Spark's). `sbt <module>/run` still works locally: it forks a JVM
// with Spark (and its Hadoop) on the classpath.
lazy val sparkSettings = Seq(
  libraryDependencies ++= Seq(
    "org.apache.spark"  %% "spark-sql"             % sparkVersion % Provided,
    ("org.apache.spark" %% "spark-sql-kafka-0-10"  % sparkVersion).excludeAll(ExclusionRule("org.apache.hadoop")),
    "org.mongodb.spark" %% "mongo-spark-connector" % mongoSparkVersion
  ),
  assemblyPackageScala / assembleArtifact := false,
  Compile / run := Defaults
    .runTask(Compile / fullClasspath, Compile / run / mainClass, Compile / run / runner)
    .evaluated,
  Compile / runMain := Defaults.runMainTask(Compile / fullClasspath, Compile / run / runner).evaluated,
  run / javaOptions      ++= java17Opens,
  Test / fork             := true,
  Test / javaOptions     ++= java17Opens,
  Test / run / fork       := true,
  Test / run / javaOptions ++= java17Opens
)

// Plain JVM services (producer, enricher, explainer): Kafka and MongoDB clients, simple logging.
lazy val serviceDeps = Seq(
  "org.apache.kafka" % "kafka-clients"       % kafkaVersion,
  "org.mongodb"      % "mongodb-driver-sync" % mongoDriverVersion,
  slf4jSimple
)

lazy val httpDeps = Seq(
  "com.softwaremill.sttp.client3" %% "core"  % sttpVersion,
  "com.softwaremill.sttp.client3" %% "circe" % sttpVersion
)

// Unit tests (`sbt <module>/test`). Optional per module (constitution VI); add `libraryDependencies += munit` to use it.
val munit = "org.scalameta" %% "munit" % "1.0.3" % Test

// Shared contracts (documents/contracts.md): messages, documents, topic and collection names,
// config shape and loader, JSON codecs, EnrichedRepos. Every other module depends on it.
// EnrichedRepos (STA-22) needs Spark's Bloom filter (spark-sketch: plain Java, only spark-tags with it;
// in the Spark jars it is the same 3.5.5 jar the image has) and the MongoDB driver to rebuild it from
// `repos` at startup (5.1.4, inside the [5.1.1, 5.1.99) range the Mongo Spark connector asks for).
lazy val common = (project in file("modules/common"))
  .disablePlugins(AssemblyPlugin)
  .settings(
    name := "common",
    libraryDependencies ++= Seq(
      "com.typesafe"      % "config"              % "1.4.3",
      "io.circe"         %% "circe-core"          % circeVersion,
      "io.circe"         %% "circe-generic"       % circeVersion,
      "io.circe"         %% "circe-parser"        % circeVersion,
      "org.apache.spark" %% "spark-sketch"        % sparkVersion,
      "org.mongodb"       % "mongodb-driver-sync" % mongoDriverVersion,
      munit
    )
  )

// F1, F13: GH Archive (replay or live) -> github-events. Owner: Omar.
lazy val producer = (project in file("modules/producer"))
  .dependsOn(common)
  .settings(name := "producer", assemblySettings, runSettings, libraryDependencies ++= serviceDeps :+ munit)

// Q1 windows, Q2 alerts, Q3 attention. Owners: Ahmed (windows, attention), Remaa (alerts).
lazy val streaming = (project in file("modules/streaming"))
  .dependsOn(common)
  .settings(name := "streaming", assemblySettings, runSettings, sparkSettings, libraryDependencies += munit)

// Baselines (Remaa), insights and accuracy runs (Omar). Depends on streaming so batch reuses Q1's
// cleaning and window counts on files (spark.read instead of spark.readStream, ERD §6.2).
lazy val batch = (project in file("modules/batch"))
  .dependsOn(common, streaming)
  .settings(name := "batch", assemblySettings, runSettings, sparkSettings, libraryDependencies += munit)

// Embeddings (F12): all-MiniLM-L6-v2 as ONNX, run by DJL. The onnxruntime-engine and tokenizers jars
// bundle their native libraries (Linux x86_64/aarch64, macOS aarch64), so nothing is downloaded at runtime.
val djlVersion = "0.41.0"
val djlDeps = Seq(
  "ai.djl"             % "api"                % djlVersion,
  "ai.djl.onnxruntime" % "onnxruntime-engine" % djlVersion,
  "ai.djl.huggingface" % "tokenizers"         % djlVersion
)

// F6, F12: GitHub README, embeddings, LSH. Owner: Reem.
lazy val enricher = (project in file("modules/enricher"))
  .dependsOn(common)
  .settings(
    name := "enricher",
    assemblySettings,
    runSettings,
    libraryDependencies ++= serviceDeps ++ httpDeps ++ djlDeps :+ munit,
    // DJL's native libraries can be loaded by only one classloader per JVM, so tests run in their own
    // JVM; otherwise a second `test` in the same sbt session fails with UnsatisfiedLinkError.
    // The repo root is the working directory, so data/models/ is found.
    Test / fork          := true,
    Test / baseDirectory := (ThisBuild / baseDirectory).value
  )

// F10: LLM category and reason for alerts. Owner: Remaa.
lazy val explainer = (project in file("modules/explainer"))
  .dependsOn(common)
  .settings(name := "explainer", assemblySettings, runSettings, libraryDependencies ++= serviceDeps ++ httpDeps :+ munit)

lazy val root = (project in file("."))
  .disablePlugins(AssemblyPlugin)
  .aggregate(common, producer, streaming, batch, enricher, explainer)
  .settings(
    name           := "starstorm-pipeline",
    publish / skip := true
  )
