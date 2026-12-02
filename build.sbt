// StarStorm pipeline: one sbt build, one module per pipeline part (ERD §6.4, §6.5).
// For now only `common` (the shared contracts, STA-5). STA-6 adds producer, streaming,
// batch, enricher and explainer, plus their dependencies.

ThisBuild / scalaVersion := "2.12.18" // the Scala version Spark 3.5 is built with
ThisBuild / organization := "starstorm"
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked")

// Kafka message and MongoDB document shapes, topic and collection names, config shape.
// See documents/contracts.md. No dependencies, so every module can use it.
lazy val common = (project in file("modules/common"))
  .settings(name := "starstorm-common")

lazy val root = (project in file("."))
  .aggregate(common)
  .settings(
    name           := "starstorm-pipeline",
    publish / skip := true
  )
