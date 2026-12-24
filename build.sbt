val scala3Version       = "3.3.9"
val pekkoVersion        = "2.0.0"
val scyllaDriverVersion = "4.19.4.1"

val logbackVersion        = "1.6.10"
val scalaTestVersion      = "3.2.20"
val scalaTestCheckVersion = "3.2.20.0"
val testcontainersVersion = "2.0.5"

ThisBuild / scalaVersion := scala3Version
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / organization := "com.natural-transformation"

val commonSettings = Seq(
  homepage := Some(uri("https://github.com/natural-transformation/pekko-scylladb")),
  scmInfo  := Some(
    ScmInfo(
      uri("https://github.com/natural-transformation/pekko-scylladb"),
      "scm:git:https://github.com/natural-transformation/pekko-scylladb.git"
    )
  ),
  developers := List(
    Developer(
      "natural-transformation",
      "Natural Transformation",
      "zli@natural-transformation.com",
      uri("https://github.com/natural-transformation")
    )
  ),
  licenses := Seq("Apache-2.0" -> uri("http://www.apache.org/licenses/LICENSE-2.0.txt")),
  scalacOptions ++= Seq("-encoding", "UTF-8", "-deprecation", "-feature", "-unchecked", "-release:17"),
  // Every suite has its own ActorSystem, so run the tests in a JVM of their own.
  Test / fork := true,
  // Show full stack traces and test case durations.
  Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-oDF")
)

/** The Apache License, Version 2.0 wants both files in everything that is distributed. */
val legalFiles = Def.task {
  val converter = fileConverter.value
  val root      = (LocalRootProject / baseDirectory).value
  Seq("LICENSE", "NOTICE").map { name =>
    (converter.toVirtualFile((root / name).toPath): xsbti.HashedVirtualFileRef) -> s"META-INF/$name"
  }
}

lazy val core = project
  .in(file("core"))
  .settings(
    commonSettings,
    name        := "pekko-scylladb",
    description := "Journal, snapshot store and queries for Apache Pekko Persistence on ScyllaDB",
    Compile / packageBin / mappings ++= legalFiles.value,
    Compile / packageSrc / mappings ++= legalFiles.value,
    Compile / packageDoc / mappings ++= legalFiles.value,
    libraryDependencies ++= Seq(
      "com.scylladb"       % "java-driver-core"        % scyllaDriverVersion,
      "org.apache.pekko"  %% "pekko-cluster-tools"     % pekkoVersion,
      "org.apache.pekko"  %% "pekko-discovery"         % pekkoVersion,
      "org.apache.pekko"  %% "pekko-persistence"       % pekkoVersion,
      "org.apache.pekko"  %% "pekko-persistence-query" % pekkoVersion,
      "org.apache.pekko"  %% "pekko-stream"            % pekkoVersion,
      "ch.qos.logback"     % "logback-classic"         % logbackVersion        % Test,
      "org.apache.pekko"  %% "pekko-stream-testkit"    % pekkoVersion          % Test,
      "org.apache.pekko"  %% "pekko-testkit"           % pekkoVersion          % Test,
      "org.scalatest"     %% "scalatest"               % scalaTestVersion      % Test,
      "org.scalatestplus" %% "scalacheck-1-19"         % scalaTestCheckVersion % Test
    )
  )

/** Runs against a real ScyllaDB. Set SCYLLADB_CONTACT_POINT or SCYLLADB_IMAGE to choose it, see ScyllaDb.scala. */
lazy val integrationTests = project
  .in(file("integration-tests"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(
    commonSettings,
    name           := "pekko-scylladb-integration-tests",
    publish / skip := true,
    // Most of the time is spent waiting for timers. So run some suites at the same time in one JVM, on one server.
    Test / testForkedParallel    := true,
    Test / testForkedParallelism := Some(4),
    // Pekko remoting needs this. There are tests with a cluster.
    Test / javaOptions += "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
    libraryDependencies ++= Seq(
      "org.apache.pekko"  %% "pekko-actor-testkit-typed" % pekkoVersion          % Test,
      "org.apache.pekko"  %% "pekko-persistence-tck"     % pekkoVersion          % Test,
      "org.apache.pekko"  %% "pekko-persistence-typed"   % pekkoVersion          % Test,
      "org.testcontainers" % "testcontainers"            % testcontainersVersion % Test
    )
  )

lazy val root = project
  .in(file("."))
  .aggregate(core, integrationTests)
  .settings(name := "pekko-scylladb-root", publish / skip := true)
