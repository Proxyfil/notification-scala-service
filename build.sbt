val scala3Version = "3.8.3"

lazy val root = project
  .in(file("."))
  .settings(
    name := "notification-service",
    version := "0.1.0-SNAPSHOT",

    scalaVersion := scala3Version,

    assembly / assemblyJarName := "app.jar",

    libraryDependencies += "org.scalameta" %% "munit" % "1.3.0" % Test
  )
