val scala3Version = "3.8.3"

lazy val root = project
  .in(file("."))
  .settings(
    name := "notification-service",
    version := "0.1.0-SNAPSHOT",

    scalaVersion := scala3Version,

    assembly / assemblyJarName := "app.jar",

    libraryDependencies ++= Seq(
      "org.scalameta" %% "munit" % "1.3.0" % Test,
      "com.rabbitmq" % "amqp-client" % "5.20.0",
      "io.github.cdimascio" % "dotenv-java" % "3.2.0",
      "com.sun.mail" % "javax.mail" % "1.6.2",
      "com.lihaoyi" %% "upickle" % "3.3.1"
    )
  )
