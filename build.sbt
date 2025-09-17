ThisBuild / scalaVersion := "2.12.10"  // Spark 3.0.0 unterstützt nur Scala 2.12.x

lazy val root = (project in file("."))
  .settings(
    name := "mein-spark-projekt",
    version := "0.1.0",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "3.0.0" ,
      "org.apache.spark" %% "spark-sql"  % "3.0.0"
    )
  )