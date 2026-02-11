name := "Terremoti"

version := "1.0"

scalaVersion := "2.12.18" // Assicurati che coincida con la versione di Spark

val sparkVersion = "3.5.3"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql"  % sparkVersion % "provided"
)