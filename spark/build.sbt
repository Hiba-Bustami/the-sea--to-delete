name := "sea-within"
version := "1.0"
scalaVersion := "2.13.16"

val sparkVersion = "4.0.5"

libraryDependencies ++= Seq(
  // Spark itself is already inside the runtime image, so it is not packed in the jar.
  "org.apache.spark" %% "spark-sql"            % sparkVersion % Provided,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  "org.mongodb.spark" %% "mongo-spark-connector" % "11.0.1",
  "org.scalatest"    %% "scalatest"            % "3.2.19" % Test
)

assembly / assemblyJarName := "sea-within.jar"
assembly / test := {}
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", _*)             => MergeStrategy.discard
  case "module-info.class"                  => MergeStrategy.discard
  case _                                    => MergeStrategy.first
}
