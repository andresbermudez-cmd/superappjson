
name := "Framework_json"

version := "9.6.14"
resolvers += "Cloudera Repository" at "https://repository.cloudera.com/artifactory/cloudera-repos/"
scalaVersion := "2.11.12"
val sparkversion = "2.4.0"

mainClass in Compile := Some("Framework_json")

libraryDependencies ++= Seq(

  "org.apache.spark" %% "spark-sql" % sparkversion % "provided",
  "org.apache.spark" %% "spark-hive" % sparkversion % "provided",
  "com.google.cloud" % "google-cloud-bigquerystorage" % "2.7.0",
  "com.google.cloud" % "google-cloud-bigquery" % "2.4.1",
  "com.google.cloud" % "google-cloud-storage" % "2.6.1",
  "com.datastax.spark" %% "spark-cassandra-connector" % "2.0.7" % "provided",
  "org.apache.spark" %% "spark-streaming-kafka-0-10" % sparkversion % "provided",
  "org.apache.spark" %% "spark-streaming" %  sparkversion % "provided",
  "org.apache.kudu" %% "kudu-spark2" % "1.5.0-cdh5.13.1" % "provided",
  "org.apache.kudu" % "kudu-client" % "1.5.0-cdh5.13.1" % "provided",
  "com.databricks" % "spark-csv_2.11" % "1.5.0" % "provided",
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.10.1" % "provided",
  "joda-time" % "joda-time" % "2.10.5" % "provided",
  "commons-io" % "commons-io" % "2.6" % "provided",
  "org.glassfish.jaxb" % "txw2" % "2.3.2" % "provided",
  "com.databricks" % "spark-xml_2.11" % "0.8.0" % "provided",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.10.1" % "provided",
  ("org.apache.spark" %% "spark-core" % sparkversion % "provided").
  exclude("org.Eclipse.jetty.orbit", "javax.servlet").
  exclude("org.Eclipse.jetty.orbit", "javax.transaction").
  exclude("org.Eclipse.jetty.orbit", "javax.mail").
  exclude("org.Eclipse.jetty.orbit", "javax.activation").
  exclude("commons-beanutils", "commons-beanutils-core").
  exclude("commons-collections", "commons-collections").
  exclude("com.esotericsoftware.minlog", "minlog")
)


ThisBuild / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.filterDistinctLines
  case x => MergeStrategy.first
}

ThisBuild / assemblyShadeRules := Seq(
  ShadeRule.rename("com.**" -> "shadegoogle.@1").inAll
)

assembly / assemblyJarName := "BigQuery_Valid_JSON_GCP_1.jar"
