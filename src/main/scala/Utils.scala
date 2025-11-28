import com.google.cloud.bigquery.{FieldValueList, QueryJobConfiguration}
import org.apache.kudu.spark.kudu._
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

import java.text.SimpleDateFormat
import scala.collection.mutable.ListBuffer
import scala.sys.process._
import scala.util.Try
import scala.collection.JavaConversions._


import com.google.auth.oauth2.GoogleCredentials
import com.google.cloud.bigquery.storage.v1._
import org.apache.spark.sql.expressions.Window
import com.google.api.gax.core.FixedCredentialsProvider
import com.google.api.core.ApiFuture
import org.json.JSONArray


object Utils {
  def printlog(msg: String) = {
    System.err.println(new SimpleDateFormat("yy/MM/dd hh:mm:ss").format(System.currentTimeMillis()) + msg)
  }

  val log_level: String = "DEBUG"

  def load_metadata_csv(sparkContext: SparkContext, path_maestra: String, path_estructura: String): (Array[Array[String]], Array[Array[String]]) = {
    val metadata_maestra = sparkContext.textFile(path_maestra).map(x => x.split(";")).collect()
    val metadata_estructuras = sparkContext.textFile(path_estructura).map(x => x.split(";")).collect()
    return (metadata_maestra, metadata_estructuras)
  }

  def load_metadata_csv_hdfs(spark: SparkSession, path_maestra: String, path_estructura: String): (Array[Array[String]], Array[Array[String]]) = {
    import spark.implicits._
    val metadata_maestra = spark.sql("SELECT * FROM %s".format(path_maestra)).map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    val metadata_estructuras = spark.sql("SELECT * FROM %s".format(path_estructura)).map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    return (metadata_maestra, metadata_estructuras)
  }


  def load_metadata_kudu(spark: SparkSession, kudu_master: String, path_maestra: String, path_estructura: String): (Array[Array[String]], Array[Array[String]]) = {
    import spark.implicits._
    val metadata_maestra = spark.read.format("org.apache.kudu.spark.kudu").options(Map("kudu.master" -> kudu_master, "kudu.table" -> path_maestra)).kudu.map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    val metadata_estructuras = spark.read.format("org.apache.kudu.spark.kudu").options(Map("kudu.master" -> kudu_master, "kudu.table" -> path_estructura)).kudu.map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    return (metadata_maestra, metadata_estructuras)
  }

  def load_metadata_gcp(clientRead: com.google.cloud.bigquery.BigQuery, dataSet: String, proyectoGcp: String, metadataMaestra: String, metadataEstructuras: String, identificador: String, spark: org.apache.spark.sql.SparkSession): (Array[String], Array[String], Array[String], Array[String], org.apache.spark.sql.DataFrame, Array[String]) = {
    val queryConfigTableMaestra = QueryJobConfiguration
      .newBuilder("SELECT TO_JSON_STRING(t) FROM `%s.%s.%s` AS t order by id_parametrizacion asc"
        .format(proyectoGcp, dataSet, metadataMaestra))
      .setUseLegacySql(false)
      .build()
    val resultsTableMaestra = clientRead.query(queryConfigTableMaestra)
    val listaTablaMaestra = ListBuffer[String]()

    for (row: FieldValueList <- resultsTableMaestra.iterateAll()) {
      for (vae <- row) {
        listaTablaMaestra += vae.getValue.toString
      }
    }

    import spark.implicits._

    val listTableMaestra = listaTablaMaestra.toDS()
    var dfMaestra = spark.read.json(listTableMaestra)
    dfMaestra = dfMaestra.where(col("identificador") === identificador).select("estructura", "base_datos", "tabla", "path_clasificador", "plataforma")

    val estructura: Array[String] = dfMaestra.select("estructura").map(f => f.getString(0)).collect()
    val base_datos: Array[String] = dfMaestra.select("base_datos").map(f => f.getString(0)).collect()
    val tabla: Array[String] = dfMaestra.select("tabla").map(f => f.getString(0)).collect()
    val path_identificador: Array[String] = dfMaestra.select("path_clasificador").map(f => f.getString(0)).collect()
    val flag_cambio: Array[String] = dfMaestra.select("plataforma").map(f => f.getString(0)).collect()

    // Consultar y traer metadata estructuras GCP
    val queryConfigTableEstructuras = QueryJobConfiguration
      .newBuilder("SELECT TO_JSON_STRING(t) FROM `%s.%s.%s` AS t"
        .format(proyectoGcp, dataSet, metadataEstructuras))
      .setUseLegacySql(false)
      .build()
    val resultsTableEstructuras = clientRead.query(queryConfigTableEstructuras)
    val listaTablaEstructuras = ListBuffer[String]()

    for (row: FieldValueList <- resultsTableEstructuras.iterateAll()) {
      for (vae <- row) {
        listaTablaEstructuras += vae.getValue.toString
      }
    }

    val listTableEstructuras = listaTablaEstructuras.toDS()
    var dfEstructura = spark.read.json(listTableEstructuras)
    return (estructura, path_identificador, base_datos, tabla, dfEstructura, flag_cambio)
  }

  def get_filtrar_estructura(dfEstructura: org.apache.spark.sql.DataFrame, estructura: String, spark: org.apache.spark.sql.SparkSession): (Array[String], Array[String], Array[String]) = {
    import spark.implicits._
    var df_estructuras_gcp = dfEstructura.where(col("estructura") === estructura).select("paths", "nombre_columna", "tipo_dato")
    //Utils.printlog(" == Cantidad de filas del dataframe de estructuras " + df_estructuras_gcp.count().toString)

    val paths: Array[String] = df_estructuras_gcp.select("paths").map(f => f.getString(0)).collect()
    val column_name: Array[String] = df_estructuras_gcp.select("nombre_columna").map(f => f.getString(0)).collect()
    val column_type: Array[String] = df_estructuras_gcp.select("tipo_dato").map(f => f.getString(0)).collect()
    return (paths, column_name, column_type)
  }

  def BigqueryWrite(df: org.apache.spark.sql.DataFrame, projectId: String, datasetName: String, tableName: String, credentials: GoogleCredentials, client: BigQueryWriteClient): Unit = {
    var dfBigQuery = df
    printlog("INFO: BQ: Iniciando proceso de escritura en bigquery")

    for (i <- dfBigQuery.schema.fields) {
      if (i.dataType == TimestampType) {
        dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(DoubleType))
        dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name) * 1000000)
        dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(LongType))
      }
    }
    Utils.printlog("INFO: BQ: DataFrame BigQuery creado correctamente.")

    val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
    val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
    val createWriteStreamRequest: CreateWriteStreamRequest =
      CreateWriteStreamRequest.newBuilder()
        .setParent(parentTable.toString)
        .setWriteStream(stream)
        .build()
    val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)

    val writer: JsonStreamWriter = JsonStreamWriter
      .newBuilder(writeStream.getName, writeStream.getTableSchema)
      .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
      .build()
    var rangeRecords = 500
    var countDf = dfBigQuery.count()
    Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
    var numPartitions = (countDf / rangeRecords).toInt

    dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
    val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
    dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))

    for (i <- 0 to numPartitions) {
      var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
      if (newDf.count() > 0) {
        Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
        newDf = newDf.drop(col("Index"))
        newDf = newDf.drop(col("repetidosXX"))

        val dfList = newDf.toJSON.collectAsList().toString
        var jsonArr: JSONArray = new JSONArray(dfList)

        val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
        val response: AppendRowsResponse = future.get()
        Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
      }
    }

    val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
      .newBuilder()
      .setName(writeStream.getName)
      .build()
    client.finalizeWriteStream(finalizeWriteStreamRequest)

    writer.close()
  }

  def build_query(json_paths: Array[String], column_name: Array[String]): String = {
    //CAST ( expression AS data_type
    var arg_jur = "SELECT indice, fecha_hora_kafka, " + json_paths(0).toString + " AS " + column_name(0)
    for (x <- 1 to json_paths.length - 1) {
      arg_jur = arg_jur + ", " + json_paths(x).toString + " AS " + column_name(x)
    }
    arg_jur = arg_jur + " FROM Data"
    //println("Query construida ----> %s".format(arg_jur))
    return (arg_jur)
  }

  //"SELECT * FROM DataIN WHERE %s = '%s'"
  def build_query_filters(path_identificador: String): String = {
    var dato = path_identificador.split("&")
    var path_id = dato(0)
    var dato_id = dato(1)
    var arg = "SELECT * FROM DataIN WHERE " + path_id.toString + " = " + dato_id.toString
    for (x <- 1 to (dato.length - 1) / 2) {
      path_id = dato(x)
      dato_id = dato(x)
      //arg = arg + "," + json_paths(x).toString + " AS " + column_name(x)
    }
    arg = arg + " FROM Data"
    return (arg)
  }

  def get_maestra(identificador: String, metadata_maestra: Array[Array[String]]): (Array[String], Array[String], Array[String], Array[String], Array[String]) = {
    var estructura = for (item <- metadata_maestra if item(1) == identificador) yield item(2)
    var path_identificador = for (item <- metadata_maestra if item(1) == identificador) yield item(3)
    var base_datos = for (item <- metadata_maestra if item(1) == identificador) yield item(4)
    var tabla = for (item <- metadata_maestra if item(1) == identificador) yield item(5)
    var flag_cambio = for (item <- metadata_maestra if item(1) == identificador) yield item(7)

    return (estructura, path_identificador, base_datos, tabla, flag_cambio)
  }

  def get_estructuras(estructura: String, metadata_estructuras: Array[Array[String]]): (Array[String], Array[String], Array[String]) = {
    val json_path = for (item <- metadata_estructuras if item(4) == estructura) yield item(1)
    val nombre_Columna = for (item <- metadata_estructuras if item(4) == estructura) yield item(2)
    val tipo_dato = for (item <- metadata_estructuras if item(4) == estructura) yield item(3)
    return (json_path, nombre_Columna, tipo_dato)
  }

  def cast_df(df: org.apache.spark.sql.DataFrame, list_names: Array[String], list_types: Array[String], time_zone: String): org.apache.spark.sql.DataFrame = {
    if (list_names.length == list_types.length) {
      var df_cast: org.apache.spark.sql.DataFrame = df
      var tipo: DataType = StringType
      for (x <- 0 to (list_names.length - 1)) {
        //if (log_level=="INFO"|| log_level=="DEBUG" || log_level=="OUTPUT" ) {printlog(" Lista de tipos : " +list_types(x))}
        if (list_types(x) == "Timestamp_2") {
          df_cast = df_cast.withColumn(list_names(x), date_format(to_timestamp(col(list_names(x)), "yyyy/MM/dd HH:mm:ss"), "yyyy-MM-dd HH:mm:ss"))
            .withColumn(list_names(x), col(list_names(x)).cast(TimestampType))
        }
        if (list_types(x) == "Timestamp") {
          //df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(StringType))
          //df_cast = df_cast.withColumn(list_names(x), regexp_replace(col(list_names(x)), "-[0-9]+:[0-9]+", ""))
          //df_cast = df_cast.withColumn(list_names(x), regexp_replace(col(list_names(x)), "T", " "))
          //df_cast = df_cast.withColumn(list_names(x), from_utc_timestamp(col(list_names(x)), time_zone))
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(TimestampType))
          //DF_final = DF_final.withColumn("fecha_hora_kudu", from_utc_timestamp($"fecha_hora_kudu", time_zone))
        }
        if (list_types(x) == "String") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(StringType))
        }
        if (list_types(x) == "Int") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(IntegerType))
        }
        if (list_types(x) == "Double") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(DoubleType))
        }
        if (list_types(x) == "Bigint") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(LongType))
        }
      }
      return (df_cast)
    } else {
      //println("Error en casteo: La cantidad de columnas generadas no es igual a la cantidad de nombres parametrizados")
      return (df)
    }
  }

  def addColumnIndex(sparkContext: org.apache.spark.sql.SQLContext, df: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame = {
    sparkContext.createDataFrame(df.rdd.zipWithIndex.map { case (row, index) => Row.fromSeq(row.toSeq :+ index) },
      StructType(df.schema.fields :+ StructField("index", LongType, false)))
  }

  def kuduWrite(df: org.apache.spark.sql.DataFrame, kudu_master: String, kuduTable: String, log_level: String): Boolean = {
    try {
      if (log_level == "DEBUG") {
        printlog(" INFO StreamingX: Writing data to kudu")
      }
      df.write.format("org.apache.kudu.spark.kudu").options(Map("kudu.master" -> kudu_master, "kudu.table" -> kuduTable)).mode("append").save()
      if (log_level == "INFO" || log_level == "DEBUG" || log_level == "OUTPUT") {
        printlog(" INFO StreamingX: Successfully written: " + df.count() + " records")
      }
      return true
    } catch {
      case exception: Exception =>
        if (log_level == "INFO" || log_level == "DEBUG" || log_level == "OUTPUT") {
          printlog(" ERROR StreamingX: Error writing: " + df.count() + " records to kudu.")
        }
        if (log_level == "DEBUG") {
          System.err.println(exception)
        }
        return false
    }
  }

  def hasColumn(df: DataFrame, path: String) = Try(df(path)).isSuccess

  def paths_revise(df: org.apache.spark.sql.DataFrame, paths: Array[String], column_name: Array[String], column_type: Array[String]): (Array[String], Array[String], Array[String]) = {
    var new_paths = Array[String]()
    var new_names = Array[String]()
    var new_types = Array[String]()
    for (x <- 0 to paths.length - 1) {
      if (hasColumn(df, paths(x).replaceAll("[0-9]]", "").replace("[", "")) == true) {
        new_paths = new_paths :+ paths(x)
        new_names = new_names :+ column_name(x)
        new_types = new_types :+ column_type(x)
      }
      else {
        //println ("El path no encontrado es: %s".format(paths(x)))
      }
    }
    return (new_paths, new_names, new_types)
  }

  def dividir_columna(df: org.apache.spark.sql.DataFrame, capacidad: Int, list_name_div: List[String], col_name_div: String): org.apache.spark.sql.DataFrame = {
    var df_test = df.select(col("*"), substring(col(col_name_div), 1, capacidad - 1).as(list_name_div(0)))
    for (s <- 1 to (list_name_div.length - 1)) {
      df_test = df_test.select(col("*"), substring(col(col_name_div), capacidad * s, capacidad - 1).as(list_name_div(s)))
    }
    df_test = df_test.drop(col_name_div)
    return (df_test)
  }

  def kinit(usuario_kerberos: String): Boolean = {
    val cmd = "kinit %s -kt %s.keytab".format(usuario_kerberos, usuario_kerberos)
    val output = cmd.!!
    printlog("  Kinit %s".format(usuario_kerberos))
    return true
  }
}


