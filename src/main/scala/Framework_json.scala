import com.google.api.core.ApiFuture
import com.google.api.gax.core.FixedCredentialsProvider
import com.google.auth.oauth2.{GoogleCredentials, ServiceAccountCredentials}
import com.google.cloud.bigquery.BigQueryOptions
import com.google.cloud.bigquery.storage.v1._
import com.google.cloud.storage.{BlobId, BlobInfo, StorageOptions}
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.streaming.kafka010.ConsumerStrategies.Subscribe
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010._
import org.apache.spark.streaming.{Milliseconds, StreamingContext, Time}
import org.json.JSONArray

import java.io.{File, FileInputStream}
import java.sql.Timestamp
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.ExecutionException


object Framework_json {
  def main(args: Array[String]) {
    if (args.length < 1) {
      System.err.println(
        """
				|Uso: streamingX <brokers> <topico>
				|  <topico> Topico Kafka a consumir
				|
			""".stripMargin)
      System.exit(1)
    }
    val topicSet: Set[String] = Set(args(0))

    // ---------------------- Inicializar Variables -----------------------
    val (log_level, spark_master, path_maestra, path_estructura, particiones_bq, kudu_master, ss_batch_secs, spark_log_level, brokers, group_id, security, sasl_mechanism, identificador, capacidad, list_name_div, col_name_div, time_zone, usuario_kerberos, key, project_id, base_de_datos, data_set_metadata) = StreamingInit.configInit()
    val (name_bucket, ruta_bucket) = StreamingInit.configInit2()
    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Variables inicializadas")
    }
    if (log_level == "INFO" || log_level == "DEBUG") {
      Utils.printlog(" INFO StreamingX: Inicio del proceso, topico(s) a consumir: " + args(0))
    }

    Utils.kinit(usuario_kerberos) // kinit

    // ---------------------- Credenciales de Google(Archivo) -------------------------

    val credentialsPath = new File(key + ".json")
    var credentials: GoogleCredentials = null

    val serviceAccountStream = new FileInputStream(credentialsPath)
    credentials = ServiceAccountCredentials.fromStream(serviceAccountStream)

    // ------------------------ Iniciar sesion y contexto de spark --------------------------

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Iniciando session spark")
    }

    val spark = SparkSession.builder.master(spark_master).getOrCreate()

    spark.sparkContext.setLogLevel(spark_log_level)

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Spark iniciado correctamente")
    }

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Iniciando contexto de spark")
    }

    import spark.implicits._


    val sc = spark.sparkContext
    val sqlContext = new org.apache.spark.sql.SQLContext(sc)

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Session y contexto de spark creado")
    }

    // ----------------------- Inicializando SparkStreaming -------------------------

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Inicializando SparkStreaming")
    }
    val streamingContext = new StreamingContext(spark.sparkContext, Milliseconds(ss_batch_secs.toLong))
    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: SparkStreaming iniciado correctamente")
    }
    val kafkaParams = Map[String, Object](
      "bootstrap.servers" -> brokers,
      "security.protocol" -> security,
      "sasl.mechanism" -> sasl_mechanism,
      "sasl.kerberos.service.name" -> "kafka",
      "auto.offset.reset" -> "latest",
      "key.deserializer" -> classOf[StringDeserializer],
      "value.deserializer" -> classOf[StringDeserializer],
      "group.id" -> group_id,
      "enable.auto.commit" -> (false: java.lang.Boolean)
    )

    // ------------------------- Inicializando Google Stream Writer ---------------------------

    val creden: BigQueryWriteSettings = BigQueryWriteSettings.newBuilder().setCredentialsProvider(FixedCredentialsProvider.create(credentials)).build()
    val client: BigQueryWriteClient = BigQueryWriteClient.create(creden)

    val projectId: String = project_id //"trazabilidadprodservmovil-lab"
    val datasetName: String = base_de_datos //"streaming"

    // ======================= Inicializando Kafka Streaming ==================================

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Inicializando Kafka Streaming")
    }
    val messages = KafkaUtils.createDirectStream[String, String](streamingContext, PreferConsistent, Subscribe[String, String](topicSet, kafkaParams))
    if (log_level == "INFO" || log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Kafka Streaming iniciado correctamente")
    }

    // ----------------------- Inicando Metadata ---------------------

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Empezando a leer metadata")
    }
//    val (metadata_maestra, metadata_estructuras) = Utils.load_metadata_kudu(spark, kudu_master, path_maestra, path_estructura)
//
//    if (log_level == "DEBUG") {
//      Utils.printlog(" DEBUG: Get_maestra IDENTIFICADOR: %s".format(identificador))
//    }
//
//    val (estructura, path_identificador, base_datos, tabla, flag_cambio) = Utils.get_maestra(identificador, metadata_maestra)
//
//    if (log_level == "INFO" || log_level == "DEBUG") {
//      Utils.printlog(" DEBUG StreamingX: Metadata iniciada correctamente")

    // Iniciando a leer metadata de GCP
    Utils.printlog(" Iniciando a leer metadata GCP")

    val dataSet: String = data_set_metadata
    val proyectoGcp: String = project_id
    val metadataMaestra: String = path_maestra
    val metadataEstructuras: String = path_estructura

    // Crear cliente de lectura para leer de GCP
    val credentialRead = key + ".json"
    val clientRead = BigQueryOptions.newBuilder()
      .setCredentials(ServiceAccountCredentials.fromStream(new FileInputStream(credentialRead)))
      .setProjectId(proyectoGcp).build().getService

    Utils.printlog(" BigQueryClient Iniciado correctamente ==> " + clientRead.toString)

    // Descomentar para leer meteada desde kudu
    //val (estructura, path_identificador, base_datos, tabla, flag_cambio) = Utils.get_maestra(identificador, metadata_maestra)

    // Leer metadata Gcp
    var (estructura, path_identificador, base_datos, tabla, dfEstructura, flag_cambio) = Utils.load_metadata_gcp(clientRead, dataSet, proyectoGcp, metadataMaestra, metadataEstructuras, identificador, spark)

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Get_maestra IDENTIFICADOR: %s".format(identificador))
    }

    if (log_level == "INFO" || log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Metadata iniciada correctamente")

      // ======================= Inicializando el streaming de Jsons ==================================

      if (log_level == "INFO" || log_level == "DEBUG") {
        Utils.printlog(" DEBUG StreamingX: Listo para recibir")
      }

      messages.foreachRDD { (rdd: RDD[ConsumerRecord[String, String]], t: Time) =>

        if (!rdd.isEmpty()) {

          var saved: Boolean = true
          val offsetRanges = rdd.asInstanceOf[HasOffsetRanges].offsetRanges

          try {

            // ======================= Inicializando la creacion del batch ==================================

            val json_record = rdd.map(record => (record.value()).toString.replaceAll("^[a-zA-Z0-9:	]+\\{", "\\{"))
            var df_json = spark.read.json(json_record)
            //================= NUEVA LINEA
            if (df_json.columns.contains("body")) {
              Utils.printlog("prueba body")
              df_json = df_json.select("body")
            } else {
              Utils.printlog("prueba no body")
              df_json = df_json
            }
            // ===============================
            df_json = Utils.addColumnIndex(spark.sqlContext, df_json)
            df_json = df_json.withColumn("indice", col("index").cast(IntegerType)).withColumn("fecha_hora_kafka", lit(new Timestamp(t.milliseconds)))
            df_json = df_json.withColumn("fecha_hora_kafka", from_utc_timestamp($"fecha_hora_kafka", time_zone))

            if (log_level == "DEBUG") {
              Utils.printlog(" DEBUG: Mensaje nuevo! Cantidad de tramas en StreamingBatch: %s".format(df_json.count()))
            }

            df_json.createOrReplaceTempView("DataIN")

            for (x <- 0 to estructura.length - 1) {

//              val (json_paths, column_name, column_type) = Utils. (estructura(x), metadata_Estructuras)
              //Filtrar Metadata
              var (json_paths, column_name,column_type) = Utils.get_filtrar_estructura(dfEstructura, estructura(x), spark)

              Utils.printlog(" DEBUG: Metadata Estructuras filtrada correctamente")

              val kuduTable: String = "impala::%s.%s".format(base_datos(x), tabla(x))
              val query_prefiltro = path_identificador(x)
              val DF_Temporal = spark.sql(query_prefiltro)

              if (log_level == "DEBUG") {
                Utils.printlog(" DEBUG: Filtro para tabla en: %s, Cantidad de tramas: %s".format(tabla(x), DF_Temporal.count()))
              }

              if (DF_Temporal.count() > 0) {

                val (new_paths, new_names, new_types) = Utils.paths_revise(DF_Temporal, json_paths, column_name, column_type)
                val query = Utils.build_query(new_paths, new_names)
                DF_Temporal.createOrReplaceTempView("Data")
                val DF_query = spark.sql(query)
                val DF_casteado = Utils.cast_df(DF_query, new_names, new_types, time_zone)
                var DF_final = DF_casteado.withColumn("fecha_hora_kudu", current_timestamp())

                // -------------- Dataframe Final primera parte ---------------

                DF_final = DF_final.withColumn("fecha_hora_operacion", col("fecha_hora_operacion").cast(StringType))
                DF_final = DF_final.withColumn("periodo", regexp_replace(col("fecha_hora_operacion"), "\\.[0-9]+", ""))
                DF_final = DF_final.withColumn("periodo", regexp_replace(col("fecha_hora_operacion"), " [0-9]+:[0-9]+:[0-9]+", ""))
                DF_final = DF_final.withColumn("periodo", regexp_replace(col("periodo"), "-", ""))
                DF_final = DF_final.withColumn("periodo", col("periodo").cast("int"))

                DF_final = DF_final.withColumn("fecha_hora_operacion", col("fecha_hora_operacion").cast(TimestampType))
                DF_final = DF_final.withColumn("fecha_hora_operacion", from_utc_timestamp($"fecha_hora_operacion", time_zone))
                DF_final = DF_final.withColumn("fecha_hora_kudu", from_utc_timestamp($"fecha_hora_kudu", time_zone))

                // ------------------ Dataframe Final estructurado correctamente ------------------

                if (Utils.hasColumn(DF_final, col_name_div) == true) {
                  DF_final = Utils.dividir_columna(DF_final, capacidad.toInt, list_name_div, col_name_div)
                }

                val plataforma_escritura: String = "bigquery"

                if (plataforma_escritura != "kudu" && plataforma_escritura != "bigquery" && plataforma_escritura != "kudu-bigquery") {
                  Utils.printlog(" INFO: El valor de la plataforma en la metadata maestra es inválido. " + plataforma_escritura)
                }
                if (plataforma_escritura == "bigquery") {
                  Utils.printlog(" INFO: Escritura en BigQuery")

                  val tableName: String = tabla(x)

                  try {
                    // Escritura a bigquery
                    Utils.BigqueryWrite(DF_final, projectId, datasetName, tableName, credentials, client)
                    messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
                  } catch {
                    case e: ExecutionException => Utils.printlog(" INFO: Error al escribir las filas a BigQuery. \n" + e.toString)
                      //TODO escbir en el storage los logs que no se carguen por error processing service
                      Utils.printlog(" INFO: Iniciando conexión al storage para guardar los logs no cargados.")

                      val credentialStorage = new File(f"$key%s.json")
                      val serviceAccountStreamStorage = new FileInputStream(credentialStorage)
                      val credentials = ServiceAccountCredentials.fromStream(serviceAccountStreamStorage)
                      val storage = StorageOptions.newBuilder.setCredentials(credentials).setProjectId(projectId).build.getService()

                      Utils.printlog(" Conexión al storage generada correctamente " + storage.toString)

                      var logsCargar: String = ""
                      val count = json_record.count()
                      var limite = 0

                      for (x <- json_record.collect()) {
                        //Utils.printlog("Log a guardar " + x)
                        logsCargar = logsCargar + x
                        limite = limite + 1
                        if (limite == count) {
                          val now = LocalDateTime.now
                          val time_xml = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmssSSS").format(now)
                          val carpeta = DateTimeFormatter.ofPattern("yyyyMMdd").format(now)
                          val objectName = ruta_bucket + carpeta + "/" + time_xml + ".json"
                          //val bucketName: String = "mbaas-logs-reprocesos"
                          val bucketName: String = name_bucket // nombre del bucket que se agrega desde el config
                          val blobId = BlobId.of(bucketName, objectName)
                          val blobInfo = BlobInfo.newBuilder(blobId).setContentType("text/plain").build()
                          import java.nio.charset.StandardCharsets
                          val blob = storage.create(blobInfo, logsCargar.getBytes(StandardCharsets.UTF_8))

                          Utils.printlog(" INFO: Logs agegrados correctamente en el Storage." + blob.toString())
                        }
                      }

                  }
                }
              }
            }
          }
          catch {
            case exception: Exception =>
              if (log_level == "INFO" || log_level == "DEBUG") {
                Utils.printlog(" ERROR StreamingX: Error processing stream.")
              }
              if (log_level == "DEBUG") {
                System.err.println(exception)
              }
          }
        }
      }
      streamingContext.start()
      streamingContext.awaitTermination()
    }
  }
}
