
# Reporte de Arquitectura y Análisis de Negocio: Framework_Streaming_SUPERAPP_JSON

## 1. CONTEXTO DE NEGOCIO

**Problema de Negocio Resuelto:**
El sistema aborda la necesidad de procesar y estructurar grandes volúmenes de datos en formato JSON, que llegan en tiempo real desde diversas fuentes a través de un bus de mensajería (Kafka). Su principal función es transformar estos datos semi-estructurados en un formato tabular y enriquecido, listo para ser consumido por sistemas de análisis y business intelligence. Resuelve el problema de la ingesta de datos heterogéneos, donde la estructura del JSON puede variar y necesita ser validada, aplanada y almacenada de manera consistente.

**Propuesta de Valor Principal:**
La propuesta de valor es ofrecer un *framework de ingesta de datos flexible y escalable*. En lugar de tener lógica de transformación hardcodeada, el sistema se basa en metadatos externos para interpretar y procesar los JSON. Esto permite que el negocio pueda añadir nuevos tipos de datos o modificar estructuras existentes sin necesidad de redesplegar el código, simplemente actualizando los metadatos. Esto se traduce en agilidad, reducción de costos de mantenimiento y una mayor capacidad de adaptación a nuevas necesidades de negocio.

**Modelo de Ingresos Implícito:**
El modelo parece ser de uso interno, diseñado para una organización que necesita centralizar y procesar datos de sus operaciones. No es un SaaS de cara al público, sino una pieza de infraestructura de datos. El valor se mide en la eficiencia operacional que genera y en la habilitación de nuevas capacidades analíticas que soportan la toma de decisiones.

**Segmento de Clientes:**
El cliente es interno (B2B o B2E - Business to Employee). Los usuarios finales son los equipos de datos, analistas de negocio y científicos de datos que necesitan acceso a datos limpios y estructurados en un data warehouse (BigQuery) para generar reportes, dashboards y modelos predictivos.

## 2. ARQUITECTURA TÉCNICA BACKEND

**Stack Tecnológico Principal:**
- **Lenguaje:** Scala 2.11
- **Frameworks:** Apache Spark 2.4.0 (Spark Streaming y Spark SQL)
- **Servidores de Mensajería:** Apache Kafka
- **Bases de Datos (Destino):** Google BigQuery
- **Bases de Datos (Metadatos):** Google BigQuery (anteriormente Kudu)
- **Almacenamiento (Errores):** Google Cloud Storage
- **Orquestación/Build:** sbt (Simple Build Tool)

**Patrón Arquitectónico:**
El sistema sigue un patrón de **arquitectura de streaming basada en eventos (Event-Driven Streaming Architecture)**. Es un sistema de procesamiento de datos en tiempo real que reacciona a los mensajes que llegan a un tópico de Kafka. Aunque el código está en un solo módulo, su diseño desacoplado (separando la lógica de negocio de la de procesamiento) lo acerca a una mentalidad de "microservicio de datos", aunque técnicamente sea un monolito desplegable.

**Flujo de Datos Crítico:**
1. Un sistema externo produce un mensaje JSON y lo publica en un tópico de Kafka.
2. La aplicación Spark Streaming consume el mensaje en un micro-batch.
3. Se cargan los metadatos desde BigQuery para saber cómo procesar el JSON.
4. Se aplica un filtro inicial para identificar el tipo de evento y a qué tabla de destino corresponde.
5. Se utiliza una consulta dinámica para aplanar la estructura del JSON y extraer los campos relevantes según los metadatos.
6. Los datos extraídos se convierten a los tipos de datos correctos (casting).
7. El DataFrame resultante se escribe en la tabla correspondiente en Google BigQuery.
8. Si la escritura falla, el JSON original se guarda en Google Cloud Storage para su posterior análisis o reprocesamiento.

**Componentes Core del Backend:**
- `Framework_json.scala`: Es el **controlador principal (Driver)**. Orquesta todo el proceso: inicializa Spark, se conecta a Kafka, lee los micro-batches y coordina la transformación y escritura.
- `StreamingInit.scala`: Actúa como el **gestor de configuración**. Carga todos los parámetros de entorno desde un archivo `config.json`, desacoplando la configuración del código.
- `Utils.scala`: Es la **librería de lógica de negocio y de datos**. Contiene las funciones para cargar metadatos, construir las queries de transformación, realizar el casting de tipos y escribir en los sistemas de destino (BigQuery y GCS).

## 3. DOMINIO DE NEGOCIO Y LÓGICA

**Entidades Principales:**
- **`Evento` (implícito en el JSON):** La unidad fundamental de datos. Cada JSON representa un evento de negocio (ej. una transacción, un log de sistema, una interacción de usuario).
- **`MetadatosMaestra`:** Define qué hacer con un tipo de evento. Contiene reglas para identificar el evento (`path_clasificador`) y mapearlo a una estructura y tabla de destino.
- **`MetadatosEstructura`:** Define el schema de un evento. Contiene los `paths` dentro del JSON, el nombre de la columna final (`nombre_columna`) y el tipo de dato (`tipo_dato`).

**Reglas de Negocio Identificadas:**
- **Clasificación de eventos:** El sistema utiliza la configuración `path_identificador` para filtrar los JSONs entrantes y decidir qué conjunto de reglas de transformación aplicar.
  - *Ejemplo de código (`Framework_json.scala`):* `val DF_Temporal = spark.sql(query_prefiltro)`
- **Mapeo dinámico de campos:** La correspondencia entre los campos del JSON y las columnas de la tabla de BigQuery no está en el código, sino en los metadatos.
  - *Ejemplo de código (`Utils.scala`):* `def build_query(json_paths: Array[String], column_name: Array[String]): String`
- **Casting de tipos:** El sistema asegura la integridad de los datos convirtiendo cada campo al tipo especificado en los metadatos.
  - *Ejemplo de código (`Utils.scala`):* `def cast_df(...)`
- **Manejo de errores:** Si un JSON no puede ser procesado y escrito en BigQuery, no se descarta. Se archiva en GCS, lo que indica una regla de negocio de "no perder datos".
  - *Ejemplo de código (`Framework_json.scala`):* `catch { case e: ExecutionException => ... }`

**Procesos de Negocio Automatizados:**
- **Ingesta de datos en tiempo real:** El principal proceso es la automatización de la recolección y estructuración de datos para que estén disponibles para análisis en cuestión de segundos o minutos.
- **Validación y estructuración de datos:** Asegura que los datos que llegan al data warehouse son consistentes y cumplen con un schema definido, mejorando la calidad del dato.
- **Archivo de datos fallidos:** Automatiza la gestión de errores para permitir un análisis posterior de la causa raíz o un reprocesamiento manual/automático.

## 4. GESTIÓN DE DATOS

**Modelo de Datos:**
El modelo de datos es un **esquema en estrella (star schema)** implícito. Los JSONs entrantes representan "hechos" (facts) que ocurren en el negocio, y al ser estructurados y almacenados en BigQuery, pueden ser cruzados con tablas de "dimensiones" para un análisis más profundo.

**Estrategia de Persistencia:**
- **Destino Principal:** Google BigQuery (Base de datos columnar analítica), lo que indica que el objetivo es el análisis de grandes volúmenes de datos (OLAP).
- **Persistencia de Errores:** Google Cloud Storage (Almacenamiento de objetos) para guardar los datos crudos que fallaron.
- **Metadatos:** Google BigQuery.

**Patrones de Acceso a Datos:**
El sistema utiliza un enfoque similar al **patrón Repository** o **DAO (Data Access Object)**, donde las funciones en `Utils.scala` encapsulan la lógica para interactuar con las fuentes de datos (leer metadatos de BigQuery, escribir datos en BigQuery). Esto separa la lógica de negocio de la de acceso a datos.

**Consultas Críticas para el negocio:**
La consulta más crítica no es de lectura, sino de **transformación**. La función `build_query` en `Utils.scala` genera dinámicamente una consulta Spark SQL que es el corazón de la lógica de negocio, ya que define cómo se pasa de un JSON crudo a una fila estructurada.

## 5. API Y CONTRATOS

**Tipo de API:**
El sistema no expone una API REST o GraphQL. Su contrato de entrada está definido por:
1. La **configuración del tópico de Kafka** al que se suscribe.
2. La **estructura esperada de los JSONs** que consume.

**Endpoints Clasificados por Dominio:**
No aplica en el sentido tradicional de API REST. Sin embargo, se puede pensar en cada `identificador` configurado en los metadatos como un "endpoint lógico" que procesa un tipo específico de evento.

**Esquemas de Request/Response más importantes:**
- **Request (Entrada):** Un string en formato JSON. Su esquema es variable y se define externamente.
- **Response (Salida):** Una fila en una tabla de BigQuery, cuyo esquema está definido en los `MetadatosEstructura`.

## 6. INTEGRACIONES EXTERNAS

**Servicios de Terceros:**
- **Google BigQuery:** Para almacenamiento de datos a largo plazo y metadatos.
- **Google Cloud Storage:** Para el archivo de mensajes fallidos.
- **Apache Kafka:** Como bus de mensajería para la ingesta de datos.
- **Kerberos:** Para autenticación en el clúster (implícito en la configuración de Kafka y kinit).

**APIs Consumidas y su propósito de negocio:**
- **Google BigQuery Storage Write API:** Para escribir datos en BigQuery de forma eficiente y en streaming.
- **Google Cloud Storage API:** Para guardar objetos (archivos JSON) en un bucket.
- **Kafka Consumer API:** Para leer mensajes del tópico.

**Protocolos de Comunicación:**
- **Kafka Protocol:** Para la comunicación con el clúster de Kafka.
- **HTTP/gRPC:** Para la comunicación con las APIs de Google Cloud.

## 7. ASPECTOS OPERATIVOS Y ESCALABILIDAD

**Manejo de Transacciones Críticas:**
El sistema maneja la atomicidad a nivel de micro-batch. La escritura en BigQuery parece ser transaccional para el lote de datos que se está procesando. El `commitAsync` a Kafka asegura que el offset solo se avanza si el lote se procesó (o se manejó el error), evitando la pérdida de datos.

**Estrategia de Autenticación/Autorización:**
- Utiliza **credenciales de cuenta de servicio de Google Cloud** (un archivo JSON) para autenticarse con los servicios de Google (BigQuery, GCS).
- Utiliza **Kerberos** para la autenticación con Kafka (`sasl_mechanism` y `kinit`).

**Mecanismos de Cache para performance:**
No se observan mecanismos de cache explícitos en el código. Sin embargo, Spark por sí mismo realiza optimizaciones y caching de RDDs/DataFrames en memoria.

**Consideraciones de Seguridad implementadas:**
- **Gestión de credenciales:** Las credenciales no están hardcodeadas, sino que se leen de archivos externos, lo que es una buena práctica.
- **Comunicación segura con Kafka:** La configuración `security.protocol` indica que la comunicación con Kafka está securizada.

## 8. ANÁLISIS DEL FLUJO DE VALOR

**Ejemplo específico 1:**
* **"Cuando un usuario realiza una transacción en la super-app, se genera un JSON que viaja por Kafka. El sistema lo consume, lo identifica como 'evento de transacción' usando los metadatos, extrae el monto, el ID de usuario y la fecha, y lo escribe en la tabla `transacciones` de BigQuery. Esto genera valor al permitir que el equipo de finanzas analice el flujo de ingresos en tiempo real."**

**Ejemplo específico 2:**
* **"El proceso de ingesta de un nuevo tipo de log (ej. 'log de errores de login') no requiere un cambio en el código. El equipo de datos simplemente añade una nueva entrada en la `MetadatosMaestra` con un nuevo `identificador` y define su estructura en `MetadatosEstructura`. El framework automáticamente comenzará a procesar estos nuevos eventos, demostrando la agilidad y el valor de la arquitectura basada en metadatos."**

## 9. MÉTRICAS DE NEGOCIO SOPORTADAS

**¿Qué datos se recolectan para negocio?**
Se recolectan datos de eventos en tiempo real. La naturaleza de estos datos es genérica y depende de lo que se envíe por Kafka (transacciones, logs, clics de usuario, etc.).

**¿Qué reportes o analytics habilita?**
Habilita la creación de:
- **Dashboards en tiempo real:** Sobre la salud del negocio o la operación.
- **Análisis de comportamiento de usuario:** Si los eventos son interacciones de usuario.
- **Sistemas de alerta:** Basados en patrones anómalos en los datos.
- **Modelos de Machine Learning:** Que se re-entrenan con datos frescos.

**¿Cómo se miden transacciones exitosas/fallidas?**
- **Exitosas:** Se pueden contar las filas escritas en BigQuery para un período de tiempo.
- **Fallidas:** Se pueden contar los archivos guardados en Google Cloud Storage. Esto permite medir la calidad de los datos de origen.

## 10. EVALUACIÓN TÉCNICO-COMERCIAL

**Fortalezas Arquitectónicas para escalar el negocio:**
- **Flexibilidad basada en metadatos:** Es la mayor fortaleza. Permite al negocio adaptarse rápidamente a nuevos requerimientos de datos sin intervención del equipo de desarrollo.
- **Escalabilidad horizontal de Spark:** La elección de Spark Streaming permite procesar mayores volúmenes de datos simplemente añadiendo más nodos al clúster.
- **Desacoplamiento con Kafka:** El uso de Kafka permite que los sistemas productores de datos y el sistema de procesamiento evolucionen de forma independiente.

**Puntos Débiles que podrían limitar crecimiento:**
- **Gestión de metadatos:** Si la cantidad de tipos de eventos crece mucho, la gestión de los metadatos en tablas de BigQuery podría volverse compleja y propensa a errores humanos.
- **Dependencia de Spark 2.4:** Es una versión relativamente antigua. Spark 3.x ofrece mejoras significativas en rendimiento y funcionalidades que no se están aprovechando.
- **Complejidad del código:** El código, aunque funcional, podría ser refactorizado para ser más modular y fácil de testear (ej. separar la lógica de Spark de la lógica de negocio pura).

**Oportunidades de Mejora alineadas con objetivos de negocio:**
- **Crear una UI para la gestión de metadatos:** Para reducir los errores y permitir que usuarios menos técnicos puedan configurar nuevos flujos de datos. Esto se alinea con el objetivo de agilidad.
- **Migrar a Spark 3.x y Structured Streaming:** Esto mejoraría el rendimiento, reduciría la latencia y simplificaría el código, lo que se traduce en menores costos operativos y mayor capacidad de procesamiento.
- **Implementar un sistema de re-procesamiento automático:** Crear un proceso que lea los archivos de GCS, intente re-procesarlos y alerte si fallan de nuevo. Esto mejoraría la integridad de los datos y reduciría el trabajo manual.

---

## Diagrama de Flujo

```mermaid
graph TD
    subgraph "Sistemas Externos"
        A[Productor de Eventos]
    end

    subgraph "Infraestructura de Datos"
        B[Tópico de Kafka]
        C[Google Cloud Storage]
        D[Google BigQuery]
        E[Tabla de Metadatos Maestra]
        F[Tabla de Metadatos de Estructuras]
    end

    subgraph "Aplicación Spark Streaming (Framework_Streaming_SUPERAPP_JSON)"
        G[Consumidor Kafka]
        H{Cargar Metadatos}
        I{Clasificar JSON}
        J[Transformar y Aplanar]
        K[Escribir en BigQuery]
        L{Manejo de Errores}
    end

    A -- "Publica JSON" --> B
    G -- "Consume Micro-batch" --> H
    D -- "Lee Metadatos" --> H
    H -- "Metadatos" --> I
    I -- "JSONs Filtrados" --> J
    J -- "DataFrame Estructurado" --> K
    K -- "Éxito" --> B
    K -- "Fallo" --> L
    L -- "Guarda JSON Fallido" --> C

    subgraph Leyenda
        direction LR
        subgraph Colores
            color1[Componente de Negocio]
            color2[Infraestructura]
            color3[Lógica de Aplicación]
        end
        subgraph Conexiones
            conn1[Flujo de Datos Principal]
            conn2[Flujo de Errores]
            conn3[Flujo de Metadatos]
        end
    end

    style A fill:#D6EAF8
    style B fill:#E8DAEF
    style C fill:#E8DAEF
    style D fill:#E8DAEF
    style E fill:#F9E79F
    style F fill:#F9E79F
    style G fill:#D5F5E3
    style H fill:#D5F5E3
    style I fill:#D5F5E3
    style J fill:#D5F5E3
    style K fill:#D5F5E3
    style L fill:#FADBD8

    linkStyle 0 stroke-width:2px,fill:none,stroke:blue;
    linkStyle 1 stroke-width:2px,fill:none,stroke:green;
    linkStyle 2 stroke-width:2px,fill:none,stroke:purple,stroke-dasharray: 5 5;
    linkStyle 3 stroke-width:2px,fill:none,stroke:blue;
    linkStyle 4 stroke-width:2px,fill:none,stroke:blue;
    linkStyle 5 stroke-width:2px,fill:none,stroke:blue;
    linkStyle 6 stroke-width:2px,fill:none,stroke:orange;
    linkStyle 7 stroke-width:2px,fill:none,stroke:red,stroke-dasharray: 5 5;
    linkStyle 8 stroke-width:2px,fill:none,stroke:red;
```
