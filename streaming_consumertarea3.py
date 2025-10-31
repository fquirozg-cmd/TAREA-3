from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# ---------------------------------------
# CONFIGURACIÓN
# ---------------------------------------
BROKER = "localhost:9092"
TOPIC = "sensor_data"

# ---------------------------------------
# INICIAR SPARK STREAMING
# ---------------------------------------
spark = SparkSession.builder \
    .appName("SparkStreamingFromKafka") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\n--- INICIANDO LECTURA DE DATOS EN TIEMPO REAL DESDE KAFKA ---\n")

# ---------------------------------------
# ESQUEMA DE LOS DATOS ENVIADOS DESDE EL PRODUCTOR
# ---------------------------------------
schema = StructType([
    StructField("ano", StringType()),
    StructField("entidad", StringType()),
    StructField("indicador_ipa", DoubleType()),
    StructField("casos_por_municipio", IntegerType()),
    StructField("poblacion_en_riesgo", IntegerType()),
    StructField("tasa_infeccion", DoubleType())
])

# ---------------------------------------
# LEER DATOS DESDE KAFKA (STREAM)
# ---------------------------------------
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", BROKER) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Convertir valor de bytes → JSON
json_df = kafka_df.selectExpr("CAST(value AS STRING)")

# Parsear JSON con el esquema definido
data_df = json_df.select(from_json(col("value"), schema).alias("data")).select("data.*")

# ---------------------------------------
# PROCESAMIENTO EN TIEMPO REAL
# ---------------------------------------
# Calcular promedio y conteo por entidad en tiempo real
stats_df = data_df.groupBy("entidad") \
    .agg(
        avg("tasa_infeccion").alias("promedio_tasa"),
        count("*").alias("num_registros")
    ) \
    .orderBy(col("promedio_tasa").desc())

# ---------------------------------------
# VISUALIZACIÓN EN CONSOLA EN TIEMPO REAL
# ---------------------------------------
query = stats_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="5 seconds") \
    .start()

# Mostrar que el proceso está corriendo
print("\n Procesamiento en tiempo real iniciado... Los resultados se mostrarán cada 5 segundos.\n")
print(" Observa los resultados en tu PySpark shell o Spark UI (Jobs ejecutándose en tiempo real).\n")

query.awaitTermination()