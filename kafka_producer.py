import time
import json
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, max, min, count

# ---------------------------------------
# CONFIGURACIÓN
# ---------------------------------------
BROKER = "localhost:9092"
TOPIC = "sensor_data"
HDFS_PATH = "hdfs://localhost:9000/Tarea3/fviu-2kd9.csv"
SLEEP_TIME = 0.5

# ---------------------------------------
# INICIAR SPARK
# ---------------------------------------
spark = SparkSession.builder \
    .appName("SparkBatchToKafka") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Cargando dataset desde HDFS...")
df = spark.read.option("header", True).csv(HDFS_PATH)

# ---------------------------------------
# LIMPIEZA DE DATOS
# ---------------------------------------
print("\n--- LIMPIEZA DE DATOS ---")

# Eliminar filas con valores nulos
df = df.na.drop()

# Convertir columnas a tipos adecuados
df = df.withColumn("indicador_ipa", col("indicador_ipa").cast("double"))
df = df.withColumn("casos_por_municipio", col("casos_por_municipio").cast("int"))
df = df.withColumn("poblacion_en_riesgo", col("poblacion_en_riesgo").cast("int"))

# Eliminar duplicados si existen
df = df.dropDuplicates()

# Mostrar esquema
df.printSchema()

# ---------------------------------------
# ANÁLISIS EXPLORATORIO (EDA)
# ---------------------------------------
print("\n--- ANÁLISIS EXPLORATORIO DE DATOS (EDA) ---")

# Número de registros
print(f"Total de registros: {df.count()}")

# Valores estadísticos básicos
df.describe(["indicador_ipa", "casos_por_municipio", "poblacion_en_riesgo"]).show()

# Promedio del indicador IPA por año
print("\nPromedio del indicador IPA por año:")
df.groupBy("ano").agg(avg("indicador_ipa").alias("promedio_ipa")).orderBy("ano").show()

# Top 5 municipios con más casos
print("\nTop 5 municipios con más casos:")
df.orderBy(col("casos_por_municipio").desc()).select("entidad", "casos_por_municipio").show(5)

# ---------------------------------------
# TRANSFORMACIÓN DE DATOS
# ---------------------------------------
print("\n--- TRANSFORMACIÓN DE DATOS ---")

# Crear una columna nueva: tasa de infección (%)
df = df.withColumn(
    "tasa_infeccion",
    (col("casos_por_municipio") / col("poblacion_en_riesgo")) * 100
)

# Agrupar por entidad para obtener resumen
summary_df = df.groupBy("entidad").agg(
    avg("indicador_ipa").alias("promedio_ipa"),
    max("casos_por_municipio").alias("max_casos"),
    min("poblacion_en_riesgo").alias("min_poblacion_riesgo")
)

print("\nResumen por entidad:")
summary_df.show(10, truncate=False)

# ---------------------------------------
# ALMACENAR RESULTADOS PROCESADOS
# ---------------------------------------
print("\n--- GUARDANDO RESULTADOS PROCESADOS EN HDFS ---")
OUTPUT_PATH = "/home/vboxuser/resultados_procesados"
summary_df.write.mode("overwrite").option("header", True).csv(OUTPUT_PATH)
print(f"Resultados guardados en: {OUTPUT_PATH}")

# ---------------------------------------
# CONFIGURAR PRODUCTOR KAFKA
# ---------------------------------------
print("\n--- INICIANDO ENVÍO A KAFKA ---")

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Enviar registros procesados
for row in df.collect():
    record = {
        "ano": row["ano"],
        "entidad": row["entidad"],
        "indicador_ipa": row["indicador_ipa"],
        "casos_por_municipio": row["casos_por_municipio"],
        "poblacion_en_riesgo": row["poblacion_en_riesgo"],
        "tasa_infeccion": row["tasa_infeccion"]
    }
    producer.send(TOPIC, record)
    print(f"Enviado: {record}")
    time.sleep(SLEEP_TIME)

print("\n Envío completado.")
producer.flush()
producer.close()
spark.stop()