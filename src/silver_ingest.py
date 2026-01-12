import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType, TimestampType
from delta import configure_spark_with_delta_pip

hadoop_home = r"C:\hadoop"
os.environ['HADOOP_HOME'] = hadoop_home
os.environ['PATH'] = os.path.join(hadoop_home, "bin") + ";" + os.environ['PATH']

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0"
DELTA_PACKAGE = "io.delta:delta-spark_2.13:4.0.0"

os.environ['PYSPARK_SUBMIT_ARGS'] = f'--packages {KAFKA_PACKAGE},{DELTA_PACKAGE} pyspark-shell'

builder = SparkSession.builder \
    .appName("SmartTech-Silver-Ingestion-v4") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.sql.streaming.checkpointLocation", "data/checkpoints/silver")

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = StructType() \
    .add("timestamp", TimestampType()) \
    .add("device_id", StringType()) \
    .add("building", StringType()) \
    .add("floor", IntegerType()) \
    .add("type", StringType()) \
    .add("value", DoubleType()) \
    .add("unit", StringType())

print(">>> Connexion au flux Kafka (Spark 4.0 / Scala 2.13)...")
df_kafka_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "smarttech-sensor-stream") \
    .option("startingOffsets", "latest") \
    .load()

df_silver = df_kafka_raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*") \
 .filter("value IS NOT NULL AND value < 150") \
 .withColumn("ingestion_silver_ts", current_timestamp())

target_path = os.path.abspath("data/delta/silver_sensor_data")
checkpoint_path = os.path.abspath("data/checkpoints/silver")

print(f">>> Streaming actif vers : {target_path}")

query = df_silver.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_path) \
    .start(target_path)

query.awaitTermination()