import os
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType, TimestampType
from pyspark.sql.functions import current_timestamp, input_file_name
from delta import configure_spark_with_delta_pip

# --- CONFIGURATION WINDOWS ---
hadoop_home = r"C:\hadoop"
os.environ['HADOOP_HOME'] = hadoop_home
os.environ['PATH'] = os.path.join(hadoop_home, "bin") + ";" + os.environ['PATH']

builder = SparkSession.builder \
    .appName("SmartTech-Bronze-Ingestion") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0") \
    .config("spark.driver.extraLibraryPath", os.path.join(hadoop_home, "bin"))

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

input_path = os.path.abspath("data/sensor_data")
df_raw = spark.readStream \
    .schema(schema) \
    .json(input_path)

df_bronze = df_raw.withColumn("ingestion_timestamp", current_timestamp()) \
                  .withColumn("source_file", input_file_name())

checkpoint_path = os.path.abspath("data/checkpoints/bronze")
delta_path = os.path.abspath("data/delta/bronze_sensor_data")

query = df_bronze.writeStream \
    .format("delta") \
    .option("checkpointLocation", checkpoint_path) \
    .trigger(once=True) \
    .start(delta_path)

print(f">>> Streaming Bronze actif sur : {input_path}")
print(f">>> Écriture Delta vers : {delta_path}")

query.awaitTermination()