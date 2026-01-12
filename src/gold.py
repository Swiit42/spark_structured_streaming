import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, round

hadoop_home = r"C:\hadoop"
os.environ['HADOOP_HOME'] = hadoop_home
os.environ['PATH'] = os.path.join(hadoop_home, "bin") + ";" + os.environ['PATH']

os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages io.delta:delta-spark_2.13:4.0.0 pyspark-shell'

spark = SparkSession.builder \
    .appName("SmartTech-Gold-Analysis-Streaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

silver_path = os.path.abspath("data/delta/silver_sensor_data")
df_silver_stream = spark.readStream.format("delta").load(silver_path)

gold_display = df_silver_stream.groupBy("building", "type") \
    .agg(round(avg("value"), 2).alias("average_value")) \
    .orderBy("building")

print("\n" + "="*45)
print("   TABLEAU DE BORD SMARTTECH (LIVE GOLD)   ")
print("="*45)

query = gold_display.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime='5 seconds') \
    .start()

gold_path = os.path.abspath("data/delta/gold_building_stats")
checkpoint_gold = os.path.abspath("data/checkpoints/gold")

query_save = gold_display.writeStream \
    .format("delta") \
    .outputMode("complete") \
    .option("checkpointLocation", checkpoint_gold) \
    .start(gold_path)

query.awaitTermination()