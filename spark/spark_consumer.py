from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
import clickhouse_connect

spark = SparkSession.builder \
    .appName("WeatherSparkConsumer") \
    .getOrCreate()

schema = StructType([
    StructField("city", StringType()),
    StructField("temp", DoubleType()),
    StructField("humidity", IntegerType()),
    StructField("timestamp", StringType()),
])

# Read data stream from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "weather-data") \
    .option("startingOffsets", "latest") \
    .load()

weather_df = df.selectExpr("CAST(value AS STRING)").select(from_json(col("value"), schema).alias("data")).select("data.*")

# Simple output to verify
query = weather_df.writeStream.outputMode("append").format("console").start()

# Write to ClickHouse periodically
def write_to_clickhouse(batch_df, batch_id):
    client = clickhouse_connect.get_client(host='clickhouse', port=8123)
    data = [tuple(row) for row in batch_df.collect()]
    if data:
        client.query("""
        CREATE TABLE IF NOT EXISTS weather_data (
            city String,
            temp Float64,
            humidity Int32,
            timestamp String
        ) ENGINE = MergeTree() ORDER BY timestamp
        """)
        client.insert("weather_data", data, column_names=["city", "temp", "humidity", "timestamp"])

weather_df.writeStream \
    .foreachBatch(write_to_clickhouse) \
    .outputMode("append") \
    .start()

spark.streams.awaitAnyTermination()
