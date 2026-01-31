from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("StreamingPipeline").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("user_id", StringType()),
    StructField("event_type", StringType()),
    StructField("page_url", StringType()),
    StructField("event_time", StringType())
])

raw = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "user_events") \
    .load()

events = raw.select(from_json(col("value").cast("string"), schema).alias("e")) \
    .select("e.*") \
    .withColumn("event_time", to_timestamp("event_time"))

watermarked = events.withWatermark("event_time", "2 minutes")

# 1️⃣ Page view counts (1 min tumbling)
page_views = watermarked.filter(col("event_type") == "page_view") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("page_url")
    ).count()

# 2️⃣ Active users (5 min sliding)
active_users = watermarked.groupBy(
    window(col("event_time"), "5 minutes", "1 minute")
).agg(approx_count_distinct("user_id").alias("active_users"))

# 3️⃣ Sessions
sessions = watermarked.groupBy("user_id") \
    .agg(
        min("event_time").alias("session_start"),
        max("event_time").alias("session_end")
    ) \
    .withColumn(
        "duration_seconds",
        unix_timestamp("session_end") - unix_timestamp("session_start")
    )

# 4️⃣ Parquet data lake
events.writeStream \
    .format("parquet") \
    .option("path", "/data/lake") \
    .option("checkpointLocation", "/data/checkpoints/lake") \
    .partitionBy("event_type") \
    .start()

# 5️⃣ Enriched Kafka output
enriched = events.withColumn("processing_time", current_timestamp())

enriched.selectExpr("to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "enriched_activity") \
    .option("checkpointLocation", "/data/checkpoints/enriched") \
    .start()

spark.streams.awaitAnyTermination()