from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("UserActivityStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("event_type", StringType()),
    StructField("page_url", StringType())
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "user_activity")
    .load()
)

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .selectExpr("data.*")
    .withColumn("event_time", to_timestamp("event_time"))
    .withWatermark("event_time", "2 minutes")
)

# 1️⃣ Page view counts (1-minute tumbling window)
page_views = (
    events.filter(col("event_type") == "page_view")
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("page_url")
    )
    .count()
    .select(
        col("page_url"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("count").alias("view_count")
    )
)

# 2️⃣ Active users (5-minute sliding window, 1-minute slide)
active_users = (
    events.groupBy(
        window(col("event_time"), "5 minutes", "1 minute")
    )
    .agg(approx_count_distinct("user_id").alias("active_user_count"))
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("active_user_count")
    )
)

# 3️⃣ User sessions (stateful)
sessions = (
    events.filter(col("event_type").isin("session_start", "session_end"))
    .groupBy("user_id")
    .agg(
        min(when(col("event_type") == "session_start", col("event_time"))).alias("session_start"),
        max(when(col("event_type") == "session_end", col("event_time"))).alias("session_end")
    )
    .withColumn(
        "session_duration_seconds",
        unix_timestamp("session_end") - unix_timestamp("session_start")
    )
)

jdbc_url = "jdbc:postgresql://postgres:5432/streaming_db"
jdbc_props = {
    "user": "stream_user",
    "password": "stream_pass",
    "driver": "org.postgresql.Driver"
}

page_views.writeStream.foreachBatch(
    lambda df, _: df.write.jdbc(jdbc_url, "page_view_counts", "append", jdbc_props)
).start()

active_users.writeStream.foreachBatch(
    lambda df, _: df.write.jdbc(jdbc_url, "active_users", "append", jdbc_props)
).start()

sessions.writeStream.foreachBatch(
    lambda df, _: df.write.jdbc(jdbc_url, "user_sessions", "overwrite", jdbc_props)
).start()

# 4️⃣ Parquet Data Lake
events.writeStream \
    .format("parquet") \
    .option("path", "/data-lake") \
    .option("checkpointLocation", "/data-lake/checkpoints") \
    .partitionBy("event_time") \
    .start()

# 5️⃣ Enriched Kafka Output
enriched = events.withColumn("processing_time", current_timestamp())

enriched.selectExpr("to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "enriched_activity") \
    .option("checkpointLocation", "/tmp/enriched_checkpoint") \
    .start()

spark.streams.awaitAnyTermination()