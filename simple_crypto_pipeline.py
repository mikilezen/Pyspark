from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructType


spark = (
    SparkSession.builder
    .appName("SimpleCryptoPipeline")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0",
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = (
    StructType()
    .add("trade_id", StringType())
    .add("exchange", StringType())
    .add("coin", StringType())
    .add("trader_id", StringType())
    .add("amount_usd", DoubleType())
    .add("event_time", StringType())
)

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "crypto-practice")
    .option("startingOffsets", "latest")
    .load()
)

trades = (
    events.select(from_json(col("value").cast("string"), schema).alias("trade"))
    .select("trade.*")
    .withColumn("event_time", to_timestamp("event_time"))
    .where(col("event_time").isNotNull())
)

summary = (
    trades.withWatermark("event_time", "2 minutes")
    .groupBy(window("event_time", "1 minute"), "exchange")
    .count()
    .select(
        col("window.start").alias("start"),
        col("window.end").alias("end"),
        "exchange",
        col("count").alias("trade_count"),
    )
)

query = (
    summary.writeStream.outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/simple-crypto-checkpoint")
    .start()
)

query.awaitTermination()
