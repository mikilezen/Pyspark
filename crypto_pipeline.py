#!/usr/bin/env python3
"""Complete PySpark solution for the mini crypto trade pipeline exercises."""

import csv
import random
import sys
import time
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, functions as F, types as T


HDFS_INPUT = "/training/crypto/crypto_sample.csv"
HDFS_OUTPUT = "/training/crypto/output/by_exchange"


def create_sample_csv(path="crypto_sample.csv"):
    random.seed(42)
    exchanges = ["BINANCE", "COINBASE", "KRAKEN", "BYBIT", "OKX"]
    coins = ["BTC", "ETH", "SOL", "XRP", "DOGE"]
    rows = []
    start = datetime(2026, 8, 1, 8, 0, 0)

    for i in range(2000):
        trade_id = f"TRD{i:06d}"
        exchange = random.choice(exchanges)
        coin = random.choice(coins)
        trader_id = f"TRADER{random.randint(1, 300):04d}"
        amount_usd = round(random.choice([
            random.uniform(50, 5000),
            random.uniform(100000, 500000),
        ]), 2)
        event_time = start + timedelta(seconds=random.randint(0, 6 * 3600))
        if i % 137 == 0:
            amount_usd = None
        if i % 211 == 0:
            exchange = None
        rows.append([trade_id, exchange, coin, trader_id, amount_usd,
                     event_time.isoformat()])

    with open(path, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["trade_id", "exchange", "coin", "trader_id",
                         "amount_usd", "event_time"])
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows to {path}")


def exercise_8_streaming(spark, kafka_bootstrap="localhost:9092",
                         topic="crypto-practice"):
    trade_schema = T.StructType([
        T.StructField("trade_id", T.StringType()),
        T.StructField("exchange", T.StringType()),
        T.StructField("coin", T.StringType()),
        T.StructField("trader_id", T.StringType()),
        T.StructField("amount_usd", T.DoubleType()),
        T.StructField("event_time", T.TimestampType()),
    ])

    stream = (spark.readStream
              .format("kafka")
              .option("kafka.bootstrap.servers", kafka_bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets", "latest")
              .load())

    trades = (stream.select(F.from_json(F.col("value").cast("string"),
                                        trade_schema).alias("trade"))
              .select("trade.*")
              .withWatermark("event_time", "2 minutes"))

    counts = (trades.groupBy(F.window("event_time", "1 minute"),
                             "exchange")
                    .agg(F.count("trade_id").alias("trade_count"))
                    .select("window.start", "window.end", "exchange",
                            "trade_count"))

    query = (counts.writeStream
             .format("console")
             .outputMode("update")
             .option("truncate", "false")
             .option("checkpointLocation", "/tmp/crypto-practice-checkpoint")
             .start())
    query.awaitTermination()


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "setup":
        create_sample_csv()
        return

    if len(sys.argv) > 1 and sys.argv[1] == "stream":
        spark = (SparkSession.builder
                 .appName("Crypto-Practice-Streaming")
                #  .master("yarn")
                .master("local[*]")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
        try:
            exercise_8_streaming(spark)
        finally:
            spark.stop()
        return

    spark = (SparkSession.builder
             .appName("Crypto-Practice")
            #  .master("yarn")
            .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Exercise 1: load and inspect the data.
        trades = (spark.read
                  .option("header", True)
                  .option("inferSchema", True)
                  .csv(HDFS_INPUT))
        trades.printSchema()
        trades.show(10, truncate=False)
        print("Total rows:", trades.count())

        # Exercise 2: filtering and selecting.
        whale_trades = (trades.filter(F.col("amount_usd") > 100000)
                        .select("trade_id", "exchange", "amount_usd"))
        whale_trades.show(truncate=False)
        print("Whale trade count:", whale_trades.count())

        # Exercise 3: cleaning and flagging whale trades.
        null_amount = trades.filter(F.col("amount_usd").isNull()).count()
        null_exchange = trades.filter(F.col("exchange").isNull()).count()
        print("Null amount_usd:", null_amount)
        print("Null exchange:", null_exchange)

        cleaned = (trades.dropna(subset=["amount_usd", "exchange"])
                   .withColumn("is_whale_trade",
                               F.col("amount_usd") > 100000))
        print("Cleaned rows:", cleaned.count())
        print("Original rows:", trades.count())

        # Exercise 4: aggregation by exchange.
        by_exchange = (cleaned.groupBy("exchange")
                        .agg(F.count("trade_id").alias("trade_count"),
                             F.sum("amount_usd").alias("total_volume"),
                             F.avg("amount_usd").alias("average_trade_size"),
                             F.max("amount_usd").alias("max_trade_size"))
                        .orderBy(F.col("total_volume").desc()))
        by_exchange.show(truncate=False)

        # Exercise 5: left join with a small trader lookup table.
        trader_rows = [
            ("TRADER0001", "Amina", "low"),
            ("TRADER0002", "Brian", "medium"),
            ("TRADER0003", "Chao", "high"),
            ("TRADER0004", "Diana", "low"),
            ("TRADER0005", "Elias", "high"),
        ]
        trader_schema = ["trader_id", "trader_name", "risk_level"]
        trader_df = spark.createDataFrame(trader_rows, trader_schema)
        joined = cleaned.join(trader_df, on="trader_id", how="left")
        print("Unmatched trades:")
        joined.filter(F.col("trader_name").isNull()).show(10, truncate=False)

        # Exercise 6: compare uncached and cached reuse.
        for label in ("without cache", "without cache"):
            start = time.time()
            joined.count()
            print(f"{label}: {time.time() - start:.4f} seconds")

        cached_joined = joined.cache()
        cached_joined.count()  # materialize the cache
        for index in (1, 2):
            start = time.time()
            cached_joined.count()
            print(f"with cache run {index}: {time.time() - start:.4f} seconds")
        cached_joined.unpersist()

        # Exercise 7: write and read Parquet.
        by_exchange.write.mode("overwrite").parquet(HDFS_OUTPUT)
        reloaded = spark.read.parquet(HDFS_OUTPUT)
        print("Reloaded rows:", reloaded.count())
        print("Aggregated rows:", by_exchange.count())
        reloaded.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
