from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Crypto-Practice")
    .master("yarn")
    .getOrCreate()
)

trades = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/training/crypto/crypto_sample.csv")
)
# 2
from pyspark.sql import functions as F

whale_trades = (
    trades
    .filter(F.col("amount_usd") > 100000)
    .select("trade_id", "exchange", "amount_usd")
)

# No execution happens yet because these are transformations.
whale_trades.show()

# count() is an action and executes the plan.
print("Whale trades:", whale_trades.count())

# 3
from pyspark.sql import functions as F

null_amount = trades.filter(F.col("amount_usd").isNull()).count()
null_exchange = trades.filter(F.col("exchange").isNull()).count()

print("Null amount_usd:", null_amount)
print("Null exchange:", null_exchange)

cleaned = (
    trades
    .dropna(subset=["amount_usd", "exchange"])
    .withColumn(
        "is_whale_trade",
        F.col("amount_usd") > 100000
    )
)

print("Original rows:", trades.count())
print("Cleaned rows:", cleaned.count())

cleaned.show(10, truncate=False)

trades.printSchema()
trades.show(10, truncate=False)

print("Total rows:", trades.count())

spark.stop()