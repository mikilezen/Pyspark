# EXERCISE 1: Load and inspect the data
# Read the CSV from HDFS, print the schema,
# show the first 10 rows, and count all records.

# EXERCISE 2: Filtering and selecting
# Keep trades above $100,000 and select only
# trade_id, exchange, and amount_usd.
# filter() and select() are lazy transformations.

# EXERCISE 3: Cleaning dirty data
# Count null values, remove rows missing required fields,
# and add the is_whale_trade boolean column.

# EXERCISE 4: GroupBy and aggregation
# Group by exchange and calculate trade count,
# total volume, average size, and maximum size.

# EXERCISE 5: Joining DataFrames
# Join trades with trader information and find
# trades that have no matching trader.

# EXERCISE 6: Caching and re-use
# Compare repeated counts with and without cache(),
# then release cached memory using unpersist().

# EXERCISE 7: Writing results to HDFS
# Save the aggregation as Parquet, reload it,
# and compare the row counts.

# EXERCISE 8: Kafka streaming
# Read JSON trades from Kafka, parse the data,
# group trades into one-minute exchange windows,
# and display the streaming output.