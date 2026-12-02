# PySpark Crypto Trade Practice

A small, hands-on PySpark project for practicing batch data processing and
Structured Streaming with sample cryptocurrency trade events. The examples
cover reading CSV data, filtering, cleaning, aggregating, joining, caching,
writing Parquet, and consuming JSON events from Kafka.

## What you'll learn

- Inspect a DataFrame and understand lazy transformations versus actions.
- Find and remove rows with missing required values.
- Aggregate trade counts and dollar volumes by exchange.
- Join trades to a small trader lookup table.
- Compare repeated work with and without DataFrame caching.
- Save and reload results in Parquet format.
- Parse Kafka messages and aggregate trades in event-time windows.

## Project files

- `crypto_sample.csv` — checked-in sample data (2,000 generated trades,
  including some missing values).
- `main.py` — sample-data generator.
- `crypto_pipeline.py` — a fuller batch and streaming exercise solution.
- `simple_crypto_pipeline.py` — a standalone Kafka Structured Streaming
  example.
- `exercise1.py` and `excercise2.py` — exercise prompts and an early batch
  example.

## Requirements

- Python 3
- Apache Spark with PySpark installed
- For the streaming examples: a reachable Kafka broker and the Spark Kafka
  connector compatible with your Spark and Scala versions
- For the default batch path in `crypto_pipeline.py`: access to HDFS containing
  the configured input file

`crypto_pipeline.py` uses `/training/crypto/crypto_sample.csv` as input and
writes aggregated output to `/training/crypto/output/by_exchange`. These are
training environment paths, not local paths. Update `HDFS_INPUT` and
`HDFS_OUTPUT` in `crypto_pipeline.py` if your environment stores the data
elsewhere.

## Run the examples

### Generate sample data

`crypto_sample.csv` is included in the repository. To regenerate it:

```bash
python main.py setup
```

### Batch exercises

Copy the sample CSV to the configured HDFS input location, then run the batch
exercises:

```bash
python crypto_pipeline.py
```

To run the Kafka streaming exercise in the same script:

```bash
python crypto_pipeline.py stream
```

The exercise scripts also show the individual DataFrame operations.

### Kafka streaming

Start a Kafka broker at `localhost:9092`, make the `crypto-practice` topic
available, and publish trade messages as JSON with fields matching the schema
used by the script. Then start the streaming example in `crypto_pipeline.py`:

```bash
python crypto_pipeline.py stream
```

`simple_crypto_pipeline.py` is another streaming example and configures a
Spark Kafka connector package in its Spark session builder. Check that the
configured package version is compatible with your Spark and Scala
installation before running it:

```bash
python simple_crypto_pipeline.py
```

Both streaming examples use local checkpoint directories under `/tmp`. The
batch and streaming examples are separate exercises; running them may require
different Spark, HDFS, and Kafka setup.
