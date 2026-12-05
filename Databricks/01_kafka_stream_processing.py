# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # AtliQ Phase 2 (LEARNER STARTER) — Kafka → Delta with Structured Streaming
# MAGIC Complete the TODOs to build Bronze → Silver → Gold as **streams**.
# MAGIC
# MAGIC **Free Edition (serverless) rules:** checkpoints go in a Unity Catalog
# MAGIC **Volume** (no DBFS), streams write to **managed tables**, and every stream
# MAGIC needs its **own** checkpoint folder.
# MAGIC
# MAGIC **Triggers on serverless:** always-on (processing-time) triggers are not
# MAGIC available, so every stream uses `.trigger(availableNow=True)`: it processes
# MAGIC everything new since its checkpoint, then stops. Follow each `.toTable(...)`
# MAGIC with `query.awaitTermination()`. While the producer runs, re-run the notebook
# MAGIC (or schedule it as a job every few minutes); the checkpoints make each run
# MAGIC pick up exactly where the last one stopped.
# MAGIC
# MAGIC **Running on Azure Databricks instead (guide section 3.1)?** Use
# MAGIC `.trigger(processingTime="30 seconds")` and do **not** call
# MAGIC `awaitTermination()`: the streams keep running while the producer sends events.
# MAGIC When you finish, stop them with `for q in spark.streams.active: q.stop()` and
# MAGIC terminate the cluster.

# COMMAND ----------

KAFKA_BOOTSTRAP = "pkc-619z3.us-east1.gcp.confluent.cloud:9092"   # <-- yours
KAFKA_API_KEY   = "XGKBNM6NTDLLSES7"
KAFKA_API_SECRET = "cfltQUN2CSY18/DL53zfPF23DUPJ/V6qk3AL1Neqk7w6EgFqsUBpw+vu2LDtCCNg"
TOPIC = "atliq.orders.events"

CATALOG, SCHEMA = "atliq", "streaming"
CKPT = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"

# One-time setup (given):
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")

jaas_config = (
    f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{KAFKA_API_KEY}" password="{KAFKA_API_SECRET}";'
)

# COMMAND ----------

# MAGIC %md ## TASK 1 — Bronze: raw events off Kafka, no parsing
# MAGIC Read the topic with `spark.readStream.format("kafka")` and append the raw
# MAGIC records to `atliq.streaming.bronze_order_events`.
# MAGIC
# MAGIC Hints:
# MAGIC - Options you need: `kafka.bootstrap.servers`, `subscribe`,
# MAGIC   `startingOffsets = earliest`, `kafka.security.protocol = SASL_SSL`,
# MAGIC   `kafka.sasl.mechanism = PLAIN`, and `kafka.sasl.jaas.config`
# MAGIC   (on Databricks the login module class is
# MAGIC   `kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule`).
# MAGIC - Kafka gives you binary key/value — CAST both to STRING.
# MAGIC - Keep topic, partition, offset, timestamp columns too. Bronze keeps everything.
# MAGIC - writeStream: outputMode "append", `.trigger(availableNow=True)` (Azure: see above),
# MAGIC   checkpointLocation f"{CKPT}/bronze", .toTable(...), then
# MAGIC   `query.awaitTermination()`

# COMMAND ----------

# TODO: Task 1 — your Bronze stream here

# Read Stream from Confluent Cloud Kafka

raw_kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)



# COMMAND ----------

# User-defined schema for the JSON event payload + parse the Kafka value
from pyspark.sql.types import (StructType, StructField, StringType,
                                IntegerType, DoubleType)
from pyspark.sql import functions as F

order_schema = StructType([
    StructField("event_id",       StringType()),
    StructField("event_type",     StringType()),
    StructField("event_ts",       StringType()),   # parsed to timestamp in Silver
    StructField("order_id",       StringType()),
    StructField("customer_id",    StringType()),
    StructField("city",           StringType()),
    StructField("product_id",     StringType()),
    StructField("quantity",       IntegerType()),
    StructField("order_amount",   DoubleType()),
    StructField("payment_method", StringType()),
])

# Kafka's value is binary — cast to STRING, then parse it with the UDS.
# from_json returns NULL for any field it cannot read (broken records),
# which Silver will filter out.
parsed_df = (
    raw_kafka_df
    .select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset", "timestamp",
    )
    .select("topic", "partition", "offset", "timestamp",
            F.from_json("value", order_schema).alias("event"))
    .select("topic", "partition", "offset", "timestamp", "event.*")
)


# COMMAND ----------

# Stream parsed_df into the Bronze table
bronze_query = (
    parsed_df.writeStream
    .outputMode("append")
    .trigger(availableNow=True)
    .option("checkpointLocation", f"{CKPT}/bronze")
    .toTable("atliq.streaming.bronze_order_events")
)
bronze_query.awaitTermination()


# COMMAND ----------

# MAGIC %md ## TASK 2 — Silver: parse, de-duplicate, handle late data
# MAGIC Stream FROM the Bronze table into `atliq.streaming.silver_order_events`:
# MAGIC 1. Parse the JSON value with an explicit schema (event_id, event_type,
# MAGIC    event_ts, order_id, customer_id, city, product_id, quantity,
# MAGIC    order_amount, payment_method).
# MAGIC 2. Convert event_ts to a real timestamp.
# MAGIC 3. The producer sends a few broken records on purpose: from_json returns NULL for
# MAGIC    fields it cannot read. Drop (or write to a quarantine table) rows where event_id,
# MAGIC    event_ts or order_amount is NULL, **before** the watermark.
# MAGIC 4. Add a **10-minute watermark** on event_ts, then
# MAGIC    **dropDuplicates(["event_id", "event_ts"])** — so a replayed event can never land twice.
# MAGIC    Including the event-time column lets Spark forget old event_ids once the
# MAGIC    watermark passes them, so the de-dup state stays small.
# MAGIC    (`dropDuplicatesWithinWatermark(["event_id"])` is also accepted.)
# MAGIC
# MAGIC Hint: `spark.readStream.table(...)`, `F.from_json`, `withWatermark`,
# MAGIC `.trigger(availableNow=True)`, checkpoint f"{CKPT}/silver".

# COMMAND ----------

# TODO: Task 2 — Silver: read the Bronze table, clean, de-duplicate
from pyspark.sql import functions as F

# 1. Stream FROM the Bronze table (JSON is already parsed there — event_ts is still a string)
bronze_df = spark.readStream.table("atliq.streaming.bronze_order_events")

# 2. Convert event_ts to a real timestamp
silver_df = (
    bronze_df
    .select(
        "event_id",
        "event_type",
        F.to_timestamp("event_ts").alias("event_ts"),
        "order_id",
        "customer_id",
        "city",
        "product_id",
        "quantity",
        "order_amount",
        "payment_method",
    )
    # 3. Drop broken records BEFORE the watermark (nulls from failed parses)
    .filter(
        F.col("event_id").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("order_amount").isNotNull()
    )
    # 4. 10-minute watermark, then de-duplicate so replays never land twice
    .withWatermark("event_ts", "10 minutes")
    .dropDuplicates(["event_id", "event_ts"])
)

silver_query = (
    silver_df.writeStream
    .outputMode("append")
    .trigger(availableNow=True)
    .option("checkpointLocation", f"{CKPT}/silver")
    .toTable("atliq.streaming.silver_order_events")
)
silver_query.awaitTermination()

# COMMAND ----------

# MAGIC %md ## TASK 3 — Gold: the live revenue ticker
# MAGIC From the Silver stream, keep only `payment_received` events and aggregate
# MAGIC into **5-minute tumbling windows**: orders_paid = count, revenue = sum of
# MAGIC order_amount. Append closed windows to `atliq.streaming.gold_revenue_5min`.
# MAGIC
# MAGIC Hints:
# MAGIC - A stream read from a table does **not** inherit Silver's watermark.
# MAGIC   Declare `withWatermark("event_ts", "10 minutes")` again before the window,
# MAGIC   or the append-mode aggregation will refuse to start.
# MAGIC - `F.window("event_ts", "5 minutes")` returns a struct. Flatten it:
# MAGIC   `F.col("window.start").alias("window_start")`,
# MAGIC   `F.col("window.end").alias("window_end")` (the Verify query uses `window_start`).
# MAGIC - `.trigger(availableNow=True)`, checkpoint f"{CKPT}/gold".
# MAGIC - Think about WHY a window only appears after the watermark passes its end
# MAGIC   (you will explain this in your write-up). With availableNow, the newest
# MAGIC   windows usually appear on a later run, once newer events move the watermark.

# COMMAND ----------

# TODO: Task 3 — Gold: the live revenue ticker
from pyspark.sql import functions as F

# Stream FROM the Silver table (watermark is NOT inherited — declare it again)
silver_src = spark.readStream.table("atliq.streaming.silver_order_events")

gold_df = (
    silver_src
    # Keep only payments
    .filter(F.col("event_type") == "payment_received")
    # Re-declare the 10-minute watermark before windowing/aggregating
    .withWatermark("event_ts", "10 minutes")
    # 5-minute tumbling windows
    .groupBy(F.window("event_ts", "5 minutes"))
    .agg(
        F.count("*").alias("orders_paid"),
        F.sum("order_amount").alias("revenue"),
    )
    # Flatten the window struct
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "orders_paid",
        "revenue",
    )
)

gold_query = (
    gold_df.writeStream
    .outputMode("append")
    .trigger(availableNow=True)
    .option("checkpointLocation", f"{CKPT}/gold")
    .toTable("atliq.streaming.gold_revenue_5min")
)
gold_query.awaitTermination()


# COMMAND ----------

# MAGIC %md ## Verify (given)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_type, COUNT(*) AS events
# MAGIC FROM atliq.streaming.silver_order_events GROUP BY event_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM atliq.streaming.gold_revenue_5min ORDER BY window_start DESC LIMIT 12;

# COMMAND ----------

# Display the Gold table for visualization
from pyspark.sql import functions as F

# Read the gold table (bounded read is fine — availableNow runs make it a snapshot)
gold = spark.read.table("atliq.streaming.gold_revenue_5min")

# Sort chronologically so line/bar charts render correctly,
# and round revenue for cleaner tooltips
gold_display = (
    gold
    .withColumn("revenue", F.round("revenue", 2))
    .orderBy("window_start")
)
display(gold_display)
