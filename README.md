# AtliQ Commerce : Real-Time Order Event Processing

A streaming data-engineering project that adds a **real-time speed
lane** alongside AtliQ's existing nightly batch pipeline. The project
uses Kafka to transport order events, Databricks Structured Streaming to
process them through Bronze, Silver, and Gold Delta tables, and Apache
Airflow to run scheduled quality checks and maintenance.

## 1. Project objectives

The project enables AtliQ Commerce to make faster, data-driven decisions by providing near-real-time visibility into orders, payments, and revenue.
It reduces dependency on nightly batch processing for time-sensitive business insights, helps identify sudden revenue fluctuations and operational issues earlier,
and improves data reliability through automated validation, deduplication, and monitoring. This ultimately supports better operational efficiency,
faster decision-making, and improved customer experience.

This project builds a speed lane:

-   **Speed lane:** order events → Kafka → Databricks Structured
    Streaming → Delta tables.
-   **Scheduled operations:** Airflow runs freshness checks, table
    optimization, and a daily summary.


## 2. Architecture


                         REAL-TIME SPEED LANE
```
Python event producer
        |
        | JSON order events (Kafka key = order_id)
        v
Confluent Cloud — atliq.orders.events
        |
        v
Databricks Structured Streaming
        |
        +--> Bronze: atliq.streaming.bronze_order_events
        |       Raw Kafka payload + topic/partition/offset/timestamp
        |
        +--> Silver: atliq.streaming.silver_order_events
        |       JSON parsing, schema validation, watermark,
        |       duplicate removal, valid event records
        |
        +--> Gold: atliq.streaming.gold_revenue_5min
                5-minute payment/revenue aggregations

Apache Airflow (hourly)
        |
        +--> check_fresh_events
        +--> optimize_tables
        +--> refresh_daily_summary
```

## 3. Technology stack

  -----------------------------------------------------------------------
  Component               Technology              Purpose
  ----------------------- ----------------------- -----------------------
  Event producer          Python,                 Generates AtliQ order
                          `confluent-kafka`       events

  Event broker            Confluent Cloud /       Transports events
                          Apache Kafka            

  Stream processing       Databricks Structured   Processes streaming
                          Streaming / PySpark     data

  Storage                 Delta Lake, Unity       Stores Bronze, Silver,
                          Catalog                 and Gold tables

  Orchestration           Apache Airflow (Docker) Runs scheduled
                                                  operational tasks

  SQL operations          Databricks SQL          Executes Airflow SQL
                          Warehouse               tasks
  -----------------------------------------------------------------------

## 4. Repository layout

The expected repository layout is:

``` 
atliq-phase-2/
├── producer/
│   ├── order_event_producer.py
│   ├── .env.example
│   └── requirements.txt
├── databricks/
│   └── 01_kafka_stream_processing.py
├── airflow/
│   └── dags/
│       └── atliq_streaming_ops_dag.py
├── .gitignore
└── README.md
```

Adjust paths if your local repository uses a different layout.

## 5. Prerequisites

-   Python and pip installed.
-   A Confluent Cloud account and Kafka cluster.
-   A Kafka topic named `atliq.orders.events`.
-   A Confluent Cloud API key and secret with access to the cluster.
-   Databricks Free Edition or an Azure Databricks workspace with Unity
    Catalog.
-   Apache Airflow running locally through Docker.
-   Docker Desktop with sufficient memory allocated for the Airflow
    containers.

### Databricks environment

The notebook uses the Unity Catalog schema:

``` text
atliq.streaming
```

It writes to managed Delta tables and stores streaming checkpoints in a
Unity Catalog Volume. On Databricks Free Edition, do not use DBFS `/tmp`
paths for checkpoints.

## 6. Setup and execution

### 6.1 Configure the Kafka producer

Create the Kafka topic `atliq.orders.events` in Confluent Cloud and
obtain the cluster bootstrap server and API credentials.

Copy the environment template:

``` bash
cp .env.example .env
```

On Windows PowerShell:

``` powershell
Copy-Item .env.example .env
```

Fill in the values in `.env`. Keep the real credentials out of source
control. The variable names must match the names read by your producer
code. A typical Confluent configuration uses:

``` dotenv
BOOTSTRAP=your-bootstrap-server
API_KEY=your-api-key
API_SECRET=your-api-secret
```

Install the producer dependencies:

``` bash
pip install -r requirements.txt
```

Run the producer, for example:

``` bash
python order_event_producer.py --rate 2 --duration 300
```

The producer publishes JSON events to Kafka. It uses `order_id` as the
message key so that events belonging to the same order are routed to the
same Kafka partition and retain their partition order. The producer also
persists the last generated order ID so later runs can continue without
reusing IDs.

The default producer run includes test cases that simulate
duplicate/replayed events, malformed records, and late-arriving events.
Use the producer's `--clean` option when you need a clean test run, if
supported by your version of the script.

### 6.2 Run the Databricks streaming notebook

Import and run:

``` text
databricks/01_kafka_stream_processing.py
```

The notebook creates the streaming objects and processes the Kafka topic
through the medallion layers.

#### Bronze

-   Reads the Kafka topic using Spark's Kafka streaming source.
-   Preserves the raw key/value data and Kafka metadata such as topic,
    partition, offset, and Kafka timestamp.
-   Appends raw records to `atliq.streaming.bronze_order_events`.
-   Does not apply business parsing in Bronze.

#### Silver

-   Reads the Bronze stream and parses the JSON using an explicit
    schema.
-   Converts the event-time field to a timestamp.
-   Applies a 10-minute watermark.
-   Removes replayed/duplicate events using `event_id` and event time.
-   Drops or quarantines records whose required fields are null after
    parsing, such as `event_id`, `event_ts`, or `order_amount`.
-   Writes valid records to `atliq.streaming.silver_order_events`.

The watermark bounds Spark's state. Events that arrive later than the
configured watermark may be discarded by stateful operations.

#### Gold

-   Reads valid Silver events.
-   Keeps payment-received events.
-   Groups them into 5-minute tumbling event-time windows.
-   Calculates the number of paid orders and total revenue.
-   Writes the results to `atliq.streaming.gold_revenue_5min`.

The watermark must be declared again when reading Silver as a new
streaming query; it is not automatically carried over from the Silver
query. The window struct is flattened into `window_start` and
`window_end`.

#### Checkpoint directories

Each stream must have its own checkpoint directory inside the configured
Unity Catalog Volume, for example:

``` text
.../checkpoints/bronze
.../checkpoints/silver
.../checkpoints/gold
```

Do not share checkpoint directories between streams. Do not delete a
checkpoint casually: it stores stream progress and state, and removing
it can cause records to be reprocessed.

### 6.3 Select the Databricks trigger

**Databricks Free Edition**

Free Edition uses serverless compute and does not support the same
always-on processing-time trigger used by a continuously running
cluster. Use:

``` python
.trigger(availableNow=True)
```

and call `awaitTermination()` after starting each query. Each notebook
run processes all new data available since that stream's checkpoint and
then stops. While the producer is running, rerun the notebook
periodically to process new events.

**Azure Databricks**

For the continuously running setup described in the project guide, use:

``` python
.trigger(processingTime="30 seconds")
```

Do not call `awaitTermination()` after each query in this mode if you
want the notebook to continue starting the streams in the background.
Stop active streams when finished:

``` python
for query in spark.streams.active:
    query.stop()
```

Stop the streams and terminate the cluster when you finish to avoid
unnecessary Azure costs.

## 7. Airflow operations DAG

The DAG is:

``` text
check_fresh_events
        |
        v
optimize_tables
        |
        v
refresh_daily_summary
```

It is scheduled hourly.

  -----------------------------------------------------------------------
  Task                                Responsibility
  ----------------------------------- -----------------------------------
  `check_fresh_events`                Fails if no recent events are
                                      present in Silver within the
                                      configured freshness period (two
                                      hours in the guide).

  `optimize_tables`                   Runs `OPTIMIZE` on the Silver and
                                      Gold tables to compact small files
                                      created by streaming writes.

  `refresh_daily_summary`             Rebuilds a daily aggregate
                                      containing order counts by status
                                      and revenue.
  -----------------------------------------------------------------------

### Airflow setup

1.  Start the Airflow Docker environment from the directory containing
    your `docker-compose.yml`.

2.  Install the Databricks Airflow provider in the Airflow
    environment/image:

    ``` bash
    pip install apache-airflow-providers-databricks
    ```

    If Airflow runs in Docker, make sure the provider is installed in
    the container image used by the Airflow services, not only on the
    host machine.

3.  In the Airflow UI, open **Admin → Connections** and create a
    Databricks connection:

    -   **Connection ID:** `databricks_default`
    -   **Connection type:** Databricks
    -   **Host:** your Databricks workspace URL
    -   **Password:** your Databricks personal access token, where
        applicable.

4.  Set `SQL_WAREHOUSE_HTTP_PATH` in the DAG to the HTTP path copied
    from the Databricks SQL Warehouse connection details. It has a
    format similar to:

    ``` text
    /sql/1.0/warehouses/<warehouse-id>
    ```

5.  Ensure the connection and SQL warehouse belong to the same
    Databricks workspace.

6.  Place the DAG in Airflow's configured `dags/` directory, refresh the
    DAG list, and trigger `atliq_streaming_ops`.

The SQL in the DAG must use the actual column names and event values in
your Silver table. Confirm these against the notebook output before
running the DAG; do not assume that names such as
`event_timestamp`/`amount` are interchangeable with
`event_ts`/`order_amount`.

## 8. Validation queries

Run these queries in Databricks SQL after the corresponding streams have
processed data. Adjust column names if your notebook uses different
names.

### Check event counts in Silver

``` sql
SELECT event_type, COUNT(*) AS event_count
FROM atliq.streaming.silver_order_events
GROUP BY event_type
ORDER BY event_type;
```

### Inspect recent Gold windows

``` sql
SELECT *
FROM atliq.streaming.gold_revenue_5min
ORDER BY window_start DESC
LIMIT 10;
```

### Check recent Silver events

``` sql
SELECT *
FROM atliq.streaming.silver_order_events
ORDER BY event_ts DESC
LIMIT 20;
```

### Validate Airflow freshness gate

Run the producer and process fresh events through Silver before
triggering the successful DAG run. To test the failure path, stop the
producer, allow the configured freshness period to expire, and trigger
the DAG again. The `check_fresh_events` task should fail with the
intended data-quality message---not because of a connection or
configuration error.

For a faster test, the project guide suggests temporarily reducing the
freshness interval, capturing the failure evidence, and restoring the
required two-hour interval afterward.

## 9. Important concepts demonstrated

### Why key Kafka events by `order_id`?

Kafka preserves ordering within a partition. Events with the same key
are routed to the same partition, so the lifecycle of one order---such
as order placement followed by payment---can be consumed in order.
Random keys can distribute one order's events across different
partitions, making per-order ordering unreliable.

### Why do Gold windows appear late?

Gold uses 5-minute event-time windows and a 10-minute watermark. In
append mode, Spark emits a window only after the watermark has passed
the window's end. This allows a period for late events to arrive before
the aggregate is finalized. As a result, windows commonly appear around
10--15 minutes behind real time. With `availableNow=True`, the newest
windows may not appear until a later notebook run advances the
watermark.

### What does Silver filter?

-   **Replays:** repeated event IDs are removed by de-duplication.
-   **Broken records:** malformed JSON or records missing required
    fields are dropped or quarantined after parsing and validation.
-   **Very late events:** records arriving beyond the watermark may be
    ignored by stateful processing.

The Silver event-type count query and inspection of the resulting
records help validate the output. If a quarantine table is implemented,
inspect it separately to report the malformed-record count accurately.

## 10. Troubleshooting notes

  -----------------------------------------------------------------------
  Symptom                             Things to check
  ----------------------------------- -----------------------------------
  Producer reports missing            Confirm `.env` exists, variable
  environment variables               names match the Python code, and
                                      dotenv loading points to the
                                      correct file.

  No Kafka events appear              Check the bootstrap server, API
                                      key/secret, topic name, cluster
                                      permissions, and producer delivery
                                      callbacks.

  Silver is empty                     Check the Bronze table, JSON
                                      schema, timestamp conversion,
                                      required-field filters, and stream
                                      checkpoint.

  Duplicate records appear            Confirm the de-duplication key and
                                      watermark, and ensure the Silver
                                      checkpoint is persistent and
                                      unique.

  Gold table has no recent windows    Produce more events and rerun the
                                      notebook on Free Edition; the
                                      watermark must move past the window
                                      end.

  Streaming query refuses to start in Re-declare the watermark on the
  append mode                         Gold stream before the window
                                      aggregation.

  Airflow cannot connect to           Check the provider installation,
  Databricks                          connection ID, host, token,
                                      warehouse HTTP path, and workspace
                                      match.

  Airflow freshness task fails        Confirm that recent records have
                                      actually reached Silver and that
                                      the SQL uses the real timestamp
                                      column.
  -----------------------------------------------------------------------


## 11. Project write-up evidence to add

Before submitting the final report, record evidence from your own
execution:

-   One actual row from `atliq.streaming.gold_revenue_5min`, including
    `window_start`, `window_end`, `orders_paid`, and `revenue`.
-   Approximately when that row became visible in Databricks.
-   The actual Silver event-type counts and how duplicate or malformed
    events were checked.
-   The successful and failing Airflow run screenshots.

