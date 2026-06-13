# Scalability Analysis

This document analyzes the limitations of the current single-node
implementation and proposes a redesign for handling roughly **100x** the
current data volume — i.e. hundreds of thousands of charging stations,
each emitting telemetry once per second instead of once per minute. That
represents an increase from ~432,000 records over 30 days to on the order
of tens of billions of records per month, with sustained ingest rates in
the hundreds of thousands to millions of events per second.

## 1. Bottlenecks in the Current Design

### 1.1 Single-process Python ingestion script (`ingest_data.py`)

The current ingestion script reads the entire source dataset into a single
pandas DataFrame in memory, then performs the dual write in one process.
At 100x scale:

- The full dataset would no longer fit in memory on a single machine.
- `pandas.DataFrame.to_sql` and `pyarrow.parquet.write_to_dataset` are
  single-threaded, batch-oriented operations. They cannot keep pace with a
  continuous stream of hundreds of thousands of events per second, and they
  assume a finite, bounded input ("read the whole file") rather than an
  unbounded stream.
- There is no back-pressure handling, retry logic, or partial-failure
  recovery — if the process crashes mid-write, the dual-write guarantee is
  broken with no way to resume cleanly.

This script would be the **first thing to break**, likely failing on memory
exhaustion long before it failed on raw throughput.

### 1.2 Single-node TimescaleDB instance (hot storage)

A single PostgreSQL/TimescaleDB instance, even with hypertable chunking,
has hard limits on:

- **Write throughput**: WAL (write-ahead log) writes and index maintenance
  on a single primary become the bottleneck well before millions of
  rows/second, even with batched inserts.
- **Connection count**: a fleet of edge ingestion agents opening direct
  connections to one database would exhaust `max_connections` quickly.
- **Disk I/O and storage growth**: even with a 72-hour retention window,
  100x the stations × 60x the frequency (1/sec vs 1/min) means roughly
  6,000x the row volume for the same retention window. A single node's
  local disk (and its IOPS ceiling) would be saturated.

### 1.3 Local filesystem for cold storage

Writing partitioned Parquet files to local disk (`./data/cold_storage/`)
assumes:

- A single machine has enough local disk capacity for the full historical
  dataset (at 100x scale, this would run into terabytes-to-petabytes).
- A single machine can sustain the write IOPS for continuous partition
  writes from many concurrent ingestion workers without file-locking or
  small-file proliferation problems (many small Parquet files per
  partition degrade scan performance).
- Downstream analytical tools (DuckDB) can read from that single disk —
  this doesn't scale to multiple distributed compute workers.

### 1.4 Network bandwidth into a single ingestion endpoint

At 100x scale, hundreds of thousands of charging stations streaming
telemetry to one ingestion process represents a significant aggregate
bandwidth requirement (even small JSON/binary payloads at 1Hz from 100k+
devices add up to substantial sustained traffic) concentrated on a single
network interface — a classic single point of failure and throughput
ceiling.

## 2. Proposed Redesign

### 2.1 Decouple ingestion with a message queue (Kafka)

Introduce **Apache Kafka** (or a managed equivalent such as AWS MSK /
Confluent Cloud) as the entry point for all telemetry:

- Each charging station (or a regional gateway aggregating many stations)
  publishes readings to a Kafka topic, partitioned by `station_id` (or
  `station_region` + `station_id` hash) to spread load across many Kafka
  partitions/brokers.
- Kafka absorbs ingestion spikes and provides durable, replayable storage
  of raw events, decoupling the rate of data production from the rate of
  downstream processing.
- This removes the single-process bottleneck entirely: producers and
  consumers scale independently, and a slow or failed downstream consumer
  no longer blocks ingestion.

### 2.2 Replace the Python ingestion script with a stream processing framework

Replace `ingest_data.py` with a distributed streaming job using
**Apache Spark Structured Streaming** or **Apache Flink**:

- The streaming job consumes from Kafka in parallel across many worker
  nodes, with each worker handling a subset of partitions.
- It performs the dual-write logic as two parallel streaming sinks:
  - A **hot sink** that writes micro-batches to the hot storage layer.
  - A **cold sink** that writes Parquet files to a distributed data lake.
- Built-in checkpointing provides exactly-once (or at-least-once with
  idempotent writes) semantics, fault tolerance, and the ability to resume
  from the last committed offset after a failure — addressing the recovery
  gap in the current design.

### 2.3 Scale hot storage with TimescaleDB clustering / distributed time-series DB

Options, in increasing order of operational complexity:

- **TimescaleDB multi-node** (distributed hypertables) or
  **Timescale Cloud**, which shards hypertable chunks across multiple
  data nodes by time and a partition key (e.g. `station_region`).
- Alternatively, adopt a purpose-built distributed time-series database
  such as **InfluxDB Enterprise/Cloud** or **VictoriaMetrics**, which are
  designed for very high cardinality and ingest rates with horizontal
  scaling.
- In either case, shard by `station_region` (or a hash of `station_id`) so
  that writes for different regions land on different nodes, and keep the
  retention window strictly enforced (e.g. via TimescaleDB's native
  `add_retention_policy`) so the hot tier stays small and fast regardless
  of total fleet size.
- Front the database cluster with a connection pooler (e.g. PgBouncer) so
  that the large number of streaming-job writer tasks don't each hold a
  dedicated database connection.

### 2.4 Scale cold storage with a cloud data lake

Replace the local `./data/cold_storage/` directory with an object-store
backed data lake:

- Write partitioned Parquet files to **Amazon S3** (or GCS / Azure Blob
  Storage), keeping the same `station_region=<region>/day=<YYYY-MM-DD>/`
  partitioning scheme, but adding a coarser top-level partition such as
  `month=YYYY-MM` to keep the number of objects per "directory" manageable.
- Use a table format such as **Apache Iceberg** or **Delta Lake** on top of
  S3 to get ACID transactions, schema evolution, and efficient compaction
  of the many small files that streaming writers naturally produce (this
  directly addresses the small-file problem from a high-frequency stream).
- Run analytical queries (the equivalent of `anomaly_detection.py` and
  `peak_load.py`) using a distributed query engine that can read directly
  from the data lake — **Spark SQL**, **Trino/Presto**, or **DuckDB** in a
  distributed/MotherDuck configuration for smaller-scale analytics.

### 2.5 Distributed compaction

The compaction job (`compact_data.py`) becomes a scheduled **Spark** (or
Flink batch) job rather than a single-process script:

- It runs as a periodic batch job (e.g. daily) over the data lake,
  identifying partitions older than the retention threshold.
- It performs the hourly aggregation in parallel across the cluster and
  writes the results back to the data lake's summary table (Iceberg/Delta),
  using the table format's compaction/rewrite features to also merge small
  files produced by streaming writes — solving two problems (lifecycle
  aggregation and small-file compaction) with one mechanism.

## 3. New Trade-offs Introduced

- **Operational complexity**: Kafka, Spark/Flink, and a distributed
  database/data lake each require their own cluster management,
  monitoring, and on-call expertise — a significant step up from a
  `docker-compose up` single-host setup.
- **Latency vs throughput**: streaming micro-batches introduce small
  end-to-end latency (seconds) compared to the (theoretical) immediacy of
  a direct synchronous write, in exchange for vastly higher sustainable
  throughput and resilience.
- **Cost model shift**: moving from local disk to cloud object storage and
  managed streaming/compute services shifts costs from fixed
  (server/disk capacity) to variable (storage volume, data transfer,
  compute-hours for Spark/Flink jobs) — this requires ongoing cost
  monitoring, especially around small-object storage costs and cross-AZ/
  cross-region data transfer.
- **Eventual consistency**: the dual-write is no longer atomic in the
  strict sense — hot and cold sinks may briefly diverge during failures
  or reprocessing, requiring idempotent writes (e.g. upserts keyed on
  `station_id` + `timestamp`) and periodic reconciliation jobs to detect
  and repair drift between the two storage layers.
