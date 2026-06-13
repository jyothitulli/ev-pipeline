# EV Charging Time-Series Data Pipeline (Hot/Cold Storage)

A data pipeline for ingesting and analyzing simulated EV charging
telemetry using a dual hot/cold storage architecture:

- **Hot storage** (TimescaleDB): the last 72 hours of telemetry, optimized
  for fast point queries and real-time monitoring.
- **Cold storage** (partitioned Parquet on disk): the full 30-day history,
  partitioned by `station_region` and `day`, optimized for large analytical
  scans via DuckDB.

## Architecture

```
                ┌───────────────────────┐
                │  generate_data.py      │
                │  (synthetic telemetry) │
                └───────────┬────────────┘
                             │ telemetry.parquet
                             ▼
                ┌───────────────────────┐
                │  ingest_data.py        │
                │  (dual-write)          │
                └─────┬─────────────┬────┘
                      │             │
        last 72 hrs   │             │  full 30 days
                      ▼             ▼
        ┌─────────────────┐   ┌──────────────────────────┐
        │  TimescaleDB     │   │  cold_storage/            │
        │  (hot storage)   │   │  station_region=X/day=Y/  │
        │  telemetry table │   │  *.parquet                │
        └────────┬─────────┘   └────────────┬─────────────┘
                  │                          │
        rolling_avg.py            anomaly_detection.py
        (real-time queries)       peak_load.py
                                   (historical analysis)
                                              │
                                              ▼
                                   ┌───────────────────────┐
                                   │  compact_data.py        │
                                   │  -> cold_storage_summary │
                                   │     (hourly aggregates)  │
                                   └───────────────────────┘
```

## Project Structure

```
.
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── requirements.txt
├── README.md
├── SCALABILITY.md
├── scripts/
│   ├── config.py          # shared config & DB connection helper
│   ├── generate_data.py    # synthetic data generation
│   ├── ingest_data.py       # dual-write ingestion
│   └── compact_data.py      # data lifecycle / compaction
├── queries/
│   ├── rolling_avg.py        # hot storage: 1-hour rolling average power
│   ├── anomaly_detection.py  # cold storage: session-count anomalies
│   └── peak_load.py          # cold storage: peak load hour by region
└── data/
    ├── source/                 # generated source Parquet file
    ├── cold_storage/            # partitioned raw data (full 30 days)
    └── cold_storage_summary/    # hourly aggregates (compacted, >7 days old)
```

## Prerequisites

- Docker and Docker Compose

## Setup

1. Copy the environment file and adjust if needed:

   ```bash
   cp .env.example .env
   ```

2. Build and start the services:

   ```bash
   docker-compose up --build -d
   ```

   This starts:
   - `hot-db`: a TimescaleDB (PostgreSQL) container for hot storage,
     with a healthcheck so dependent services wait until it's ready.
   - `data-tools`: a Python container with all dependencies installed,
     used to run the pipeline scripts.

3. Verify both containers are healthy:

   ```bash
   docker-compose ps
   ```

## Running the Pipeline

All scripts are run inside the `data-tools` container, e.g.:

```bash
docker-compose exec data-tools python scripts/generate_data.py
```

### Step 1: Generate synthetic data

```bash
docker-compose exec data-tools python scripts/generate_data.py
```

Generates `./data/source/telemetry.parquet` containing 432,000 rows
(10 stations × 30 days × 1440 minutes/day), with two injected anomalies:

- **Voltage spike**: station `st-003` has voltage > 300.0 for several
  hours on one day.
- **Session count drop**: station `st-007` has its daily distinct
  `session_id` count drop below 20% of its average on two consecutive
  days.

### Step 2: Ingest data (dual-write)

```bash
docker-compose exec data-tools python scripts/ingest_data.py
```

- Writes the **full 30-day dataset** to `./data/cold_storage/`, partitioned
  as `station_region=<region>/day=<YYYY-MM-DD>/*.parquet`.
- Writes the **last 72 hours** of data to the `telemetry` hypertable in
  TimescaleDB (hot storage).

### Step 3: Run analytical queries

**1-hour rolling average power (hot storage):**

```bash
docker-compose exec data-tools python queries/rolling_avg.py st-001 2024-01-30T12:00:00
```

Output:
```json
{"station_id": "st-001", "timestamp": "2024-01-30T12:00:00", "avg_power_1h": 3600.12}
```

**Anomaly detection — session count drops (cold storage):**

```bash
docker-compose exec data-tools python queries/anomaly_detection.py st-007
```

Output:
```json
{"station_id": "st-007", "anomalous_dates": ["2024-01-21", "2024-01-22"]}
```

**Peak load hour by region (cold storage):**

```bash
docker-compose exec data-tools python queries/peak_load.py north south
```

Output:
```json
{"north": {"peak_hour_utc": 13}, "south": {"peak_hour_utc": 19}}
```

### Step 4: Compact old data

```bash
docker-compose exec data-tools python scripts/compact_data.py
```

For any (region, day) partition older than 7 days (relative to the latest
timestamp in the dataset), this:

1. Reads the raw 1-minute telemetry for that partition.
2. Aggregates it into hourly summaries
   (`station_region, day, hour, avg_power, max_voltage, session_count`).
3. Writes the result to `./data/cold_storage_summary/`, partitioned by
   `station_region` and `day`.
4. Removes the original raw partition directory.

## Notes on Connecting to the Database

Scripts running in the `data-tools` container connect to TimescaleDB using
the Docker Compose service name `hot-db` as the hostname (configured via
`POSTGRES_HOST` in `.env`), not `localhost`.

## Data Lifecycle Summary

| Layer                  | Granularity      | Retention       | Use Case                          |
|------------------------|------------------|-----------------|------------------------------------|
| Hot (TimescaleDB)       | 1-minute raw     | 72 hours        | Real-time dashboards, alerting     |
| Cold (`cold_storage/`)  | 1-minute raw     | Full 30 days (>7 days remaining after compaction) | BI, ML training, anomaly detection |
| Cold summary (`cold_storage_summary/`) | Hourly aggregates | Full history | Long-term trend analysis, cost-efficient storage |

See [SCALABILITY.md](./SCALABILITY.md) for a discussion of how this
architecture would need to evolve at 100x scale.
