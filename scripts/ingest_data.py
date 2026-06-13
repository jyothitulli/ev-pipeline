
import sys
from datetime import timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import (  # noqa: E402
    SOURCE_PARQUET,
    COLD_STORAGE_DIR,
    HOT_STORAGE_WINDOW_HOURS,
    get_engine,
)

CREATE_HYPERTABLE_SQL = """
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS telemetry (
    "timestamp" TIMESTAMP NOT NULL,
    station_id TEXT NOT NULL,
    station_region TEXT NOT NULL,
    voltage DOUBLE PRECISION NOT NULL,
    "current" DOUBLE PRECISION NOT NULL,
    power DOUBLE PRECISION NOT NULL,
    session_id BIGINT NOT NULL
);

SELECT create_hypertable('telemetry', 'timestamp', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_telemetry_station_time
    ON telemetry (station_id, "timestamp" DESC);
"""


def write_cold_storage(df: pd.DataFrame) -> None:
    print(f"Writing full dataset ({len(df):,} rows) to cold storage at {COLD_STORAGE_DIR} ...")

    cold_df = df.copy()
    cold_df["day"] = cold_df["timestamp"].dt.date.astype(str)

    table = pa.Table.from_pandas(cold_df, preserve_index=False)

    COLD_STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    pq.write_to_dataset(
        table,
        root_path=str(COLD_STORAGE_DIR),
        partition_cols=["station_region", "day"],
        existing_data_behavior="overwrite_or_ignore",
    )
    print("Cold storage write complete.")


def write_hot_storage(df: pd.DataFrame) -> None:
    max_ts = df["timestamp"].max()
    cutoff = max_ts - timedelta(hours=HOT_STORAGE_WINDOW_HOURS)

    hot_df = df[df["timestamp"] > cutoff].copy()
    print(f"Hot storage window: ({cutoff}, {max_ts}] -> {len(hot_df):,} rows")

    engine = get_engine()
    with engine.begin() as conn:
        print("Ensuring TimescaleDB hypertable schema exists...")
        for statement in CREATE_HYPERTABLE_SQL.strip().split(";"):
            statement = statement.strip()
            if statement:
                conn.execute(text(statement))

        print("Clearing any existing rows in telemetry hypertable (idempotent re-run)...")
        conn.execute(text("TRUNCATE telemetry"))

    print(f"Writing {len(hot_df):,} rows to hot storage (TimescaleDB)...")
    hot_df.to_sql(
        "telemetry",
        engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=5000,
    )
    print("Hot storage write complete.")


def main():
    if not SOURCE_PARQUET.exists():
        raise FileNotFoundError(
            f"Source file not found at {SOURCE_PARQUET}. "
            f"Run scripts/generate_data.py first."
        )

    print(f"Reading source data from {SOURCE_PARQUET} ...")
    df = pd.read_parquet(SOURCE_PARQUET)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    print(f"Loaded {len(df):,} rows")

    write_cold_storage(df)
    write_hot_storage(df)

    print("\nIngestion complete. Dual-write to hot and cold storage finished.")


if __name__ == "__main__":
    main()
