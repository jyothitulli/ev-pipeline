
import shutil
import sys
from datetime import timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import COLD_STORAGE_DIR, COLD_STORAGE_SUMMARY_DIR  # noqa: E402

COMPACTION_THRESHOLD_DAYS = 7


def get_max_timestamp(con, glob_pattern: str) -> pd.Timestamp:
    result = con.execute(
        "SELECT MAX(\"timestamp\") FROM read_parquet(?, hive_partitioning = true)",
        [glob_pattern],
    ).fetchone()
    return pd.Timestamp(result[0])


def find_partition_dirs(root: Path):
    """Yield (region, day, path) for each station_region=*/day=* directory."""
    for region_dir in sorted(root.glob("station_region=*")):
        if not region_dir.is_dir():
            continue
        region = region_dir.name.split("=", 1)[1]
        for day_dir in sorted(region_dir.glob("day=*")):
            if not day_dir.is_dir():
                continue
            day = day_dir.name.split("=", 1)[1]
            yield region, day, day_dir


def compact_partition(con, region: str, day: str, partition_dir: Path):
    glob_pattern = str(partition_dir / "*.parquet")

    summary_df = con.execute(
        """
        SELECT
            ? AS station_region,
            ? AS day,
            EXTRACT(hour FROM "timestamp")::INTEGER AS hour,
            AVG(power) AS avg_power,
            MAX(voltage) AS max_voltage,
            COUNT(DISTINCT session_id) AS session_count
        FROM read_parquet(?)
        GROUP BY hour
        ORDER BY hour
        """,
        [region, day, glob_pattern],
    ).fetchdf()

    summary_df["station_region"] = summary_df["station_region"].astype(str)
    summary_df["day"] = summary_df["day"].astype(str)
    summary_df["hour"] = summary_df["hour"].astype("int32")
    summary_df["avg_power"] = summary_df["avg_power"].astype("float64")
    summary_df["max_voltage"] = summary_df["max_voltage"].astype("float64")
    summary_df["session_count"] = summary_df["session_count"].astype("int64")

    table = pa.Table.from_pandas(summary_df, preserve_index=False)

    COLD_STORAGE_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)
    pq.write_to_dataset(
        table,
        root_path=str(COLD_STORAGE_SUMMARY_DIR),
        partition_cols=["station_region", "day"],
        existing_data_behavior="overwrite_or_ignore",
    )

    return len(summary_df)


def main():
    if not COLD_STORAGE_DIR.exists():
        raise FileNotFoundError(
            f"Cold storage directory not found at {COLD_STORAGE_DIR}. "
            f"Run scripts/ingest_data.py first."
        )

    con = duckdb.connect()
    glob_pattern = str(COLD_STORAGE_DIR / "**" / "*.parquet")

    max_ts = get_max_timestamp(con, glob_pattern)
    cutoff_date = (max_ts - timedelta(days=COMPACTION_THRESHOLD_DAYS)).date()
    print(f"Max timestamp in dataset: {max_ts}")
    print(f"Compacting all partitions with day < {cutoff_date} "
          f"(older than {COMPACTION_THRESHOLD_DAYS} days)")

    compacted_count = 0
    removed_dirs = []

    for region, day, partition_dir in find_partition_dirs(COLD_STORAGE_DIR):
        day_date = pd.to_datetime(day).date()
        if day_date >= cutoff_date:
            continue

        print(f"  Compacting station_region={region}, day={day} ...")
        n_hours = compact_partition(con, region, day, partition_dir)
        print(f"    -> wrote {n_hours} hourly summary rows")
        compacted_count += 1

        # Remove the original raw partition directory now that it's compacted
        shutil.rmtree(partition_dir)
        removed_dirs.append(str(partition_dir))

    print(f"\nCompaction complete. {compacted_count} (region, day) partitions compacted.")
    if removed_dirs:
        print(f"Removed {len(removed_dirs)} raw partition directories.")


if __name__ == "__main__":
    main()
