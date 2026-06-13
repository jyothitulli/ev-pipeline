#!/usr/bin/env python3
"""
Query the cold storage (partitioned Parquet, via DuckDB) to detect days
with anomalous session counts for a given station.

For the specified station, this script:
  1. Computes the total number of distinct session_ids per day over the
     full 30-day period.
  2. Computes the mean and standard deviation of that daily session count.
  3. Flags any day where the session count's z-score
     (z = (value - mean) / std_dev) is greater than 2.0 in absolute terms
     on the low side (i.e. anomalously LOW session counts), since a
     z-score > 2.0 in magnitude indicates a statistically unusual day.

Usage:
    python queries/anomaly_detection.py <station_id>

Output (JSON to stdout):
    {"station_id": "st-007", "anomalous_dates": ["2024-01-21", "2024-01-22"]}
"""
import json
import sys
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from config import COLD_STORAGE_DIR  # noqa: E402


def main():
    if len(sys.argv) != 2:
        print("Usage: python anomaly_detection.py <station_id>", file=sys.stderr)
        sys.exit(1)

    station_id = sys.argv[1]
    glob_pattern = str(COLD_STORAGE_DIR / "**" / "*.parquet")

    con = duckdb.connect()

    daily_counts = con.execute(
        """
        SELECT
            day,
            COUNT(DISTINCT session_id) AS session_count
        FROM read_parquet(?, hive_partitioning = true)
        WHERE station_id = ?
        GROUP BY day
        ORDER BY day
        """,
        [glob_pattern, station_id],
    ).fetchdf()

    if daily_counts.empty:
        print(json.dumps({"station_id": station_id, "anomalous_dates": []}))
        return

    mean = daily_counts["session_count"].mean()
    std = daily_counts["session_count"].std(ddof=0)

    if std == 0 or pd_isna(std):
        anomalous_dates = []
    else:
        daily_counts["z_score"] = (daily_counts["session_count"] - mean) / std
        anomalous = daily_counts[daily_counts["z_score"].abs() > 2.0]
        anomalous_dates = sorted(
            pd.to_datetime(d).strftime("%Y-%m-%d") for d in anomalous["day"]
        )

    output = {
        "station_id": station_id,
        "anomalous_dates": anomalous_dates,
    }
    print(json.dumps(output))


def pd_isna(value) -> bool:
    try:
        import math
        return math.isnan(value)
    except TypeError:
        return False


if __name__ == "__main__":
    main()
