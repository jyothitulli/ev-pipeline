#!/usr/bin/env python3
"""
Query the cold storage (partitioned Parquet, via DuckDB) to find the hour
of the day (0-23, UTC) with the highest average power consumption across
all stations within each of two specified regions, over the entire
30-day dataset.

Usage:
    python queries/peak_load.py <region1> <region2>

Example:
    python queries/peak_load.py north south

Output (JSON to stdout):
    {"north": {"peak_hour_utc": 18}, "south": {"peak_hour_utc": 19}}
"""
import json
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from config import COLD_STORAGE_DIR  # noqa: E402


def peak_hour_for_region(con, glob_pattern: str, region: str) -> int:
    result = con.execute(
        """
        SELECT
            EXTRACT(hour FROM "timestamp")::INTEGER AS hour_of_day,
            AVG(power) AS avg_power
        FROM read_parquet(?, hive_partitioning = true)
        WHERE station_region = ?
        GROUP BY hour_of_day
        ORDER BY avg_power DESC
        LIMIT 1
        """,
        [glob_pattern, region],
    ).fetchone()

    if result is None:
        raise ValueError(f"No data found for region '{region}'")

    return int(result[0])


def main():
    if len(sys.argv) != 3:
        print("Usage: python peak_load.py <region1> <region2>", file=sys.stderr)
        sys.exit(1)

    region1, region2 = sys.argv[1], sys.argv[2]
    glob_pattern = str(COLD_STORAGE_DIR / "**" / "*.parquet")

    con = duckdb.connect()

    output = {
        region1: {"peak_hour_utc": peak_hour_for_region(con, glob_pattern, region1)},
        region2: {"peak_hour_utc": peak_hour_for_region(con, glob_pattern, region2)},
    }
    print(json.dumps(output))


if __name__ == "__main__":
    main()
