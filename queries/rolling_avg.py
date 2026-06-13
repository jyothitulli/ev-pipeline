#!/usr/bin/env python3
"""
Query the hot storage (TimescaleDB) to compute the 1-hour rolling average
power for a given station, up to (and including) a given timestamp.

Usage:
    python queries/rolling_avg.py <station_id> <timestamp>

Example:
    python queries/rolling_avg.py st-001 2024-01-30T12:00:00

Output (JSON to stdout):
    {"station_id": "st-001", "timestamp": "2024-01-30T12:00:00", "avg_power_1h": 3600.12}
"""
import json
import sys
from datetime import timedelta
from pathlib import Path

import pandas as pd
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from config import get_engine  # noqa: E402


def main():
    if len(sys.argv) != 3:
        print("Usage: python rolling_avg.py <station_id> <timestamp>", file=sys.stderr)
        sys.exit(1)

    station_id = sys.argv[1]
    timestamp_str = sys.argv[2]
    ts = pd.to_datetime(timestamp_str)
    window_start = ts - timedelta(hours=1)

    engine = get_engine()
    query = text("""
        SELECT AVG(power) AS avg_power_1h
        FROM telemetry
        WHERE station_id = :station_id
          AND "timestamp" > :window_start
          AND "timestamp" <= :end_ts
    """)

    with engine.connect() as conn:
        result = conn.execute(
            query,
            {"station_id": station_id, "window_start": window_start, "end_ts": ts},
        ).fetchone()

    avg_power = result[0] if result and result[0] is not None else None

    output = {
        "station_id": station_id,
        "timestamp": timestamp_str,
        "avg_power_1h": float(avg_power) if avg_power is not None else None,
    }
    print(json.dumps(output))


if __name__ == "__main__":
    main()
