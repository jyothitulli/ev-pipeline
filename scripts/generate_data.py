
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import (  # noqa: E402
    STATION_IDS,
    STATION_REGIONS,
    NUM_DAYS,
    READINGS_PER_DAY,
    SOURCE_PARQUET,
    ANOMALY_VOLTAGE_STATION,
    ANOMALY_SESSION_STATION,
)

SEED = 42
VOLTAGE_MEAN = 240.0
VOLTAGE_STD = 2.0
CURRENT_MEAN = 15.0
CURRENT_STD = 1.0

# Anomaly configuration (0-indexed day numbers within the 30-day window)
VOLTAGE_SPIKE_DAY = 15
VOLTAGE_SPIKE_START_HOUR = 13
VOLTAGE_SPIKE_END_HOUR = 16  # spike covers hours [13, 16) -> 3 hours
VOLTAGE_SPIKE_VALUE_MEAN = 320.0
VOLTAGE_SPIKE_VALUE_STD = 5.0

SESSION_DROP_DAYS = [20, 21]  # two consecutive anomalous days for st-007
SESSION_DROP_TARGET = 8       # well under 20% of the ~144 daily average


def assign_region(station_id: str) -> str:
    """Deterministically map a station id to one of the 4 regions."""
    idx = int(station_id.split("-")[1]) - 1
    return STATION_REGIONS[idx % len(STATION_REGIONS)]


def generate_session_ids_for_day(rng, station_idx, day_idx, n_readings, target_session_count):
    """
    Generate a session_id array for one station-day with approximately
    `target_session_count` distinct sessions, spread (in order) across the
    day's minute-level readings. Session ids are globally unique by
    construction (encode station/day/session number).
    """
    if target_session_count < 1:
        target_session_count = 1
    # Split n_readings into target_session_count contiguous chunks
    boundaries = np.sort(rng.choice(np.arange(1, n_readings), size=target_session_count - 1, replace=False)) \
        if target_session_count > 1 else np.array([], dtype=int)
    boundaries = np.concatenate([[0], boundaries, [n_readings]])

    session_ids = np.zeros(n_readings, dtype=np.int64)
    base = (station_idx * 100_000) + (day_idx * 1_000)
    for session_num in range(target_session_count):
        start, end = boundaries[session_num], boundaries[session_num + 1]
        session_ids[start:end] = base + session_num
    return session_ids


def generate_dataset() -> pd.DataFrame:
    rng = np.random.default_rng(SEED)

    start_date = datetime(2024, 1, 1, tzinfo=timezone.utc)
    minute_offsets = np.arange(READINGS_PER_DAY)  # 0..1439

    all_frames = []

    for station_idx, station_id in enumerate(STATION_IDS):
        region = assign_region(station_id)

        for day_idx in range(NUM_DAYS):
            day_start = start_date + timedelta(days=day_idx)
            timestamps = [day_start + timedelta(minutes=int(m)) for m in minute_offsets]

            voltage = rng.normal(VOLTAGE_MEAN, VOLTAGE_STD, size=READINGS_PER_DAY)
            current = rng.normal(CURRENT_MEAN, CURRENT_STD, size=READINGS_PER_DAY)

            # --- Voltage spike anomaly for st-003 ---
            if station_id == ANOMALY_VOLTAGE_STATION and day_idx == VOLTAGE_SPIKE_DAY:
                spike_mask = (minute_offsets >= VOLTAGE_SPIKE_START_HOUR * 60) & \
                             (minute_offsets < VOLTAGE_SPIKE_END_HOUR * 60)
                voltage[spike_mask] = rng.normal(
                    VOLTAGE_SPIKE_VALUE_MEAN, VOLTAGE_SPIKE_VALUE_STD, size=spike_mask.sum()
                )

            # --- Session id generation ---
            if station_id == ANOMALY_SESSION_STATION and day_idx in SESSION_DROP_DAYS:
                target_sessions = SESSION_DROP_TARGET
            else:
                # ~1 session every ~10 minutes on average -> ~144 sessions/day
                target_sessions = int(rng.integers(120, 161))

            session_ids = generate_session_ids_for_day(
                rng, station_idx, day_idx, READINGS_PER_DAY, target_sessions
            )

            power = voltage * current

            df = pd.DataFrame({
                "timestamp": timestamps,
                "station_id": station_id,
                "station_region": region,
                "voltage": voltage,
                "current": current,
                "power": power,
                "session_id": session_ids,
            })
            all_frames.append(df)

    result = pd.concat(all_frames, ignore_index=True)
    result["timestamp"] = pd.to_datetime(result["timestamp"], utc=True).dt.tz_localize(None)
    result["station_id"] = result["station_id"].astype(str)
    result["station_region"] = result["station_region"].astype(str)
    result["voltage"] = result["voltage"].astype(np.float64)
    result["current"] = result["current"].astype(np.float64)
    result["power"] = result["power"].astype(np.float64)
    result["session_id"] = result["session_id"].astype(np.int64)

    # Sort for readability / determinism
    result = result.sort_values(["station_id", "timestamp"]).reset_index(drop=True)
    return result


def main():
    print("Generating synthetic EV charging telemetry dataset...")
    df = generate_dataset()

    print(f"Generated {len(df):,} rows")
    print(f"Columns: {list(df.columns)}")
    print(f"Date range: {df['timestamp'].min()} -> {df['timestamp'].max()}")

    SOURCE_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(SOURCE_PARQUET, index=False, engine="pyarrow")
    print(f"Wrote dataset to {SOURCE_PARQUET}")

    # Sanity check: confirm injected anomalies are present
    st007 = df[df["station_id"] == ANOMALY_SESSION_STATION].copy()
    st007["day"] = st007["timestamp"].dt.date
    daily_sessions = st007.groupby("day")["session_id"].nunique()
    anomalous_days = daily_sessions[daily_sessions < 50]
    print(f"\nSession-count anomaly check for {ANOMALY_SESSION_STATION}:")
    print(anomalous_days)

    st003 = df[df["station_id"] == ANOMALY_VOLTAGE_STATION]
    spike_rows = st003[st003["voltage"] > 300.0]
    print(f"\nVoltage spike anomaly check for {ANOMALY_VOLTAGE_STATION}: "
          f"{len(spike_rows)} rows with voltage > 300.0")
    if not spike_rows.empty:
        print(f"  Spike day: {spike_rows['timestamp'].dt.date.unique()}")


if __name__ == "__main__":
    main()
