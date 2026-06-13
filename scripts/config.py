
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine

# Load environment variables from .env if present (no-op if missing)
ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env")


def get_env(name: str, default: str = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Required environment variable '{name}' is not set")
    return value


# --- Database configuration -------------------------------------------------

POSTGRES_USER = os.environ.get("POSTGRES_USER", "ev_admin")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "ev_password_change_me")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "ev_telemetry")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")


def get_engine():
    """Return a SQLAlchemy engine connected to the hot storage (TimescaleDB)."""
    url = (
        f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )
    return create_engine(url)


# --- Path configuration ------------------------------------------------------

DATA_SOURCE_DIR = Path(os.environ.get("DATA_SOURCE_DIR", ROOT_DIR / "data" / "source"))
COLD_STORAGE_DIR = Path(os.environ.get("COLD_STORAGE_DIR", ROOT_DIR / "data" / "cold_storage"))
COLD_STORAGE_SUMMARY_DIR = Path(
    os.environ.get("COLD_STORAGE_SUMMARY_DIR", ROOT_DIR / "data" / "cold_storage_summary")
)

SOURCE_PARQUET = DATA_SOURCE_DIR / "telemetry.parquet"

# --- Domain constants ---------------------------------------------------------

STATION_IDS = [f"st-{i:03d}" for i in range(1, 11)]  # st-001 .. st-010
STATION_REGIONS = ["north", "south", "east", "west"]

NUM_DAYS = 30
READINGS_PER_DAY = 24 * 60  # one reading per minute
HOT_STORAGE_WINDOW_HOURS = 72

ANOMALY_VOLTAGE_STATION = "st-003"
ANOMALY_SESSION_STATION = "st-007"
