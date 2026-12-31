"""Settings from the environment, folders and small file helpers."""

import os
from datetime import datetime, timezone
from pathlib import Path

# Relative to the working directory, which is /opt/airflow in the containers.
RAW_DIR = Path("data/raw")
PROCESSED_DIR = Path("data/processed")
ANALYTICS_DIR = Path("data/analytics")

PROVIDER_PREFIXES = ("weather_raw_weatherapi_", "weather_raw_openweathermap_")
SAMPLE_PREFIX = "weather_raw_sample_"
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def env(name, default=""):
    return os.environ.get(name, default).strip()


def env_int(name, default):
    try:
        return int(env(name, str(default)))
    except ValueError:
        return default


def use_sample_data():
    """True when the pipeline should run on generated data instead of the API."""
    return env("WEATHER_USE_SAMPLE_DATA").lower() == "true"


def utc_now():
    return datetime.now(timezone.utc)


def new_file(folder, prefix, extension):
    """Path of a new file named after the current time, in a folder that exists."""
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f"{prefix}{utc_now():%Y%m%dT%H%M%SZ}.{extension}"


def latest_file(folder, pattern):
    """Most recently changed file that matches, or None."""
    return max(folder.glob(pattern), key=lambda path: path.stat().st_mtime, default=None)
