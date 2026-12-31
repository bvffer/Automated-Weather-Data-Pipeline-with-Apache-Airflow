"""Step 2: merge the recent raw files into one CSV without duplicates."""

import csv
import json

from weather_etl.settings import (
    PROCESSED_DIR, PROVIDER_PREFIXES, RAW_DIR, SAMPLE_PREFIX, env_int, new_file, use_sample_data,
)


def clean():
    files = recent_raw_files(max(env_int("WEATHER_CLEAN_MAX_RAW_FILES", 60), 1))
    if not files:
        print("clean: no raw files found")
        return

    temperatures = merge(files)
    path = new_file(PROCESSED_DIR, "weather_processed_", "csv")
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["timestamp", "temperature_C"])
        writer.writerows(sorted(temperatures.items()))
    print(f"clean: wrote {len(temperatures)} rows from {len(files)} files to {path}")


def recent_raw_files(limit):
    """Newest files first.

    Real and generated readings are never mixed. Files from older versions, named
    weather_raw_<time>.json, hold generated data and are skipped.
    """
    prefixes = (SAMPLE_PREFIX,) if use_sample_data() else PROVIDER_PREFIXES
    files = [path for path in RAW_DIR.glob("*.json") if path.name.startswith(prefixes)]
    return sorted(files, key=lambda path: path.stat().st_mtime, reverse=True)[:limit]


def merge(files):
    """Temperature by timestamp. The newest file wins; unreadable files are skipped."""
    temperatures = {}
    for path in files:
        try:
            records = json.loads(path.read_text(encoding="utf-8"))
        except ValueError:
            print(f"clean: skipped unreadable file {path}")
            continue
        for record in records:
            timestamp = record.get("timestamp")
            if not timestamp or timestamp in temperatures:
                continue
            try:
                temperatures[timestamp] = float(record.get("temperature_C"))
            except (TypeError, ValueError):
                continue
    return temperatures
