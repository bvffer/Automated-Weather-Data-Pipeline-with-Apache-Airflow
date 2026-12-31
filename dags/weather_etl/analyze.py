"""Step 3: lowest, highest and average temperature."""

import csv
import json

from weather_etl.settings import (
    ANALYTICS_DIR, PROCESSED_DIR, TIME_FORMAT, latest_file, new_file, use_sample_data, utc_now,
)


def read_latest_processed():
    """(timestamp, temperature) rows of the newest processed file."""
    path = latest_file(PROCESSED_DIR, "*.csv")
    if path is None:
        return []
    with path.open(newline="", encoding="utf-8") as file:
        return [(row["timestamp"], float(row["temperature_C"])) for row in csv.DictReader(file)]


def analyze():
    temperatures = [temperature for _, temperature in read_latest_processed()]
    if not temperatures:
        print("analyze: no data")
        return

    summary = {
        "count": len(temperatures),
        "sample_data": use_sample_data(),
        "avg_temp_C": round(sum(temperatures) / len(temperatures), 2),
        "min_temp_C": min(temperatures),
        "max_temp_C": max(temperatures),
        "generated_at": utc_now().strftime(TIME_FORMAT),
    }
    path = new_file(ANALYTICS_DIR, "weather_summary_", "json")
    path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"analyze: wrote {path}")
