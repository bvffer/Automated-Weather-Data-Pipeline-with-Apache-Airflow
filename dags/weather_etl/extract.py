"""Step 1: read hourly temperatures from the weather API and save the raw JSON."""

import json
import random
from datetime import datetime, timedelta, timezone

import requests

from weather_etl.settings import RAW_DIR, SAMPLE_PREFIX, TIME_FORMAT, env, env_int, new_file, use_sample_data, utc_now

PLACEHOLDER_KEY = "your_api_key_here"


def extract():
    """Save one raw file.

    Raises an error when the API key is missing or the request fails, so the run is
    marked as failed instead of continuing with made-up readings. Generated data is
    only used when WEATHER_USE_SAMPLE_DATA is true.
    """
    if use_sample_data():
        prefix, records = SAMPLE_PREFIX, generate_sample()
    else:
        provider = env("WEATHER_PROVIDER", "weatherapi").lower()
        prefix, records = f"weather_raw_{provider.removesuffix('.com')}_", fetch(provider)

    path = new_file(RAW_DIR, prefix, "json")
    path.write_text(json.dumps(records, indent=2), encoding="utf-8")
    print(f"extract: wrote {len(records)} records to {path}")


def fetch(provider):
    """Hourly records from the chosen provider."""
    api_key = env("WEATHER_API_KEY")
    if not api_key or api_key == PLACEHOLDER_KEY:
        raise ValueError(
            "WEATHER_API_KEY is not set. Add it to .env, or set "
            "WEATHER_USE_SAMPLE_DATA=true to run with generated data."
        )
    if provider in ("weatherapi", "weatherapi.com"):
        records = fetch_weatherapi(api_key)
    elif provider == "openweathermap":
        records = fetch_openweathermap(api_key)
    else:
        raise ValueError(f"Unknown WEATHER_PROVIDER: {provider}")
    if not records:
        raise RuntimeError(f"{provider} returned no hourly temperatures")
    return records


def fetch_weatherapi(api_key):
    query = env("WEATHER_QUERY", "Cairo") or coordinates("{lat},{lon}")
    body = get_json("https://api.weatherapi.com/v1/forecast.json", {
        "key": api_key,
        "q": query,
        "days": min(max(env_int("WEATHER_FORECAST_DAYS", 7), 1), 10),
        "aqi": "no",
        "alerts": "no",
    })
    days = body.get("forecast", {}).get("forecastday", [])
    hours = [hour for day in days for hour in day.get("hour", [])]
    return [{**record, "city": query} for record in to_records(hours, "time_epoch", "temp_c")]


def fetch_openweathermap(api_key):
    body = get_json("https://api.openweathermap.org/data/2.5/onecall", {
        "lat": coordinates("{lat}"),
        "lon": coordinates("{lon}"),
        "exclude": "minutely,daily,alerts,current",
        "units": "metric",
        "appid": api_key,
    })
    return to_records(body.get("hourly", [])[:24], "dt", "temp")


def coordinates(template):
    return template.format(lat=env("WEATHER_LAT", "51.5074"), lon=env("WEATHER_LON", "-0.1278"))


def get_json(url, params):
    """Read JSON. Errors never contain the URL, because it includes the API key."""
    host = url.split("/")[2]
    try:
        response = requests.get(url, params=params, timeout=30)
        if response.status_code == 200:
            return response.json()
    except requests.RequestException as error:
        raise RuntimeError(f"Could not read data from {host}: {type(error).__name__}") from None
    raise RuntimeError(f"{host} returned HTTP {response.status_code}")


def to_records(hours, time_key, temperature_key):
    """Keep the hours that have a valid time and temperature."""
    records = []
    for hour in hours:
        try:
            time = datetime.fromtimestamp(int(hour[time_key]), timezone.utc)
            temperature = float(hour[temperature_key])
        except (KeyError, TypeError, ValueError):
            continue
        records.append({"timestamp": time.strftime(TIME_FORMAT), "temperature_C": temperature})
    return records


def generate_sample():
    """24 hours of invented temperatures, for trying the pipeline without an API key."""
    now = utc_now()
    return [
        {
            "timestamp": (now - timedelta(hours=hour)).strftime(TIME_FORMAT),
            "temperature_C": round(15.0 + hour % 10 + random.random() * 3 - 1.5, 2),
        }
        for hour in range(24)
    ]
