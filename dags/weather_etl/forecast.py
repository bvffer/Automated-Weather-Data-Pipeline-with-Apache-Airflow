"""Step 4: a simple temperature forecast for the next 7 days."""

import json
from collections import defaultdict
from datetime import timedelta
from statistics import fmean, linear_regression

from weather_etl.analyze import read_latest_processed
from weather_etl.settings import ANALYTICS_DIR, TIME_FORMAT, env, new_file, use_sample_data, utc_now

MIN_DAYS_FOR_TREND = 5
TEMPERATURE_RANGE = (-30.0, 60.0)


def predict_week():
    daily = daily_averages(read_latest_processed())
    if not daily:
        print("predict_week: no data")
        return

    today = utc_now().date()
    from_api, from_trend, history = forecast(daily, today)
    result = {
        "city": env("WEATHER_QUERY", "Cairo") or "Cairo",
        "sample_data": use_sample_data(),
        "history_days_used": len(history),
        "future_days_from_api": len(from_api),
        "generated_at": utc_now().strftime(TIME_FORMAT),
        "method": "hybrid_api_future_daily_average_plus_linear_fallback",
        "predictions": [
            {"date": day, "predicted_temp_C": temperature}
            for day, temperature in sorted({**from_api, **from_trend}.items())
        ],
    }
    path = new_file(ANALYTICS_DIR, "weather_forecast_7day_", "json")
    path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"predict_week: wrote {path}")


def daily_averages(rows):
    by_day = defaultdict(list)
    for timestamp, temperature in rows:
        by_day[timestamp[:10]].append(temperature)
    return {day: fmean(values) for day, values in sorted(by_day.items())}


def forecast(daily, today):
    """Use the API's own future days, and fill the missing ones from past days.

    Returns the days from the API, the filled days, and the past averages used.
    """
    targets = [(today + timedelta(days=step)).isoformat() for step in range(1, 8)]
    from_api = {day: round(daily[day], 2) for day in targets if day in daily}

    history = [average for day, average in daily.items() if day <= today.isoformat()] or list(daily.values())
    if len(history) < MIN_DAYS_FOR_TREND:
        # Too few days for a trend: repeat the latest known temperature.
        slope, intercept = 0.0, list(from_api.values())[-1] if from_api else history[-1]
    else:
        slope, intercept = linear_regression(range(len(history)), history)

    low, high = TEMPERATURE_RANGE
    from_trend = {}
    for step, day in enumerate(targets, start=1):
        if day not in from_api:
            value = intercept + slope * (len(history) - 1 + step)
            from_trend[day] = round(min(max(value, low), high), 2)
    return from_api, from_trend, history
