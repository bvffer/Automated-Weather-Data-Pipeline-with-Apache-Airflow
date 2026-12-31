"""
weather_dag.py
--------------
Apache Airflow DAG for the Weather Data ETL Pipeline.

Pipeline stages:
    1. Extract  – Pull raw weather data from an external source (e.g. Open-Meteo API).
    2. Clean    – Validate, deduplicate, and normalise the raw data.
    3. Analyze  – Aggregate and derive metrics; write results to the analytics store.
    4. Predict  – Build a simple 7-day forecast from a larger historical window.
"""

from datetime import datetime, timedelta
import os
import json
import random
import requests

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

# ---------------------------------------------------------------------------
# Default arguments applied to every task in this DAG
# ---------------------------------------------------------------------------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

PROVIDER_PREFIXES = ('weather_raw_weatherapi_', 'weather_raw_openweathermap_')
SAMPLE_PREFIX = 'weather_raw_sample_'


def use_sample_data():
    """True when the pipeline should run on generated data instead of the API."""
    return os.environ.get('WEATHER_USE_SAMPLE_DATA', '').strip().lower() == 'true'


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="weather_etl_pipeline",
    description="ETL + forecast pipeline for weather data: extract, clean, analyze, predict",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["weather", "etl"],
) as dag:

    # -----------------------------------------------------------------------
    # Task 1 – Extract
    # Purpose : Fetch raw weather data and save it to data/raw/.
    # -----------------------------------------------------------------------
    def extract():
        """Fetch hourly weather data from the configured provider.

        Raises an error when the API key is missing or the request fails, so the
        run is marked as failed instead of continuing with made-up readings.
        Set `WEATHER_USE_SAMPLE_DATA=true` to try the pipeline without an API key.

        Supported providers: WeatherAPI (`weatherapi`) and OpenWeatherMap (`openweathermap`).
        Configure `WEATHER_API_KEY`, `WEATHER_QUERY`, `WEATHER_LAT`, and
        `WEATHER_LON` in `.env`.
        """
        print('extract: starting')
        raw_dir = os.path.join(os.getcwd(), 'data', 'raw')
        if not os.path.exists(raw_dir):
            os.makedirs(raw_dir)

        api_key = os.environ.get('WEATHER_API_KEY', '').strip()
        provider = os.environ.get('WEATHER_PROVIDER', 'weatherapi').strip().lower()
        weather_query = os.environ.get('WEATHER_QUERY', 'Cairo').strip()
        lat = os.environ.get('WEATHER_LAT', '51.5074').strip()
        lon = os.environ.get('WEATHER_LON', '-0.1278').strip()
        forecast_days_raw = os.environ.get('WEATHER_FORECAST_DAYS', '7').strip()
        try:
            forecast_days = int(forecast_days_raw)
        except Exception:
            forecast_days = 7
        if forecast_days < 1:
            forecast_days = 1
        if forecast_days > 10:
            forecast_days = 10

        if not use_sample_data():
            if not api_key or api_key == 'your_api_key_here':
                raise ValueError(
                    'WEATHER_API_KEY is not set. Add it to .env, or set '
                    'WEATHER_USE_SAMPLE_DATA=true to run with generated data.'
                )
            try:
                if provider == 'openweathermap':
                    url = 'https://api.openweathermap.org/data/2.5/onecall'
                    params = {
                        'lat': lat,
                        'lon': lon,
                        'exclude': 'minutely,daily,alerts,current',
                        'units': 'metric',
                        'appid': api_key,
                    }
                    resp = requests.get(url, params=params, timeout=30)
                    if resp.status_code == 200:
                        body = resp.json()
                        hourly = body.get('hourly', [])
                        records = []
                        i = 0
                        while i < len(hourly) and i < 24:
                            h = hourly[i]
                            dt = h.get('dt')
                            try:
                                ts = datetime.utcfromtimestamp(dt).strftime('%Y-%m-%dT%H:%M:%SZ')
                            except Exception:
                                ts = datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')
                            tval = h.get('temp')
                            try:
                                tnum = float(tval)
                            except Exception:
                                tnum = None
                            if tnum is not None:
                                records.append({'timestamp': ts, 'temperature_C': tnum})
                            i = i + 1

                        if not records:
                            raise RuntimeError('{} returned no hourly temperatures'.format(provider))
                        stamp = datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')
                        out_file = os.path.join(raw_dir, 'weather_raw_openweathermap_{}.json'.format(stamp))
                        f = open(out_file, 'w')
                        json.dump(records, f, indent=2)
                        f.close()
                        print('extract: wrote', out_file)
                        return
                    else:
                        print('extract: provider request failed', resp.status_code, resp.text)
                        raise RuntimeError('{} returned HTTP {}'.format(provider, resp.status_code))
                elif provider == 'weatherapi' or provider == 'weatherapi.com':
                    url = 'https://api.weatherapi.com/v1/forecast.json'
                    if weather_query:
                        q_value = weather_query
                    else:
                        q_value = f"{lat},{lon}"
                    params = {
                        'key': api_key,
                        'q': q_value,
                        'days': forecast_days,
                        'aqi': 'no',
                        'alerts': 'no',
                    }
                    resp = requests.get(url, params=params, timeout=30)
                    if resp.status_code == 200:
                        body = resp.json()
                        forecast = body.get('forecast', {})
                        fd = forecast.get('forecastday', [])
                        records = []
                        day_index = 0
                        while day_index < len(fd):
                            day_obj = fd[day_index]
                            hours = day_obj.get('hour', [])
                            i2 = 0
                            while i2 < len(hours):
                                h = hours[i2]
                                dt = h.get('time_epoch')
                                try:
                                    ts = datetime.utcfromtimestamp(int(dt)).strftime('%Y-%m-%dT%H:%M:%SZ')
                                except Exception:
                                    ts = datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')
                                tval = h.get('temp_c')
                                try:
                                    tnum = float(tval)
                                except Exception:
                                    tnum = None
                                if tnum is not None:
                                    records.append({'timestamp': ts, 'temperature_C': tnum, 'city': q_value})
                                i2 = i2 + 1
                            day_index = day_index + 1
                        if not records:
                            raise RuntimeError('{} returned no hourly temperatures'.format(provider))
                        stamp = datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')
                        out_file = os.path.join(raw_dir, 'weather_raw_weatherapi_{}.json'.format(stamp))
                        f = open(out_file, 'w')
                        json.dump(records, f, indent=2)
                        f.close()
                        print('extract: wrote', out_file)
                        return
                    else:
                        print('extract: provider request failed', resp.status_code, resp.text)
                        raise RuntimeError('{} returned HTTP {}'.format(provider, resp.status_code))
                else:
                    raise ValueError('Unknown WEATHER_PROVIDER: {}'.format(provider))
            except requests.RequestException as e:
                # The message of the original error contains the URL with the API key.
                raise RuntimeError(
                    'Could not read data from {}: {}'.format(provider, type(e).__name__)
                ) from None

        # Sample data, only when WEATHER_USE_SAMPLE_DATA is true
        print('extract: WEATHER_USE_SAMPLE_DATA is true, writing generated data')
        now = datetime.utcnow()
        stamp = now.strftime('%Y%m%dT%H%M%SZ')
        out_file = os.path.join(raw_dir, '{}{}.json'.format(SAMPLE_PREFIX, stamp))

        base_temp = 15.0
        records = []
        i = 0
        while i < 24:
            ts = now - timedelta(hours=i)
            ts_str = ts.strftime('%Y-%m-%dT%H:%M:%SZ')
            # simple synthetic temperature pattern with small noise
            t = base_temp + (i % 10) + (random.random() * 3 - 1.5)
            t = float(round(t, 2))
            rec = {
                'timestamp': ts_str,
                'temperature_C': t,
            }
            records.append(rec)
            i = i + 1

        f = open(out_file, 'w')
        json.dump(records, f, indent=2)
        f.close()
        print('extract: wrote', out_file)

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    # -----------------------------------------------------------------------
    # Task 2 – Clean
    # Purpose : Read raw data, apply cleaning rules, write to data/processed/.
    # -----------------------------------------------------------------------
    def clean():
        """Read a larger window of raw files, deduplicate and normalise values,
        then write a single processed CSV to data/processed/.
        """
        print('clean: starting')
        raw_dir = os.path.join(os.getcwd(), 'data', 'raw')
        if not os.path.exists(raw_dir):
            print('clean: raw dir missing, nothing to do')
            return

        max_files_raw = os.environ.get('WEATHER_CLEAN_MAX_RAW_FILES', '60').strip()
        try:
            max_files = int(max_files_raw)
        except Exception:
            max_files = 60
        if max_files < 1:
            max_files = 1

        # Real and generated readings are never mixed. Files written by older
        # versions as weather_raw_<time>.json hold generated data and are skipped.
        prefixes = (SAMPLE_PREFIX,) if use_sample_data() else PROVIDER_PREFIXES

        # collect raw json files with mtimes
        raw_files = []
        for name in os.listdir(raw_dir):
            if not name.startswith(prefixes) or not name.endswith('.json'):
                continue
            path = os.path.join(raw_dir, name)
            try:
                m = os.path.getmtime(path)
            except Exception:
                continue
            raw_files.append({'path': path, 'mtime': m})

        if len(raw_files) == 0:
            print('clean: no raw json files found')
            return

        def _raw_sort_key(r):
            return r['mtime']

        raw_files.sort(key=_raw_sort_key, reverse=True)

        selected = []
        idx = 0
        while idx < len(raw_files) and idx < max_files:
            selected.append(raw_files[idx]['path'])
            idx = idx + 1

        # merge records from selected files
        seen = set()
        cleaned = []
        file_index = 0
        while file_index < len(selected):
            raw_file = selected[file_index]
            f = open(raw_file, 'r')
            try:
                raw_records = json.load(f)
            except Exception:
                raw_records = []
            f.close()

            i = 0
            while i < len(raw_records):
                rec = raw_records[i]
                ts = rec.get('timestamp')
                if not ts:
                    i = i + 1
                    continue
                if ts in seen:
                    i = i + 1
                    continue
                seen.add(ts)
                tval = rec.get('temperature_C')
                try:
                    tnum = float(tval)
                except Exception:
                    i = i + 1
                    continue
                cleaned.append({'timestamp': ts, 'temperature_C': tnum})
                i = i + 1

            file_index = file_index + 1

        # sort by timestamp (strings are ISO formatted)
        def _sort_key(r):
            return r['timestamp']

        cleaned.sort(key=_sort_key)

        processed_dir = os.path.join(os.getcwd(), 'data', 'processed')
        if not os.path.exists(processed_dir):
            os.makedirs(processed_dir)

        out_file = os.path.join(processed_dir, 'weather_processed_{}.csv'.format(datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')))
        fh = open(out_file, 'w')
        fh.write('timestamp,temperature_C\n')
        j = 0
        while j < len(cleaned):
            r = cleaned[j]
            line = r['timestamp'] + ',' + str(r['temperature_C']) + '\n'
            fh.write(line)
            j = j + 1
        fh.close()
        print('clean: wrote', out_file)
        print('clean: used raw files =', len(selected), 'rows =', len(cleaned))

    clean_task = PythonOperator(
        task_id="clean",
        python_callable=clean,
    )

    # -----------------------------------------------------------------------
    # Task 3 – Analyze
    # Purpose : Compute aggregates / metrics and write to data/analytics/.
    # -----------------------------------------------------------------------
    def analyze():
        """Read latest processed CSV and compute simple summary metrics.

        Outputs a small JSON summary to data/analytics/.
        """
        print('analyze: starting')
        processed_dir = os.path.join(os.getcwd(), 'data', 'processed')
        if not os.path.exists(processed_dir):
            print('analyze: processed dir missing, nothing to do')
            return

        latest = None
        latest_mtime = None
        for name in os.listdir(processed_dir):
            if not name.endswith('.csv'):
                continue
            path = os.path.join(processed_dir, name)
            try:
                m = os.path.getmtime(path)
            except Exception:
                continue
            if latest is None or m > latest_mtime:
                latest = path
                latest_mtime = m

        if latest is None:
            print('analyze: no processed CSV found')
            return

        fh = open(latest, 'r')
        lines = fh.readlines()
        fh.close()

        if len(lines) <= 1:
            print('analyze: no data rows in', latest)
            return

        # compute min, max, avg
        count = 0
        total = 0.0
        min_temp = None
        max_temp = None
        k = 1
        while k < len(lines):
            ln = lines[k].strip()
            if not ln:
                k = k + 1
                continue
            parts = ln.split(',')
            if len(parts) < 2:
                k = k + 1
                continue
            try:
                t = float(parts[1])
            except Exception:
                k = k + 1
                continue
            if min_temp is None or t < min_temp:
                min_temp = t
            if max_temp is None or t > max_temp:
                max_temp = t
            total = total + t
            count = count + 1
            k = k + 1

        if count == 0:
            print('analyze: no numeric values found')
            return

        avg = total / float(count)

        analytics_dir = os.path.join(os.getcwd(), 'data', 'analytics')
        if not os.path.exists(analytics_dir):
            os.makedirs(analytics_dir)

        summary = {
            'count': count,
            'sample_data': use_sample_data(),
            'avg_temp_C': float(round(avg, 2)),
            'min_temp_C': min_temp,
            'max_temp_C': max_temp,
            'generated_at': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
        }

        out_summary = os.path.join(analytics_dir, 'weather_summary_{}.json'.format(datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')))
        fsum = open(out_summary, 'w')
        json.dump(summary, fsum, indent=2)
        fsum.close()
        print('analyze: wrote', out_summary)

    analyze_task = PythonOperator(
        task_id="analyze",
        python_callable=analyze,
    )

    # -----------------------------------------------------------------------
    # Task 4 – Predict Week
    # Purpose : Build a 7-day prediction using API future hours first,
    #           then fallback to a trend from historical daily averages.
    # -----------------------------------------------------------------------
    def predict_week():
        """Create a 7-day temperature forecast.

        Method:
        1) Use upcoming daily averages already present in processed data
           (coming from WeatherAPI hourly forecast values).
        2) If some future days are missing, fill only missing days using a
           simple linear trend fitted on historical daily averages.
        """
        print('predict_week: starting')
        processed_dir = os.path.join(os.getcwd(), 'data', 'processed')
        if not os.path.exists(processed_dir):
            print('predict_week: processed dir missing, nothing to do')
            return

        latest = None
        latest_mtime = None
        for name in os.listdir(processed_dir):
            if not name.endswith('.csv'):
                continue
            path = os.path.join(processed_dir, name)
            try:
                m = os.path.getmtime(path)
            except Exception:
                continue
            if latest is None or m > latest_mtime:
                latest = path
                latest_mtime = m

        if latest is None:
            print('predict_week: no processed CSV found')
            return

        fh = open(latest, 'r')
        lines = fh.readlines()
        fh.close()

        if len(lines) <= 1:
            print('predict_week: no data rows in', latest)
            return

        # aggregate daily sums/counts from processed hourly rows
        daily = {}
        k = 1
        while k < len(lines):
            ln = lines[k].strip()
            if not ln:
                k = k + 1
                continue
            parts = ln.split(',')
            if len(parts) < 2:
                k = k + 1
                continue
            ts = parts[0]
            day = ts[0:10]
            try:
                t = float(parts[1])
            except Exception:
                k = k + 1
                continue

            if day not in daily:
                daily[day] = {'sum': 0.0, 'count': 0}
            daily[day]['sum'] = daily[day]['sum'] + t
            daily[day]['count'] = daily[day]['count'] + 1
            k = k + 1

        day_keys = list(daily.keys())
        day_keys.sort()
        if len(day_keys) == 0:
            print('predict_week: no valid daily records')
            return

        today_date = datetime.utcnow().date()
        today_text = today_date.strftime('%Y-%m-%d')

        # target next 7 calendar days
        target_days = []
        step = 1
        while step <= 7:
            target_days.append((today_date + timedelta(days=step)).strftime('%Y-%m-%d'))
            step = step + 1

        # use available future daily averages directly (best source)
        predictions = []
        p_i = 0
        while p_i < len(target_days):
            d = target_days[p_i]
            if d in daily and daily[d]['count'] > 0:
                avg_d = float(daily[d]['sum']) / float(daily[d]['count'])
                predictions.append({'date': d, 'predicted_temp_C': float(round(avg_d, 2))})
            p_i = p_i + 1

        # build map of days already predicted from future API-derived data
        predicted_days_map = {}
        map_i = 0
        while map_i < len(predictions):
            pred_row = predictions[map_i]
            predicted_days_map[pred_row['date']] = pred_row['predicted_temp_C']
            map_i = map_i + 1

        # fallback only for missing target days: linear trend over history (<= today)
        history_days = []
        h_i = 0
        while h_i < len(day_keys):
            d = day_keys[h_i]
            if d <= today_text and daily[d]['count'] > 0:
                history_days.append(d)
            h_i = h_i + 1

        if len(history_days) == 0:
            # fallback to all known days if no explicit historical partition exists
            h_i = 0
            while h_i < len(day_keys):
                d = day_keys[h_i]
                if daily[d]['count'] > 0:
                    history_days.append(d)
                h_i = h_i + 1

        history_avg = []
        h_j = 0
        while h_j < len(history_days):
            d = history_days[h_j]
            avg_d = float(daily[d]['sum']) / float(daily[d]['count'])
            history_avg.append(avg_d)
            h_j = h_j + 1

        # choose anchor temperature from latest API-future day if available,
        # otherwise use latest history day.
        anchor_temp = None
        latest_future_day = None
        a_i = 0
        while a_i < len(target_days):
            d = target_days[a_i]
            if d in predicted_days_map:
                latest_future_day = d
            a_i = a_i + 1
        if latest_future_day is not None:
            anchor_temp = float(predicted_days_map[latest_future_day])

        slope = 0.0
        intercept = 0.0
        n = len(history_avg)
        if n > 0:
            if anchor_temp is None:
                anchor_temp = float(history_avg[n - 1])

            # if history is too short, prefer a stable carry-forward baseline.
            if n < 5:
                slope = 0.0
                intercept = float(anchor_temp)
            else:
                sum_x = 0.0
                sum_y = 0.0
                sum_xy = 0.0
                sum_x2 = 0.0
                i = 0
                while i < n:
                    x = float(i)
                    y = float(history_avg[i])
                    sum_x = sum_x + x
                    sum_y = sum_y + y
                    sum_xy = sum_xy + (x * y)
                    sum_x2 = sum_x2 + (x * x)
                    i = i + 1

                denom = (float(n) * sum_x2) - (sum_x * sum_x)
                if denom == 0:
                    slope = 0.0
                    intercept = float(anchor_temp)
                else:
                    slope = ((float(n) * sum_xy) - (sum_x * sum_y)) / denom
                    intercept = (sum_y - (slope * sum_x)) / float(n)

        # fill any missing days only
        fill_step = 1
        while fill_step <= 7:
            target_day = (today_date + timedelta(days=fill_step)).strftime('%Y-%m-%d')
            if target_day not in predicted_days_map:
                if n > 0:
                    x_future = float((n - 1) + fill_step)
                    pred = intercept + (slope * x_future)
                else:
                    pred = 25.0
                if pred < -30.0:
                    pred = -30.0
                if pred > 60.0:
                    pred = 60.0
                predictions.append({'date': target_day, 'predicted_temp_C': float(round(pred, 2))})
            fill_step = fill_step + 1

        def _pred_sort_key(row):
            return row['date']

        predictions.sort(key=_pred_sort_key)

        analytics_dir = os.path.join(os.getcwd(), 'data', 'analytics')
        if not os.path.exists(analytics_dir):
            os.makedirs(analytics_dir)

        city_name = os.environ.get('WEATHER_QUERY', 'Cairo').strip()
        if not city_name:
            city_name = 'Cairo'

        out = {
            'city': city_name,
            'history_days_used': len(history_days),
            'future_days_from_api': len(predicted_days_map),
            'generated_at': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
            'method': 'hybrid_api_future_daily_average_plus_linear_fallback',
            'predictions': predictions,
        }

        out_file = os.path.join(analytics_dir, 'weather_forecast_7day_{}.json'.format(datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')))
        f = open(out_file, 'w')
        json.dump(out, f, indent=2)
        f.close()
        print('predict_week: wrote', out_file)

    predict_week_task = PythonOperator(
        task_id="predict_week",
        python_callable=predict_week,
    )

    # -----------------------------------------------------------------------
    # Task dependencies  (linear pipeline)
    # -----------------------------------------------------------------------
    extract_task >> clean_task >> analyze_task >> predict_week_task
