"""Tests for the weather tasks. Airflow is replaced by a small stand-in."""

import json
import runpy
import sys
from datetime import date
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
import requests

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "weather_dag.py"
API_KEY = "secret-test-key"


class FakeDag:
    def __init__(self, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeOperator:
    def __init__(self, task_id, python_callable):
        self.run = python_callable

    def __rshift__(self, other):
        return other


@pytest.fixture
def tasks(tmp_path, monkeypatch):
    for name in ("airflow", "airflow.providers", "airflow.providers.standard",
                 "airflow.providers.standard.operators", "airflow.providers.standard.operators.python"):
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    sys.modules["airflow"].DAG = FakeDag
    sys.modules["airflow.providers.standard.operators.python"].PythonOperator = FakeOperator
    for name in ("WEATHER_USE_SAMPLE_DATA", "WEATHER_PROVIDER", "WEATHER_QUERY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("WEATHER_API_KEY", API_KEY)
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(DAG_FILE.parent))
    return SimpleNamespace(**runpy.run_path(str(DAG_FILE)))


def test_forecast_prefers_api_days_and_fills_the_rest(tasks):
    from weather_etl.forecast import forecast

    daily = {f"2026-01-0{day}": float(day) for day in range(1, 7)}
    from_api, from_trend, history = forecast({**daily, "2026-01-07": 30.0}, date(2026, 1, 6))

    assert from_api == {"2026-01-07": 30.0}
    assert len(history) == 6
    assert from_trend["2026-01-08"] == 8.0
    assert len(from_api) + len(from_trend) == 7


def raw_files():
    return sorted(path.name for path in Path("data/raw").glob("*.json"))


def respond(monkeypatch, status_code, body):
    response = SimpleNamespace(status_code=status_code, text="", json=lambda: body)
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)


def test_missing_api_key_fails(tasks, monkeypatch):
    monkeypatch.delenv("WEATHER_API_KEY")
    with pytest.raises(ValueError, match="WEATHER_API_KEY"):
        tasks.extract_task.run()
    assert raw_files() == []


@pytest.mark.parametrize("status_code, body", [(500, {}), (200, {})])
def test_bad_response_fails_and_writes_nothing(tasks, monkeypatch, status_code, body):
    respond(monkeypatch, status_code, body)
    with pytest.raises(RuntimeError):
        tasks.extract_task.run()
    assert raw_files() == []


def test_connection_error_does_not_show_the_api_key(tasks, monkeypatch):
    def fail(*args, **kwargs):
        raise requests.ConnectionError("https://api.example/?key=" + API_KEY)

    monkeypatch.setattr(requests, "get", fail)
    with pytest.raises(RuntimeError) as error:
        tasks.extract_task.run()
    assert API_KEY not in str(error.value)
    assert error.value.__suppress_context__


def test_real_run_ignores_generated_files(tasks, monkeypatch):
    raw = Path("data/raw")
    raw.mkdir(parents=True)
    fake = json.dumps([{"timestamp": "2026-01-01T00:00:00Z", "temperature_C": 99}])
    (raw / "weather_raw_sample_1.json").write_text(fake)
    (raw / "weather_raw_20260101T000000Z.json").write_text(fake)
    hours = [{"time_epoch": 1767225600, "temp_c": 10}, {"time_epoch": 1767229200, "temp_c": 20}]
    respond(monkeypatch, 200, {"forecast": {"forecastday": [{"hour": hours}]}})

    tasks.extract_task.run()
    tasks.clean_task.run()
    tasks.analyze_task.run()

    summary = json.loads(next(Path("data/analytics").glob("weather_summary_*.json")).read_text())
    assert (summary["count"], summary["max_temp_C"], summary["avg_temp_C"]) == (2, 20.0, 15.0)
    assert summary["sample_data"] is False


def test_sample_data_is_opt_in_and_labelled(tasks, monkeypatch):
    monkeypatch.setenv("WEATHER_USE_SAMPLE_DATA", "true")
    tasks.extract_task.run()
    tasks.clean_task.run()
    tasks.analyze_task.run()

    assert all(name.startswith("weather_raw_sample_") for name in raw_files())
    summary = json.loads(next(Path("data/analytics").glob("weather_summary_*.json")).read_text())
    assert summary["count"] == 24
    assert summary["sample_data"] is True
