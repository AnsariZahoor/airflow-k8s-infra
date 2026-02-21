"""
Integration tests — execute DAG tasks end-to-end through the Airflow
runtime, verifying the full extract → transform → load data flow.

The CSV warehouse DAG is fully self-contained.
The user analytics and weather DAGs mock external HTTP calls.
"""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import MagicMock

import pytest

os.environ.setdefault("AIRFLOW_HOME", "/tmp/airflow_test")
os.environ.setdefault("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite:////tmp/airflow_test/airflow.db")
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag
from airflow.utils.db import initdb

DAGS_DIR = str(Path(__file__).resolve().parent.parent / "dags")


@pytest.fixture(scope="module", autouse=True)
def _init_db():
    initdb()


@pytest.fixture(scope="module")
def dagbag(_init_db):
    return DagBag(dag_folder=DAGS_DIR, include_examples=False)


# ---------------------------------------------------------------------------
# CSV-to-Warehouse: fully self-contained, no mocking needed
# ---------------------------------------------------------------------------

@pytest.mark.integration
class TestCsvWarehouseIntegration:

    def test_full_pipeline(self, dagbag):
        """Run the full extract → validate → enrich → aggregate → load chain."""
        dag = dagbag.get_dag("etl_csv_to_warehouse")
        assert dag is not None
        generate_fn = dag.get_task("generate_csv").python_callable
        validate_fn = dag.get_task("validate").python_callable
        enrich_fn = dag.get_task("enrich").python_callable
        aggregate_fn = dag.get_task("aggregate").python_callable
        load_fn = dag.get_task("load").python_callable

        csv_data = generate_fn()
        validated = validate_fn(csv_data)
        enriched = enrich_fn(validated)
        aggregated = aggregate_fn(enriched)
        load_fn(aggregated, validated)

    def test_generate_then_validate(self, dagbag):
        """Run generate → validate and assert quality gate output."""
        dag = dagbag.get_dag("etl_csv_to_warehouse")
        generate_task = dag.get_task("generate_csv")
        validate_task = dag.get_task("validate")

        csv_text = generate_task.python_callable()
        assert len(csv_text) > 0
        lines = csv_text.strip().split("\n")
        assert len(lines) == 501  # header + 500 rows

        validated = validate_task.python_callable(csv_text)
        assert validated["total_count"] == 500
        assert validated["rejected_count"] > 0  # ~5% injected bad rows
        assert len(validated["clean"]) == validated["total_count"] - validated["rejected_count"]

    def test_enrich_adds_catalog_fields(self, dagbag):
        dag = dagbag.get_dag("etl_csv_to_warehouse")
        generate_fn = dag.get_task("generate_csv").python_callable
        validate_fn = dag.get_task("validate").python_callable
        enrich_fn = dag.get_task("enrich").python_callable

        csv_text = generate_fn()
        validated = validate_fn(csv_text)
        enriched = enrich_fn(validated)

        for row in enriched:
            assert "category" in row
            assert "line_total" in row
            assert "margin" in row
            assert row["line_total"] == round(row["quantity"] * row["unit_price"], 2)

    def test_aggregate_produces_all_groups(self, dagbag):
        dag = dagbag.get_dag("etl_csv_to_warehouse")
        generate_fn = dag.get_task("generate_csv").python_callable
        validate_fn = dag.get_task("validate").python_callable
        enrich_fn = dag.get_task("enrich").python_callable
        aggregate_fn = dag.get_task("aggregate").python_callable

        enriched = enrich_fn(validate_fn(generate_fn()))
        aggregated = aggregate_fn(enriched)

        assert "by_category" in aggregated
        assert "by_region" in aggregated
        assert len(aggregated["by_category"]) > 0
        assert len(aggregated["by_region"]) > 0

        for stats in aggregated["by_category"].values():
            assert stats["revenue"] > 0
            assert stats["orders"] > 0
            assert stats["units"] > 0


# ---------------------------------------------------------------------------
# User Analytics: mock the 3 HTTP endpoints
# ---------------------------------------------------------------------------

MOCK_USERS = [
    {"id": 1, "username": "alice", "email": "alice@example.com"},
    {"id": 2, "username": "bob", "email": "bob@example.com"},
]

MOCK_POSTS = [
    {"id": 1, "userId": 1, "title": "First Post", "body": "..."},
    {"id": 2, "userId": 1, "title": "Second Post", "body": "..."},
    {"id": 3, "userId": 2, "title": "Bob's Post", "body": "..."},
]

MOCK_COMMENTS = [
    {"id": 1, "postId": 1, "body": "great", "email": "c1@x.com"},
    {"id": 2, "postId": 1, "body": "nice", "email": "c2@x.com"},
    {"id": 3, "postId": 3, "body": "cool", "email": "c3@x.com"},
]


@pytest.mark.integration
class TestUserAnalyticsIntegration:

    @staticmethod
    def _mock_get(url, **kwargs):
        resp = MagicMock()
        resp.status_code = 200
        resp.raise_for_status = MagicMock()
        if "users" in url:
            resp.json.return_value = MOCK_USERS
        elif "posts" in url:
            resp.json.return_value = MOCK_POSTS
        elif "comments" in url:
            resp.json.return_value = MOCK_COMMENTS
        return resp

    def test_full_pipeline(self, dagbag, monkeypatch):
        """Run the full extract → transform → load chain."""
        import requests
        monkeypatch.setattr(requests, "get", self._mock_get)

        dag = dagbag.get_dag("etl_user_analytics")
        assert dag is not None
        extract_users = dag.get_task("extract_users").python_callable
        extract_posts = dag.get_task("extract_posts").python_callable
        extract_comments = dag.get_task("extract_comments").python_callable
        transform = dag.get_task("transform").python_callable
        load = dag.get_task("load").python_callable

        users = extract_users()
        posts = extract_posts()
        comments = extract_comments()
        analytics = transform(users, posts, comments)
        load(analytics)

    def test_extract_transform_load_chain(self, dagbag, monkeypatch):
        import requests
        monkeypatch.setattr(requests, "get", self._mock_get)

        dag = dagbag.get_dag("etl_user_analytics")
        extract_users = dag.get_task("extract_users").python_callable
        extract_posts = dag.get_task("extract_posts").python_callable
        extract_comments = dag.get_task("extract_comments").python_callable
        transform = dag.get_task("transform").python_callable

        users = extract_users()
        posts = extract_posts()
        comments = extract_comments()

        assert len(users) == 2
        assert len(posts) == 3
        assert len(comments) == 3

        analytics = transform(users, posts, comments)
        assert len(analytics) == 2

        alice = next(a for a in analytics if a["username"] == "alice")
        assert alice["post_count"] == 2
        assert alice["total_comments_received"] == 2

        bob = next(a for a in analytics if a["username"] == "bob")
        assert bob["post_count"] == 1
        assert bob["total_comments_received"] == 1

        # alice: 2*0.4 + 2*0.6 = 2.0, bob: 1*0.4 + 1*0.6 = 1.0
        assert alice["engagement_score"] == 2.0
        assert bob["engagement_score"] == 1.0
        assert analytics[0]["username"] == "alice"  # higher score first


# ---------------------------------------------------------------------------
# Weather Pipeline: mock the Open-Meteo API
# ---------------------------------------------------------------------------

MOCK_WEATHER_RESPONSES = {
    "51.51": {"current_weather": {"temperature": 12.5, "windspeed": 15.0, "weathercode": 3, "time": "2026-01-15T12:00"}},
    "40.71": {"current_weather": {"temperature": -2.0, "windspeed": 25.0, "weathercode": 71, "time": "2026-01-15T12:00"}},
    "35.68": {"current_weather": {"temperature": 8.0, "windspeed": 10.0, "weathercode": 0, "time": "2026-01-15T12:00"}},
    "-33.87": {"current_weather": {"temperature": 28.0, "windspeed": 8.0, "weathercode": 1, "time": "2026-01-15T12:00"}},
    "25.2": {"current_weather": {"temperature": 35.0, "windspeed": 5.0, "weathercode": 0, "time": "2026-01-15T12:00"}},
}


@pytest.mark.integration
class TestWeatherPipelineIntegration:

    @staticmethod
    def _mock_get(url, **kwargs):
        resp = MagicMock()
        resp.status_code = 200
        resp.raise_for_status = MagicMock()
        for lat, data in MOCK_WEATHER_RESPONSES.items():
            if f"latitude={lat}" in url:
                resp.json.return_value = data
                return resp
        raise ValueError(f"Unmocked URL: {url}")

    def test_extract_single_city(self, dagbag, monkeypatch):
        import requests
        monkeypatch.setattr(requests, "get", self._mock_get)

        dag = dagbag.get_dag("etl_weather_pipeline")
        extract_fn = dag.get_task("extract_weather").python_callable

        result = extract_fn({"name": "London", "lat": 51.51, "lon": -0.13})
        assert result["city"] == "London"
        assert result["temperature_c"] == 12.5
        assert result["windspeed_kmh"] == 15.0

    def test_transform_enriches_all_fields(self, dagbag, monkeypatch):
        import requests
        monkeypatch.setattr(requests, "get", self._mock_get)

        dag = dagbag.get_dag("etl_weather_pipeline")
        extract_fn = dag.get_task("extract_weather").python_callable
        transform_fn = dag.get_task("transform_and_enrich").python_callable

        from dags.etl_weather_pipeline import CITIES
        raw = [extract_fn(city) for city in CITIES]
        enriched = transform_fn(raw)

        assert len(enriched) == 5
        for r in enriched:
            assert "temperature_f" in r
            assert "windspeed_mph" in r
            assert "condition" in r

        dubai = next(r for r in enriched if r["city"] == "Dubai")
        assert dubai["temperature_f"] == 95.0  # 35 * 9/5 + 32
        assert dubai["condition"] == "Clear sky"

        new_york = next(r for r in enriched if r["city"] == "New York")
        assert new_york["condition"] == "Slight snow"

    def test_summary_computation(self, dagbag, monkeypatch):
        import requests
        monkeypatch.setattr(requests, "get", self._mock_get)

        dag = dagbag.get_dag("etl_weather_pipeline")
        extract_fn = dag.get_task("extract_weather").python_callable
        transform_fn = dag.get_task("transform_and_enrich").python_callable
        summary_fn = dag.get_task("compute_summary").python_callable

        from dags.etl_weather_pipeline import CITIES
        enriched = transform_fn([extract_fn(c) for c in CITIES])
        summary = summary_fn(enriched)

        assert summary["city_count"] == 5
        assert summary["hottest_city"] == "Dubai"
        assert summary["coldest_city"] == "New York"
        assert summary["windiest_city"] == "New York"
        assert summary["max_temp_c"] == 35.0
        assert summary["min_temp_c"] == -2.0
