"""
DAG definition tests — validate that all DAGs load without errors,
have correct structure, and follow project conventions.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

os.environ.setdefault("AIRFLOW_HOME", "/tmp/airflow_test")
os.environ.setdefault("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite:////tmp/airflow_test/airflow.db")
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag

DAGS_DIR = str(Path(__file__).resolve().parent.parent / "dags")
EXPECTED_DAGS = {
    "etl_user_analytics",
    "etl_weather_pipeline",
    "etl_csv_to_warehouse",
}


@pytest.fixture(scope="module", autouse=True)
def _init_airflow_db():
    from airflow.utils.db import initdb
    initdb()


@pytest.fixture(scope="module")
def dagbag(_init_airflow_db):
    return DagBag(dag_folder=DAGS_DIR, include_examples=False)


class TestDagLoading:
    """Ensure every DAG file parses and loads without import errors."""

    def test_no_import_errors(self, dagbag):
        assert dagbag.import_errors == {}, (
            f"DAG import errors: {dagbag.import_errors}"
        )

    def test_expected_dags_present(self, dagbag):
        loaded = set(dagbag.dag_ids)
        missing = EXPECTED_DAGS - loaded
        assert not missing, f"Missing DAGs: {missing}"

    def test_no_unexpected_dags(self, dagbag):
        loaded = set(dagbag.dag_ids)
        extra = loaded - EXPECTED_DAGS
        assert not extra, f"Unexpected DAGs found: {extra}"


class TestDagProperties:
    """Validate DAG-level properties and conventions."""

    def test_owner_is_set(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.default_args.get("owner") != "airflow", (
                f"{dag_id}: owner should not be default 'airflow'"
            )

    def test_no_catchup(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.catchup is False, (
                f"{dag_id}: catchup should be False for demo DAGs"
            )

    def test_has_tags(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.tags, f"{dag_id}: DAG should have at least one tag"
            assert "demo" in dag.tags, f"{dag_id}: DAG should have 'demo' tag"

    def test_has_description_or_doc(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            has_doc = dag.doc_md or dag.description
            assert has_doc, f"{dag_id}: DAG should have doc_md or description"

    def test_schedule_is_set(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.timetable is not None, (
                f"{dag_id}: DAG should have a schedule"
            )

    def test_retries_configured(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            retries = dag.default_args.get("retries", 0)
            assert retries >= 1, (
                f"{dag_id}: DAG should have at least 1 retry configured"
            )


class TestDagStructure:
    """Validate task-level structure of each DAG."""

    def test_dags_have_tasks(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            assert dag.tasks, f"{dag_id}: DAG has no tasks"
            assert len(dag.tasks) >= 2, (
                f"{dag_id}: DAG should have at least 2 tasks"
            )

    def test_no_cycles(self, dagbag):
        for dag_id, dag in dagbag.dags.items():
            # DagBag won't load a DAG with cycles, but be explicit
            assert dag.topological_sort(), (
                f"{dag_id}: DAG has a cycle or can't be sorted"
            )

    def test_user_analytics_task_flow(self, dagbag):
        dag = dagbag.get_dag("etl_user_analytics")
        task_ids = {t.task_id for t in dag.tasks}
        expected = {"extract_users", "extract_posts", "extract_comments", "transform", "load"}
        assert expected.issubset(task_ids), (
            f"etl_user_analytics missing tasks: {expected - task_ids}"
        )

    def test_weather_pipeline_task_flow(self, dagbag):
        dag = dagbag.get_dag("etl_weather_pipeline")
        task_ids = {t.task_id for t in dag.tasks}
        expected = {"transform_and_enrich", "compute_summary", "load_report"}
        assert expected.issubset(task_ids), (
            f"etl_weather_pipeline missing tasks: {expected - task_ids}"
        )

    def test_csv_warehouse_task_flow(self, dagbag):
        dag = dagbag.get_dag("etl_csv_to_warehouse")
        task_ids = {t.task_id for t in dag.tasks}
        expected = {"generate_csv", "validate", "enrich", "aggregate", "load"}
        assert expected.issubset(task_ids), (
            f"etl_csv_to_warehouse missing tasks: {expected - task_ids}"
        )
