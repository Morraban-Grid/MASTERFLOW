"""CI-02: end-to-end acceptance criteria of specs 001-007 against the running compose stack.

Skipped unless E2E=1 (the CI smoke job, or `E2E=1 pytest tests/e2e` with the stack up and a `.env`).
"""
import json
import os
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv("E2E") != "1", reason="needs the running compose stack (set E2E=1)")

ROOT = Path(__file__).resolve().parent.parent.parent
PROMETHEUS = os.getenv("PROMETHEUS_URL", "http://localhost:9090")
PREFECT = os.getenv("PREFECT_API_URL", "http://localhost:4200/api")
TOPIC = os.getenv("KAFKA_TOPIC", "retail.transactions")


def _env(name: str) -> str:
    if name in os.environ:
        return os.environ[name]
    for line in (ROOT / ".env").read_text().splitlines():
        key, _, value = line.partition("=")
        if key == name:
            return value
    raise KeyError(name)


def _compose(*args: str, timeout: int = 600) -> str:
    done = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout


def _get(url: str):
    with urllib.request.urlopen(url, timeout=15) as response:
        return json.load(response)


def _post(url: str, body: dict):
    request = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=15) as response:
        return json.load(response)


def _query(sql: str, user: str, password: str):
    import psycopg2

    with psycopg2.connect(host="localhost", port=5432, dbname="masterflow_db", user=user, password=password) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall() if cur.description else None


def _eventually(check, timeout=120, interval=5):
    deadline, last = time.time() + timeout, None
    while time.time() < deadline:
        try:
            last = check()
            if last:
                return last
        except Exception as exc:  # noqa: BLE001 - keep polling until the deadline
            last = exc
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s: {last!r}")


@pytest.fixture(scope="module")
def pipeline_run():
    """One full medallion-pipeline run triggered from the spark-runner container."""
    _compose("exec", "-T", "spark-runner", "sh", "-c",
             ". /etc/spark-jars.env && export SPARK_JARS && python -c "
             "'from masterflow.flows.medallion_flow import medallion_pipeline; medallion_pipeline()'", timeout=900)


def test_EVT_AC3_topic_yields_at_least_100_messages_with_unique_event_ids():
    out = _compose("exec", "-T", "kafka", "kafka-console-consumer", "--bootstrap-server", "kafka:29092",
                   "--topic", TOPIC, "--from-beginning", "--max-messages", "100", "--timeout-ms", "60000")
    ids = [json.loads(line)["event_id"] for line in out.splitlines() if line.startswith("{")]
    assert len(ids) >= 100 and len(set(ids)) == len(ids)


def test_ORC_AC3_a_triggered_flow_run_completes(pipeline_run):
    runs = _post(f"{PREFECT}/flow_runs/filter", {"sort": "START_TIME_DESC", "limit": 5,
                                                 "flows": {"name": {"any_": ["medallion-pipeline"]}}})
    assert runs and runs[0]["state_type"] == "COMPLETED", [r["state_type"] for r in runs]


def test_BRZ_AC4_bronze_rows_plus_quarantine_equal_the_messages_up_to_the_checkpoint(pipeline_run):
    ingested = _query("SELECT COALESCE(SUM(rows_out + rows_rejected), 0) FROM metadata.pipeline_runs "
                      "WHERE layer = 'bronze' AND status = 'succeeded'", "etl_writer", _env("ETL_WRITER_PASSWORD"))[0][0]
    committed = _query("SELECT COALESCE(SUM(last_committed_offset + 1), 0) FROM metadata.kafka_offsets",
                       "etl_writer", _env("ETL_WRITER_PASSWORD"))[0][0]
    assert ingested > 0 and ingested == committed


def test_GLD_AC4_analyst_can_select_but_not_insert_into_gold(pipeline_run):
    import psycopg2

    password = _env("ANALYST_RO_PASSWORD")
    _query("SELECT * FROM gold.daily_sales LIMIT 1", "analyst_ro", password)
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        _query("INSERT INTO gold.daily_sales SELECT * FROM gold.daily_sales LIMIT 1", "analyst_ro", password)


def test_OBS_AC1_prometheus_reports_every_configured_target_up():
    def all_up():
        targets = _get(f"{PROMETHEUS}/api/v1/targets")["data"]["activeTargets"]
        return bool(targets) and all(t["health"] == "up" for t in targets)

    assert _eventually(all_up, timeout=180)


def test_OBS_AC2_last_success_timestamp_exists_for_all_three_layers_after_a_run(pipeline_run):
    def layers():
        query = urllib.parse.quote("masterflow_last_success_timestamp")
        result = _get(f"{PROMETHEUS}/api/v1/query?query={query}")["data"]["result"]
        found = {r["metric"].get("layer") for r in result}
        return found >= {"bronze", "silver", "gold"}

    assert _eventually(layers, timeout=120)
