"""OBS-01, OBS-03, OBS-04, OBS-AC3: Prometheus, alert rules, Grafana dashboards and compose services as code."""
import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
PROMETHEUS = ROOT / "infra" / "prometheus"
DASHBOARDS = ROOT / "infra" / "grafana" / "dashboards"


def _yaml(path):
    return yaml.safe_load(path.read_text())


# ---- OBS-01: scrape targets ----------------------------------------------
def test_OBS_01_prometheus_scrapes_every_required_target():
    config = _yaml(PROMETHEUS / "prometheus.yml")
    jobs = {job["job_name"]: job for job in config["scrape_configs"]}
    assert {"go-producer", "kafka", "postgres", "minio", "prefect", "pushgateway"} <= set(jobs)


def test_OBS_01_pushgateway_keeps_the_labels_pushed_by_the_pipelines():
    config = _yaml(PROMETHEUS / "prometheus.yml")
    job = next(j for j in config["scrape_configs"] if j["job_name"] == "pushgateway")
    assert job["honor_labels"] is True  # otherwise `layer` would be overwritten by the scraper


def test_OBS_01_prefect_is_probed_through_blackbox_because_prefect_2_has_no_metrics_endpoint():
    config = _yaml(PROMETHEUS / "prometheus.yml")
    job = next(j for j in config["scrape_configs"] if j["job_name"] == "prefect")
    assert job["metrics_path"] == "/probe" and job["params"]["module"] == ["http_2xx"]
    assert job["static_configs"][0]["targets"] == ["http://prefect-server:4200/api/health"]
    exporter = next(r["replacement"] for r in job["relabel_configs"] if r.get("target_label") == "__address__")
    assert exporter == "blackbox-exporter:9115"
    assert "http_2xx" in _yaml(PROMETHEUS / "blackbox.yml")["modules"]


def test_OBS_01_minio_uses_its_native_metrics_endpoint():
    config = _yaml(PROMETHEUS / "prometheus.yml")
    job = next(j for j in config["scrape_configs"] if j["job_name"] == "minio")
    assert job["metrics_path"] == "/minio/v2/metrics/cluster"


def test_OBS_04_prometheus_loads_the_alert_rules_file():
    config = _yaml(PROMETHEUS / "prometheus.yml")
    assert any(f.endswith("alerts.yml") for f in config["rule_files"])


# ---- OBS-04: alert rules ---------------------------------------------------
def _alerts():
    groups = _yaml(PROMETHEUS / "alerts.yml")["groups"]
    return {rule["alert"]: rule for group in groups for rule in group["rules"]}


def test_OBS_04_the_three_required_alerts_exist_with_severity_and_summary():
    alerts = _alerts()
    assert {"ProducerDeliveryErrors", "GoldDataStale", "HighRejectionRate"} <= set(alerts)
    for rule in alerts.values():
        assert rule["labels"]["severity"] in {"warning", "critical"}
        assert rule["annotations"]["summary"]


def test_OBS_04_producer_errors_alert_fires_after_five_minutes_of_errors():
    rule = _alerts()["ProducerDeliveryErrors"]
    assert rule["for"] == "5m"
    assert "masterflow_producer_errors_total" in rule["expr"] and "> 0" in rule["expr"]


def test_OBS_04_gold_freshness_alert_uses_a_fifteen_minute_threshold():
    rule = _alerts()["GoldDataStale"]
    assert "masterflow_last_success_timestamp" in rule["expr"] and 'layer="gold"' in rule["expr"]
    assert re.search(r">\s*(900|15\s*\*\s*60)\b", rule["expr"])


def test_OBS_04_rejection_rate_alert_uses_a_twenty_percent_threshold():
    rule = _alerts()["HighRejectionRate"]
    assert 'kind="rejected"' in rule["expr"] and 'kind="in"' in rule["expr"]
    assert re.search(r">\s*0\.2\b", rule["expr"])


def test_OBS_04_rejection_rate_does_not_divide_by_zero_on_empty_runs():
    assert "> 0" in _alerts()["HighRejectionRate"]["expr"].replace("0.2", "")  # guards runs with rows_in = 0


# ---- OBS-03: dashboards ----------------------------------------------------
def _dashboards():
    return {path.stem: json.loads(path.read_text()) for path in sorted(DASHBOARDS.glob("*.json"))}


def _exprs(dashboard):
    return [t["expr"] for panel in dashboard["panels"] for t in panel.get("targets", [])]


def test_OBS_03_the_three_dashboards_are_provisioned():
    assert {"producer", "pipeline-health", "infrastructure"} <= set(_dashboards())


def test_OBS_AC3_dashboards_are_valid_and_consistent():
    uids = []
    for name, dash in _dashboards().items():
        assert dash["title"] and dash["uid"] and dash["panels"], name
        uids.append(dash["uid"])
        panel_ids = [p["id"] for p in dash["panels"]]
        assert len(panel_ids) == len(set(panel_ids)), f"{name}: duplicate panel ids"
        for panel in dash["panels"]:
            assert panel["title"] and panel["type"], name
            assert panel["targets"], f"{name}/{panel['title']}: panel without queries"
            for target in panel["targets"]:
                assert target["expr"].strip(), f"{name}/{panel['title']}: empty query"
                assert panel["datasource"]["uid"] == "prometheus"
    assert len(uids) == len(set(uids)), "dashboard uids must be unique"


def test_OBS_03_pipeline_health_covers_duration_rows_rejection_rate_and_freshness():
    text = "\n".join(_exprs(_dashboards()["pipeline-health"]))
    assert "masterflow_run_duration_seconds" in text
    assert "masterflow_rows_total" in text
    assert 'kind="rejected"' in text and 'kind="in"' in text  # rejection rate
    assert "masterflow_last_success_timestamp" in text and "time()" in text  # freshness


def test_OBS_03_infrastructure_covers_every_scraped_service():
    text = "\n".join(_exprs(_dashboards()["infrastructure"]))
    assert 'up{job=~' in text or "up{job" in text
    assert "pg_" in text  # PostgreSQL
    assert "kafka_" in text  # Kafka
    assert "minio_" in text  # MinIO


def test_OBS_03_provisioning_loads_the_dashboards_folder():
    provider = _yaml(ROOT / "infra" / "grafana" / "provisioning" / "dashboards" / "dashboards.yml")
    assert provider["providers"][0]["options"]["path"] == "/var/lib/grafana/dashboards"


# ---- compose services ------------------------------------------------------
@pytest.mark.parametrize("service", ["pushgateway", "postgres-exporter", "kafka-exporter", "blackbox-exporter"])
def test_OBS_01_compose_defines_the_monitoring_services(service):
    compose = _yaml(ROOT / "docker-compose.yml")
    assert service in compose["services"]


def test_OBS_02_runner_knows_where_the_pushgateway_is():
    compose = _yaml(ROOT / "docker-compose.yml")
    assert compose["services"]["spark-runner"]["environment"]["PUSHGATEWAY_URL"] == "http://pushgateway:9091"


def test_OBS_01_postgres_exporter_skips_the_wal_collector_instead_of_widening_analyst_ro():
    exporter = _yaml(ROOT / "docker-compose.yml")["services"]["postgres-exporter"]
    assert exporter["command"] == ["--no-collector.wal"]
    assert exporter["environment"]["DATA_SOURCE_USER"] == "analyst_ro"
    assert "pg_monitor" not in (ROOT / "infra" / "postgres" / "sql" / "grants.sql").read_text()


def test_DQ_04_an_alert_fires_when_a_data_quality_expectation_fails():
    rules = _yaml(PROMETHEUS / "alerts.yml")["groups"][0]["rules"]
    rule = next(r for r in rules if r["alert"] == "DataQualityFailed")
    assert rule["expr"] == "masterflow_dq_failed_expectations > 0" and "summary" in rule["annotations"]
