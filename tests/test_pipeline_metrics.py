"""OBS-02: pipeline run metrics pushed to a Pushgateway (tested against a local stub, no Docker)."""
import http.server
import threading

import pytest
from prometheus_client import generate_latest
from prometheus_client.parser import text_string_to_metric_families

from masterflow.observability import metrics
from masterflow.observability.metrics import build_registry, push_run_metrics


def _samples(registry):
    out = {}
    for family in text_string_to_metric_families(generate_latest(registry).decode()):
        for sample in family.samples:
            out[(sample.name, tuple(sorted(sample.labels.items())))] = sample.value
    return out


@pytest.fixture
def gateway():
    """A minimal stand-in for the Pushgateway that records what it receives."""
    received = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def _record(self):
            length = int(self.headers.get("Content-Length", 0))
            received.append((self.command, self.path, self.rfile.read(length).decode()))
            self.send_response(200)
            self.end_headers()

        do_PUT = do_POST = _record

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}", received
    server.shutdown()


def test_OBS_02_registry_exposes_duration_rows_and_last_success():
    samples = _samples(build_registry(duration_seconds=12.5, rows_in=100, rows_out=90, rows_rejected=10, now=1_700_000_000.0))
    assert samples[("masterflow_run_duration_seconds", ())] == 12.5
    assert samples[("masterflow_rows_total", (("kind", "in"),))] == 100
    assert samples[("masterflow_rows_total", (("kind", "out"),))] == 90
    assert samples[("masterflow_rows_total", (("kind", "rejected"),))] == 10
    assert samples[("masterflow_last_success_timestamp", ())] == 1_700_000_000.0


def test_OBS_02_last_success_defaults_to_now():
    import time

    before = time.time()
    samples = _samples(build_registry(1.0, 1, 1, 0))
    assert before <= samples[("masterflow_last_success_timestamp", ())] <= time.time()


def test_OBS_02_push_uses_one_group_per_layer_and_adds_instead_of_replacing(gateway):
    url, received = gateway
    assert push_run_metrics("silver", 3.0, 10, 8, 2, gateway=url) is True

    method, path, body = received[0]
    assert method == "POST"  # POST only replaces the pushed metrics, so another layer's group is untouched
    assert path == "/metrics/job/masterflow_pipeline/layer/silver"
    for name in ("masterflow_run_duration_seconds", "masterflow_rows_total", "masterflow_last_success_timestamp"):
        assert name in body


def test_OBS_02_each_layer_gets_its_own_group(gateway):
    url, received = gateway
    for layer in ("bronze", "silver", "gold"):
        push_run_metrics(layer, 1.0, 1, 1, 0, gateway=url)
    assert [p for _, p, _ in received] == [f"/metrics/job/masterflow_pipeline/layer/{l}" for l in ("bronze", "silver", "gold")]


def test_OBS_02_gateway_is_read_from_the_environment(gateway, monkeypatch):
    url, received = gateway
    monkeypatch.setenv("PUSHGATEWAY_URL", url)
    assert push_run_metrics("gold", 1.0, 1, 1, 0) is True and len(received) == 1


def test_OBS_02_without_a_gateway_pushing_is_a_noop(monkeypatch):
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    assert push_run_metrics("gold", 1.0, 1, 1, 0) is False


def test_OBS_02_an_unreachable_gateway_never_breaks_the_pipeline():
    assert push_run_metrics("gold", 1.0, 1, 1, 0, gateway="http://127.0.0.1:9") is False


def test_DQ_04_quality_metrics_are_pushed_per_layer_in_their_own_group(monkeypatch):
    calls = []
    monkeypatch.setattr(metrics, "pushadd_to_gateway", lambda gateway, **kwargs: calls.append((gateway, kwargs)))
    assert metrics.push_quality_metrics("silver", 3, gateway="http://pushgateway:9091") is True
    (gateway, kwargs), = calls
    assert kwargs["job"] == metrics.QUALITY_JOB != metrics.JOB and kwargs["grouping_key"] == {"layer": "silver"}
    assert "masterflow_dq_failed_expectations 3.0" in generate_latest(kwargs["registry"]).decode()


def test_DQ_04_pushing_quality_metrics_never_raises(monkeypatch):
    def boom(*args, **kwargs):
        raise ConnectionError("pushgateway down")

    monkeypatch.setattr(metrics, "pushadd_to_gateway", boom)
    assert metrics.push_quality_metrics("gold", 1, gateway="http://pushgateway:9091") is False
    assert metrics.push_quality_metrics("gold", 1, gateway=None) is False
