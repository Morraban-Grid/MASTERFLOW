"""Runs the expectation suites with Great Expectations and applies the severities (spec 010)."""
import os
from dataclasses import dataclass
from typing import Callable, Protocol

from masterflow.observability.metrics import push_quality_metrics
from masterflow.quality.expectations import ERROR, Suite
from masterflow.utils.logging import get_logger

# Set before great_expectations is imported by the callers of this module: no telemetry, no progress bars
os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
os.environ.setdefault("TQDM_DISABLE", "1")

import great_expectations as gx  # noqa: E402

logger = get_logger(__name__)


class QualityError(RuntimeError):
    """An `error` severity expectation failed: the layer run must fail and write nothing."""


@dataclass(frozen=True)
class QualityResult:
    suite: str
    expectation: str
    severity: str
    success: bool
    observed: int  # rows evaluated
    failed: int    # rows that broke the expectation


class QualityStore(Protocol):
    def record_quality_results(self, run_id: int, results: list[QualityResult]) -> None: ...


def validate(suite: Suite) -> list[QualityResult]:
    """Validate the suite's DataFrame with an ephemeral Great Expectations context (nothing is persisted)."""
    context = gx.get_context(mode="ephemeral")
    batch = (context.data_sources.add_spark(f"spark_{suite.name}")
             .add_dataframe_asset(suite.name).add_batch_definition_whole_dataframe("whole"))
    expectation_suite = context.suites.add(gx.ExpectationSuite(
        name=suite.name, expectations=[check.expectation for check in suite.checks]))
    definition = context.validation_definitions.add(
        gx.ValidationDefinition(name=suite.name, data=batch, suite=expectation_suite))
    outcome = definition.run(batch_parameters={"dataframe": suite.frame}, result_format="SUMMARY")

    results = []
    for result in outcome.results:
        meta = result.expectation_config.meta
        details = result.result or {}
        results.append(QualityResult(
            suite=suite.name,
            expectation=meta["description"],
            severity=meta["severity"],
            success=bool(result.success),
            observed=int(details.get("element_count") or 0),
            failed=int(details.get("unexpected_count") or 0),
        ))
    return results


def make_gate(layer: str, store: QualityStore) -> Callable[[int, list[Suite]], list[QualityResult]]:
    """Gate of a layer: validates its suites, records and publishes the outcome, fails on `error` failures."""

    def gate(run_id: int, suites: list[Suite]) -> list[QualityResult]:
        results = [r for suite in suites for r in validate(suite)]
        store.record_quality_results(run_id, results)
        failed = [r for r in results if not r.success]
        push_quality_metrics(layer, len(failed))
        for r in failed:
            logger.warning("Quality check failed [%s] %s: %s (%d of %d rows)",
                           r.severity, r.suite, r.expectation, r.failed, r.observed)
        blocking = [r for r in failed if r.severity == ERROR]
        if blocking:
            raise QualityError(f"{layer}: {len(blocking)} error expectation(s) failed: "
                               + "; ".join(r.expectation for r in blocking))
        logger.info("Quality gate %s: %d expectations, %d failed (warn only)", layer, len(results), len(failed))
        return results

    return gate
