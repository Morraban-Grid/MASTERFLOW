"""CI-03, CI-AC1, CI-AC2: traceability of acceptance criteria and a clean-clone environment."""
import importlib.util
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


traceability = _load("check_traceability")
make_ci_env = _load("make_ci_env")


def test_CI_AC2_every_acceptance_criterion_of_the_specs_is_covered_by_a_test():
    defined, missing = traceability.find_missing(ROOT / "specs", ROOT / "tests")
    assert len(defined) >= 25
    assert missing == [], f"criteria without a test: {missing}"


def test_CI_03_the_script_reports_an_untested_criterion(tmp_path):
    (tmp_path / "specs").mkdir()
    (tmp_path / "tests").mkdir()
    (tmp_path / "specs" / "001-x.md").write_text("Status: Implemented\n- **XXX-AC1** a\n- **XXX-AC2** b\n")
    (tmp_path / "tests" / "test_x.py").write_text("def test_XXX_AC1(): ...\n")
    defined, missing = traceability.find_missing(tmp_path / "specs", tmp_path / "tests")
    assert set(defined) == {"XXX-AC1", "XXX-AC2"} and missing == ["XXX-AC2"]
    assert traceability.main(["x", str(tmp_path / "specs"), str(tmp_path / "tests")]) == 1


def test_CI_AC1_example_env_filled_with_throwaway_values_satisfies_the_compose_file():
    filled = make_ci_env.fill_blanks((ROOT / ".env.example").read_text())
    env = dict(line.split("=", 1) for line in filled.splitlines() if "=" in line and not line.startswith("#"))
    assert all(value for value in env.values()), "a variable is still blank"
    required = set(re.findall(r"\$\{([A-Z_]+):\?", (ROOT / "docker-compose.yml").read_text()))
    assert required <= set(env), f"compose needs variables missing in .env.example: {required - set(env)}"
    assert env["MASTERFLOW_DB_PASSWORD"] == env["ETL_WRITER_PASSWORD"]


def test_CI_AC1_the_ci_workflow_runs_the_stack_from_the_generated_env():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert "scripts/make_ci_env.py" in workflow and "docker compose up" in workflow


def test_CI_03_criteria_of_specs_not_yet_implemented_are_not_enforced(tmp_path):
    (tmp_path / "specs").mkdir()
    (tmp_path / "tests").mkdir()
    (tmp_path / "specs" / "001-done.md").write_text("Status: Implemented\n- **AAA-AC1** a\n")
    (tmp_path / "specs" / "002-next.md").write_text("Status: Draft\n- **BBB-AC1** b\n")
    (tmp_path / "tests" / "test_a.py").write_text("def test_AAA_AC1(): ...\n")
    defined, missing = traceability.find_missing(tmp_path / "specs", tmp_path / "tests")
    assert set(defined) == {"AAA-AC1"} and missing == []
    assert set(traceability.spec_criteria(tmp_path / "specs", implemented_only=False)) == {"AAA-AC1", "BBB-AC1"}
