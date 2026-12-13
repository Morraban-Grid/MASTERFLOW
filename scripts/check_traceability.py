#!/usr/bin/env python3
"""CI-03: fail when an acceptance-criterion ID of an implemented spec appears in no test.

Specs that are still `Draft` or `Approved` are listed as pending but not enforced: their tests are written
when the work starts (CON-05), so their criteria cannot have tests yet.

Usage: python scripts/check_traceability.py [specs_dir] [tests_dir]
"""
import re
import sys
from pathlib import Path

ID_PATTERN = re.compile(r"\b[A-Z]{2,4}-AC\d+\b")
TEST_NAME_PATTERN = re.compile(r"(?<![A-Za-z0-9])([A-Z]{2,4})[-_]AC(\d+)(?!\d)")  # IDs as written in test names: EVT_AC3


STATUS_PATTERN = re.compile(r"^Status:\s*(\w+)", re.MULTILINE)


def spec_criteria(specs_dir: Path, implemented_only: bool = True) -> dict[str, str]:
    """Map every criterion ID defined in a spec (`- **XXX-ACn**`) to the spec file that defines it.

    With `implemented_only`, specs whose `Status:` is not `Implemented` are skipped (a spec without a
    status line is treated as implemented, the stricter choice).
    """
    defined: dict[str, str] = {}
    definition = re.compile(r"^- \*\*(" + ID_PATTERN.pattern + r")\*\*", re.MULTILINE)
    for spec in sorted(specs_dir.glob("[0-9][0-9][0-9]-*.md")):
        text = spec.read_text(encoding="utf-8")
        status = STATUS_PATTERN.search(text)
        if implemented_only and status and status.group(1) != "Implemented":
            continue
        for criterion in definition.findall(text):
            defined.setdefault(criterion, spec.name)
    return defined


def tested_ids(tests_dir: Path) -> set[str]:
    """IDs mentioned in Python tests under `tests_dir` or in Go tests (`*_test.go`) of the repository."""
    files = list(tests_dir.rglob("*.py")) + list(tests_dir.parent.glob("producers/**/*_test.go"))
    found: set[str] = set()
    for test_file in files:
        found |= {f"{prefix}-AC{n}" for prefix, n in TEST_NAME_PATTERN.findall(test_file.read_text(encoding="utf-8"))}
    return found


def find_missing(specs_dir: Path, tests_dir: Path) -> tuple[dict[str, str], list[str]]:
    defined = spec_criteria(specs_dir)
    tested = tested_ids(tests_dir)
    return defined, sorted(set(defined) - tested)


def main(argv: list[str]) -> int:
    root = Path(__file__).resolve().parent.parent
    specs_dir = Path(argv[1]) if len(argv) > 1 else root / "specs"
    tests_dir = Path(argv[2]) if len(argv) > 2 else root / "tests"
    defined, missing = find_missing(specs_dir, tests_dir)
    covered = len(defined) - len(missing)
    print(f"Acceptance criteria covered by a test: {covered}/{len(defined)} ({100 * covered // max(len(defined), 1)}%)")
    pending = set(spec_criteria(specs_dir, implemented_only=False)) - set(defined)
    if pending:
        print(f"Pending (spec not implemented yet, not enforced): {len(pending)}")
    for criterion in missing:
        print(f"  MISSING {criterion}  ({defined[criterion]})")
    return 1 if missing or not defined else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
