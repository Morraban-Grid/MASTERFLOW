#!/usr/bin/env python3
"""CI-AC1: build a `.env` from `.env.example`, filling every blank value with a throw-away one.

Usage: python scripts/make_ci_env.py [.env.example] [.env]
Never use these values outside CI: they are derived from the variable names.
"""
import sys
from pathlib import Path

# Variables that must match another one (the pipelines log in as the role created at init)
SAME_AS = {"MASTERFLOW_DB_PASSWORD": "ETL_WRITER_PASSWORD", "RETAIL_DB_PASSWORD": "ETL_WRITER_PASSWORD"}
FIXED = {"RETAIL_DB_USER": "etl_writer"}


def fill_blanks(example_text: str) -> str:
    values: dict[str, str] = {}
    lines = example_text.splitlines()
    for line in lines:
        key, sep, value = line.partition("=")
        if sep and not line.lstrip().startswith("#"):
            values[key.strip()] = value.strip() or FIXED.get(key.strip(), f"ci-{key.strip().lower().replace('_', '-')}")
    out = []
    for line in lines:
        key, sep, _ = line.partition("=")
        if sep and not line.lstrip().startswith("#"):
            key = key.strip()
            line = f"{key}={values[SAME_AS[key]] if key in SAME_AS else values[key]}"
        out.append(line)
    return "\n".join(out) + "\n"


def main(argv: list[str]) -> None:
    example = Path(argv[1]) if len(argv) > 1 else Path(".env.example")
    target = Path(argv[2]) if len(argv) > 2 else Path(".env")
    target.write_text(fill_blanks(example.read_text(encoding="utf-8")), encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv)
