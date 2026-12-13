"""MET-05 / MET-AC4 / CON-02: no literal passwords in infrastructure or configuration files."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCAN = [*ROOT.joinpath("infra").rglob("*"), ROOT / "docker-compose.yml", ROOT / ".env.example"]

# Variable references are not literals: ${VAR}, ${VAR:?msg}, $VAR, $$VAR and psql's :'var'
_VARIABLE = re.compile(r"""\$\{[^}]*\}|\$\$?\w+|:'\w+'""")
# PASSWORD 'literal'  |  PASSWORD: literal  |  PASSWORD=literal
_LITERAL = re.compile(r"""(?ix) password \s* (?: \s'[^']+' | [:=] \s* ["']? [^\s"']+ )""")


def has_literal_password(line: str) -> bool:
    return bool(_LITERAL.search(_VARIABLE.sub("", line)))


def _lines(path):
    for number, line in enumerate(path.read_text(errors="ignore").splitlines(), 1):
        if not line.lstrip().startswith(("#", "--")):
            yield number, line


def test_MET_AC4_no_literal_passwords_in_infra_compose_or_env_example():
    offenders = []
    for path in SCAN:
        if path.is_file() and path.suffix in {".sql", ".sh", ".yml", ".yaml", ".example"}:
            offenders += [f"{path.relative_to(ROOT)}:{n}: {line.strip()}"
                          for n, line in _lines(path) if has_literal_password(line)]
    assert offenders == []


def test_the_scanner_catches_literal_passwords():
    assert has_literal_password("CREATE ROLE x LOGIN PASSWORD 'hunter2'")
    assert has_literal_password("      POSTGRES_PASSWORD: hunter2")
    assert has_literal_password("DB_PASSWORD=hunter2")
    assert has_literal_password("      GF_SECURITY_ADMIN_PASSWORD: ${X:-admin}hunter2")


def test_the_scanner_accepts_variables_and_empty_values():
    assert not has_literal_password("ALTER ROLE etl_writer PASSWORD :'etl_pw'")
    assert not has_literal_password("      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?set in .env}")
    assert not has_literal_password("MINIO_ROOT_PASSWORD=")
    assert not has_literal_password("      MASTERFLOW_DB_PASSWORD: ${POSTGRES_PASSWORD}")
    assert not has_literal_password("until mc alias set lake http://minio:9000 $$MINIO_ROOT_USER $$MINIO_ROOT_PASSWORD; do")
