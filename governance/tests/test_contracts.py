"""The catalogue stays true: every serving table has a contract, PostgreSQL schemas match the DDL,
and lineage only points to tables the catalogue knows. Run: python -m pytest governance/tests"""

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = sorted(p for p in (ROOT / "governance/contracts").glob("*.yaml") if not p.name.startswith("_"))
SQL = "\n".join(p.read_text(encoding="utf-8") for p in sorted((ROOT / "infra/postgres/init").glob("*.sql")))
REQUIRED = {
    "table",
    "owner",
    "source",
    "location",
    "refresh",
    "licence",
    "contains_personal_data",
    "retention",
    "lineage",
    "schema",
}


def load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def ddl() -> dict[str, list[tuple[str, str, bool]]]:
    """table -> [(column, type, nullable)] from CREATE TABLE and ALTER TABLE ... ADD COLUMN."""
    tables: dict[str, list[tuple[str, str, bool]]] = {}
    for name, body in re.findall(r"CREATE TABLE IF NOT EXISTS (\w+\.\w+) \((.*?)\n\);", SQL, re.DOTALL):
        columns = tables.setdefault(name, [])
        for line in body.splitlines():
            line = line.split("--")[0].strip().rstrip(",")
            if not line or line.startswith("PRIMARY KEY"):
                continue
            for part in line.split(","):
                column, *rest = part.split()
                text = " ".join(rest)
                not_null = "NOT NULL" in text or "PRIMARY KEY" in text
                columns.append((column, text.replace("NOT NULL", "").replace("PRIMARY KEY", "").strip(), not not_null))
    for name, body in re.findall(r"ALTER TABLE (\w+\.\w+)(.*?);", SQL, re.DOTALL):
        for column, kind in re.findall(r"ADD COLUMN IF NOT EXISTS (\w+)\s+([a-z ]+?)\s*[,\n]", body + "\n"):
            tables[name].append((column, kind.strip(), True))
    return tables


CATALOGUE = {load(p)["table"]: load(p) for p in CONTRACTS}
PUBLISHED = {c["published_to"]: c for c in CATALOGUE.values() if c.get("published_to")}
DDL = ddl()


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: p.stem)
def test_contract_is_complete(path: Path) -> None:
    contract = load(path)
    assert contract.keys() >= REQUIRED, f"missing {REQUIRED - contract.keys()}"
    assert path.stem == contract["table"].replace(".", "_")
    assert {"upstream", "downstream"} <= contract["lineage"].keys()
    if contract["contains_personal_data"]:
        assert contract.get("gdpr_note"), "say what makes it personal data"


def test_every_postgres_table_has_a_contract() -> None:
    missing = sorted(t for t in DDL if t not in CATALOGUE and t not in PUBLISHED)
    assert not missing


@pytest.mark.parametrize("table", sorted(t for t in DDL if t in CATALOGUE))
def test_postgres_schema_matches_ddl(table: str) -> None:
    documented = [(c["name"], c["type"], c.get("nullable", True)) for c in CATALOGUE[table]["schema"]]
    assert documented == DDL[table]


@pytest.mark.parametrize("table", sorted(PUBLISHED))
def test_published_copy_is_covered(table: str) -> None:
    documented = {c["name"] for c in PUBLISHED[table]["schema"]}
    assert {name for name, _, _ in DDL[table]} <= documented


def test_lineage_points_to_known_tables() -> None:
    known = CATALOGUE.keys() | PUBLISHED.keys()
    unknown = {
        ref
        for contract in CATALOGUE.values()
        for ref in contract["lineage"]["upstream"] + contract["lineage"]["downstream"]
        if re.fullmatch(r"(bronze|silver|gold|serving|ref)\.\w+", ref) and ref not in known
    }
    assert not unknown
