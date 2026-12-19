"""Render the data contracts (governance/contracts/*.yaml) as one browsable catalogue: governance/CATALOG.md.

An index of every table (layer, owner, refresh, personal data, retention), a lineage graph
(Mermaid, drawn by GitHub and most Markdown viewers) and one section per table with its schema.
CI fails when CATALOG.md is out of date (governance/tests/test_catalog.py).

Usage:
  python governance/catalog.py
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent
CONTRACTS = ROOT / "contracts"
OUTPUT = ROOT / "CATALOG.md"
LAYERS = ("bronze", "silver", "gold", "serving", "ref")
TABLE = re.compile(r"(bronze|silver|gold|serving|ref)\.\w+")


def contracts() -> list[dict]:
    loaded = [yaml.safe_load(p.read_text(encoding="utf-8")) for p in sorted(CONTRACTS.glob("[!_]*.yaml"))]
    return sorted(loaded, key=lambda c: (LAYERS.index(c["table"].split(".")[0]), c["table"]))


def node(table: str) -> str:
    return table.replace(".", "_")


def lineage(items: list[dict]) -> list[str]:
    """Mermaid graph of table-to-table lineage (files, topics and dashboards are listed per table)."""
    edges = set()
    for c in items:
        for ref in c["lineage"]["upstream"]:
            if m := TABLE.match(ref):
                edges.add((m.group(0), c["table"]))
        for ref in c["lineage"]["downstream"]:
            if m := TABLE.match(ref):
                edges.add((c["table"], m.group(0)))
        if c.get("published_to"):
            edges.add((c["table"], c["published_to"]))
    lines = ["```mermaid", "flowchart LR"]
    for layer in LAYERS:
        members = sorted({t for edge in edges for t in edge if t.startswith(f"{layer}.")})
        if members:
            lines.append(f"  subgraph {layer}")
            lines += [f"    {node(t)}[{t}]" for t in members]
            lines.append("  end")
    lines += [f"  {node(a)} --> {node(b)}" for a, b in sorted(edges)]
    return [*lines, "```"]


def cell(value: object) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")


def render(items: list[dict]) -> str:
    out = [
        "# MARLEY data catalogue",
        "",
        "Generated from [`contracts/`](contracts/) by `python governance/catalog.py`. Do not edit by hand.",
        "",
        f"{len(items)} tables. Personal data: the MMSI of leisure craft (see [GDPR register](gdpr/register.md)).",
        "",
        "| Table | Layer | Owner | Refresh | Personal data | Retention |",
        "|---|---|---|---|---|---|",
    ]
    for c in items:
        anchor = c["table"].replace(".", "")
        personal = "yes" if c["contains_personal_data"] else "no"
        out.append(
            f"| [{c['table']}](#{anchor}) | {c['table'].split('.')[0]} | {c['owner']} | {cell(c['refresh'])} "
            f"| {personal} | {cell(c['retention'])} |"
        )
    out += ["", "## Lineage", "", *lineage(items), ""]
    for c in items:
        out += [f"## {c['table']}", ""]
        if c.get("description"):
            out += [cell(c["description"]), ""]
        facts = [
            ("Owner", c["owner"]),
            ("Source", c["source"]),
            ("Location", c["location"]),
            ("Published to", c.get("published_to")),
            ("Refresh", c["refresh"]),
            ("Licence", c["licence"]),
            ("Personal data", c.get("gdpr_note") or ("yes" if c["contains_personal_data"] else "no")),
            ("Retention", c["retention"]),
            ("Partitioned by", ", ".join(c.get("partitioned_by") or []) or None),
            ("Upstream", ", ".join(c["lineage"]["upstream"]) or None),
            ("Downstream", ", ".join(c["lineage"]["downstream"]) or None),
            ("Quality gates", "; ".join(c.get("quality_gates") or []) or None),
        ]
        out += [f"- **{k}:** {cell(v)}" for k, v in facts if v]
        if isinstance(c["schema"], str):  # e.g. "same columns as ..."
            out += ["", f"Schema: {cell(c['schema'])}", ""]
            continue
        out += ["", "| Column | Type | Nullable | Description |", "|---|---|---|---|"]
        for col in c["schema"]:
            nullable = "yes" if col.get("nullable", True) else "no"
            out.append(f"| `{col['name']}` | {col['type']} | {nullable} | {cell(col.get('description', ''))} |")
        out.append("")
    return "\n".join(out)


def main() -> None:
    OUTPUT.write_text(render(contracts()), encoding="utf-8", newline="\n")
    print(f"Wrote {OUTPUT}")


if __name__ == "__main__":
    main()
