"""Copy Airflow's tested constraints into pipelines/pyproject.toml, for the packages pipelines/uv.lock uses.

Airflow is only supported when installed against its constraints file. uv takes constraints only inline
([tool.uv] constraint-dependencies), so this script rewrites the block between the markers. Packages that
pipelines/pyproject.toml pins itself with == (dependencies or dependency groups) are left out: those pins win. Run it through `make lock`.
"""

from __future__ import annotations

import re
import sys
import tomllib
import urllib.request
from pathlib import Path

PIPELINES = Path(__file__).resolve().parents[2] / "pipelines"
BEGIN, END = "  # >>> airflow constraints (make lock)\n", "  # <<< airflow constraints\n"
PYTHON = "3.11"


def norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def main() -> None:
    pyproject = PIPELINES / "pyproject.toml"
    text = pyproject.read_text(encoding="utf-8")
    config = tomllib.loads(text)
    deps = config["project"]["dependencies"] + [d for g in config.get("dependency-groups", {}).values() for d in g]
    pinned = {norm(m.group(1)): m.group(2) for d in deps if (m := re.match(r"([A-Za-z0-9_.-]+)==([^;\s]+)", d))}
    version = pinned["apache-airflow"]
    locked = {norm(p["name"]) for p in tomllib.loads((PIPELINES / "uv.lock").read_text("utf-8"))["package"]}

    url = f"https://raw.githubusercontent.com/apache/airflow/constraints-{version}/constraints-{PYTHON}.txt"
    with urllib.request.urlopen(url, timeout=30) as response:
        lines = response.read().decode().splitlines()
    constraints = {
        norm(m.group(1)): f"{m.group(1)}=={m.group(2)}"
        for line in lines
        if (m := re.match(r"([A-Za-z0-9_.-]+)==(\S+)$", line.strip()))
    }
    keep = sorted(spec for name, spec in constraints.items() if name in locked and name not in pinned)

    start, stop = text.index(BEGIN) + len(BEGIN), text.index(END)
    block = "".join(f'  "{spec}",\n' for spec in keep)
    pyproject.write_text(text[:start] + block + text[stop:], encoding="utf-8", newline="\n")
    print(f"{len(keep)} constraints from Airflow {version} (Python {PYTHON})", file=sys.stderr)


if __name__ == "__main__":
    main()
