"""The browsable catalogue (governance/CATALOG.md) matches the contracts. Regenerate: python governance/catalog.py"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import catalog


def test_catalog_is_up_to_date() -> None:
    assert catalog.OUTPUT.read_text(encoding="utf-8") == catalog.render(catalog.contracts()), (
        "governance/CATALOG.md is stale: run python governance/catalog.py"
    )
