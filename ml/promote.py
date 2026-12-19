"""Serve a new champion: the export file the stream processor reads and the MLflow alias move together.

Kept free of Spark and MLflow imports so it can be tested on its own.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

log = logging.getLogger("eta_promote")


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)  # atomic: the stream processor never reads half a file


def promote(doc: dict[str, Any], path: Path, set_alias: Callable[[], None]) -> None:
    """Write the export, then move the alias; if the alias update fails, put the previous export back.

    Either step can fail, so neither order is safe alone: rolling the local file back is the step
    that cannot itself fail on the registry.
    """
    previous = path.read_text(encoding="utf-8") if path.exists() else None
    _write(path, json.dumps(doc))
    try:
        set_alias()
    except Exception:
        if previous is None:
            path.unlink(missing_ok=True)
        else:
            _write(path, previous)
        log.error("Alias update failed: restored the previous export at %s", path)
        raise
    log.info("Champion exported to %s", path)
