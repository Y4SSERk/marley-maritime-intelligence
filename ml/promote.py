"""Serve a new champion: the export file the stream processor reads and the MLflow alias move together.

Kept free of Spark and MLflow imports so it can be tested on its own.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

log = logging.getLogger("eta_promote")


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")  # one per write: concurrent runs never share it
    try:
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(path)  # atomic: the stream processor never reads half a file
    finally:
        tmp.unlink(missing_ok=True)  # only left over when writing or replacing failed


def _confirmed(alias_moved: Callable[[], bool] | None) -> bool:
    try:
        return alias_moved is not None and alias_moved()
    except Exception as error:
        # Registry unreachable: its state is unknown. Fall back to the last confirmed export; the
        # alias error is still raised, so the run fails and the next one promotes again.
        log.error("Cannot confirm the alias (%s): treating the update as failed", error)
        return False


def _rollback(path: Path, previous: str | None, ours: str) -> None:
    if not path.exists() or path.read_text(encoding="utf-8") != ours:
        log.warning("%s changed since this run wrote it: leaving the newer export in place", path)
        return
    if previous is None:
        path.unlink()
        log.error("Alias update failed: removed the new export at %s (no earlier champion)", path)
    else:
        _write(path, previous)
        log.error("Alias update failed: restored the previous export at %s", path)


def promote(
    doc: dict[str, Any], path: Path, set_alias: Callable[[], None], alias_moved: Callable[[], bool] | None = None
) -> None:
    """Write the export, then move the alias; if the alias update fails, put the previous export back.

    Either step can fail, so neither order is safe alone: rolling the local file back is the step that
    does not depend on the registry. ``alias_moved`` asks the registry whether a failed call went
    through anyway (a lost response); if it did, the new export stays and nothing is raised.
    """
    previous = path.read_text(encoding="utf-8") if path.exists() else None
    ours = json.dumps(doc)
    _write(path, ours)
    try:
        set_alias()
    except BaseException as alias_error:  # Ctrl-C and SystemExit roll back too
        try:
            if isinstance(alias_error, Exception) and _confirmed(alias_moved):
                log.warning(
                    "Alias call failed (%s) but the registry has the new alias: keeping the export", alias_error
                )
                return
        except BaseException:  # interrupted while asking the registry: roll back, then stop
            _rollback(path, previous, ours)
            raise
        try:
            _rollback(path, previous, ours)
        except Exception as rollback_error:
            log.error("Alias update and export rollback both failed for %s: %s", path, rollback_error)
            raise alias_error from rollback_error
        raise
    log.info("Champion exported to %s", path)
