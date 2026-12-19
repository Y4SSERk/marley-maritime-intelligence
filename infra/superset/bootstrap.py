"""Import the MARLEY dashboards (infra/superset/assets) into Superset at startup: dashboards as code.

The bundle in Git holds no password: the database URI is built here from the environment (marley_bi,
the read-only login from infra/postgres/roles.sql). Assets are overwritten on every start, so change
them in the YAML (or export from the UI and copy the files back), not only in the UI.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path
from urllib.parse import quote_plus

ASSETS = Path(__file__).with_name("assets")
PLACEHOLDER_URI = "postgresql+psycopg2://marley_bi:XXXXXXXXXX@postgres:5432/marley"  # in assets/databases/


def main() -> int:
    password = os.environ.get("BI_DB_PASSWORD")
    if not password:
        print("bootstrap: BI_DB_PASSWORD is not set; skipping the dashboard import", file=sys.stderr)
        return 0
    uri = "postgresql+psycopg2://marley_bi:{}@postgres:5432/{}".format(
        quote_plus(password), quote_plus(os.environ.get("POSTGRES_DB", "marley"))
    )
    with tempfile.TemporaryDirectory() as tmp:
        bundle = Path(tmp) / "marley.zip"
        with zipfile.ZipFile(bundle, "w") as archive:
            for path in sorted(ASSETS.rglob("*.yaml")):
                text = path.read_text(encoding="utf-8")
                if path.parent.name == "databases":
                    text = text.replace(PLACEHOLDER_URI, uri)
                # Superset expects every file under one root folder in the archive.
                archive.writestr(f"marley/{path.relative_to(ASSETS).as_posix()}", text)
        result = subprocess.run(
            ["superset", "import-dashboards", "--path", str(bundle), "--username", "admin"], check=False
        )
    if result.returncode:
        print("bootstrap: dashboard import failed (see above); Superset starts anyway", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
