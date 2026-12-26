"""Runs inside Databricks: ``dlg.full_run`` on the uploaded landing files."""

import os
import sys

project, catalog, landing, out = sys.argv[1:]
os.environ.setdefault("DATABRICKS_RUNTIME_VERSION", "serverless")
os.environ.update(
    DLG_DATABRICKS_CATALOG=catalog,
    DLG_LANDING_ROOT=landing,
    DLG_CHECKPOINT_ROOT="/tmp/dlg/checkpoints",
    DLG_RESULTS_DIR="/tmp/dlg/results",
    DLG_DOCS_DIR="/tmp/dlg/docs",
    DLG_CATALOG_FILE=f"{project}/governance/catalog.yml",
    DLG_ROLES_FILE=f"{project}/governance/roles.yml",
)
sys.path.insert(0, f"{project}/src")
sys.argv = ["dlg.full_run", "--out", out]

from dlg.full_run import main  # noqa: E402

main()
