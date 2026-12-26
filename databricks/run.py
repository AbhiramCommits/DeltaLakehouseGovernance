"""Run the pipeline as a serverless Databricks job and download the result.

    pip install databricks-sdk
    python databricks/run.py --host https://<workspace>.cloud.databricks.com

Opens a browser to sign in. Everything goes into one new catalog and one workspace
folder, and both are deleted at the end, also after a failure.
"""

import argparse
import contextlib
import io
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.catalog import VolumeType
from databricks.sdk.service.compute import Environment
from databricks.sdk.service.jobs import JobEnvironment, SparkPythonTask, SubmitTask
from databricks.sdk.service.sql import StatementState
from databricks.sdk.service.workspace import ImportFormat

ROOT = Path(__file__).resolve().parents[1]
CATALOG = "dlg_demo"
PACKAGES = [
    "pydantic>=2.6",
    "pydantic-settings>=2.2",
    "pyyaml>=6.0",
    "sqlglot>=26,<31",
    "tabulate>=0.9",
    "typer>=0.12",
]


def sql(w: WorkspaceClient, statement: str) -> None:
    result = w.statement_execution.execute_statement(
        statement, next(iter(w.warehouses.list())).id, wait_timeout="50s"
    )
    while result.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(3)
        result = w.statement_execution.get_statement(result.statement_id)
    if result.status.error:
        raise RuntimeError(result.status.error.message)


def upload_code(w: WorkspaceClient, folder: str) -> None:
    files = [
        p
        for d in ("src/dlg", "governance")
        for p in (ROOT / d).rglob("*")
        if p.suffix in (".py", ".yml")
    ]
    files.append(ROOT / "databricks" / "job.py")
    for parent in sorted({p.relative_to(ROOT).parent.as_posix() for p in files}):
        w.workspace.mkdirs(f"{folder}/{parent}")
    for path in files:
        w.workspace.upload(
            f"{folder}/{path.relative_to(ROOT).as_posix()}",
            io.BytesIO(path.read_bytes()),
            format=ImportFormat.RAW,
            overwrite=True,
        )


def upload_data(w: WorkspaceClient, volume: str) -> None:
    files = [p for p in (ROOT / "landing").rglob("*") if p.suffix in (".json", ".csv")]
    if not files:
        raise SystemExit("landing/ is empty: run `make gen-data` first")

    def put(path: Path) -> None:
        with path.open("rb") as f:
            w.files.upload(
                f"{volume}/landing/{path.relative_to(ROOT / 'landing').as_posix()}",
                f,
                overwrite=True,
            )

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(put, files))


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--host", required=True)
    parser.add_argument(
        "--out", type=Path, default=ROOT / "results" / "databricks" / "serverless.json"
    )
    args = parser.parse_args()
    w = WorkspaceClient(host=args.host, auth_type="external-browser")
    folder = f"/Users/{w.current_user.me().user_name}/dlg_demo"
    volume = f"/Volumes/{CATALOG}/landing/files"
    if CATALOG in [c.name for c in w.catalogs.list()]:
        raise SystemExit(f"catalog {CATALOG} exists already; look at it and delete it first")
    try:
        sql(w, f"CREATE CATALOG {CATALOG}")  # the free edition refuses this through the API
        w.schemas.create("landing", CATALOG)
        w.volumes.create(CATALOG, "landing", "files", VolumeType.MANAGED)
        started = time.perf_counter()
        upload_code(w, folder)
        upload_data(w, volume)
        print(f"uploaded in {time.perf_counter() - started:.0f} s", flush=True)
        run = w.jobs.submit(
            run_name="dlg full run",
            timeout_seconds=3600,
            environments=[
                JobEnvironment(
                    "default", Environment(environment_version="4", dependencies=PACKAGES)
                )
            ],
            tasks=[
                SubmitTask(
                    task_key="full_run",
                    environment_key="default",
                    spark_python_task=SparkPythonTask(
                        f"/Workspace{folder}/databricks/job.py",
                        parameters=[
                            f"/Workspace{folder}",
                            CATALOG,
                            f"{volume}/landing",
                            f"{volume}/result.json",
                        ],
                    ),
                )
            ],
        )
        while not (state := w.jobs.get_run(run.run_id)).state.result_state:
            time.sleep(10)
        output = w.jobs.get_run_output(state.tasks[0].run_id)
        print(output.logs or "")
        if output.error:
            raise SystemExit(f"{output.error}\n{output.error_trace}")
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_bytes(w.files.download(f"{volume}/result.json").contents.read())
        print(
            f"job took {(state.end_time - state.start_time) / 1000:.0f} s with start-up; saved {args.out}"
        )
    finally:
        if CATALOG in [c.name for c in w.catalogs.list()]:
            w.catalogs.delete(CATALOG, force=True)
        with contextlib.suppress(NotFound):
            w.workspace.delete(folder, recursive=True)
        print("deleted the catalog and the folder")


if __name__ == "__main__":
    main()
