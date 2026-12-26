"""Run bronze to rollback once, with timings and a fingerprint of every table.

The laptop and Databricks run this same file, so their results can be compared::

    python -m dlg.full_run --out results/databricks/laptop.json
    python -m dlg.full_run --compare results/databricks/laptop.json results/databricks/serverless.json
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dlg.config import get_settings
from dlg.spark import get_spark

TABLES = (
    "bronze.sessions",
    "bronze.match_events",
    "bronze.purchases",
    "bronze.quarantine",
    "silver.sessions",
    "silver.match_events",
    "silver.purchases",
    "silver.quarantine",
    "gold.dim_player",
    "gold.fct_player_daily",
    "gold.fct_monetization_daily",
    "gold.fct_retention_cohort",
)


def fingerprint(df: DataFrame) -> dict[str, Any]:
    """Row count and an order-independent hash of every business column.

    Columns starting with ``_`` hold load times and batch ids, which differ in every
    run. Fractions are rounded to 4 places, because sums depend on the order of rows.
    """
    parts = []
    for field in df.schema.fields:
        if field.name.startswith("_") and field.name != "_raw_record":
            continue
        column = F.col(field.name)
        if field.dataType.simpleString() in ("double", "float"):
            column = F.round(column.cast("double"), 4)
        parts += [column.isNull(), column]
    row = df.select(F.xxhash64(*parts).cast("decimal(38,0)").alias("h")).agg(
        F.count("*").alias("rows"), F.sum("h").alias("hash")
    )
    result = row.collect()[0]
    return {"rows": result["rows"], "hash": str(result["hash"])}


def full_run(spark: SparkSession) -> dict[str, Any]:
    from dlg.governance.catalog import validate_catalog
    from dlg.governance.policies import apply_policies, region_filter_proof
    from dlg.pipelines.bronze import run_bronze
    from dlg.pipelines.gold import build_all, headline_metrics
    from dlg.pipelines.silver import run_silver
    from dlg.quality.runner import run_quality
    from dlg.timetravel import demo_rollback

    seconds: dict[str, float] = {}

    def step(name: str, action: Callable[[], Any]) -> Any:
        started = time.perf_counter()
        result = action()
        seconds[name] = round(time.perf_counter() - started, 1)
        print(f"{name}: {seconds[name]} s", flush=True)
        return result

    step("bronze", lambda: run_bronze(spark))
    step("silver", lambda: run_silver(spark))
    again_bronze = step("bronze again", lambda: run_bronze(spark))
    again_silver = step("silver again", lambda: run_silver(spark))
    step("gold", lambda: build_all(spark))
    policies = step("masked views", lambda: apply_policies(spark))
    quality = step("quality checks", lambda: run_quality(spark)).summary()
    tables = {name: fingerprint(spark.table(name)) for name in TABLES}
    rollback = step("rollback", lambda: demo_rollback(spark))
    report = validate_catalog(spark)
    return {
        "spark": spark.version,
        "seconds": seconds,
        "total_seconds": round(sum(seconds.values()), 1),
        "tables": tables,
        "headline": headline_metrics(spark),
        "second_load_changed_rows": sum(r.inserted_rows for r in again_bronze.values())
        + sum(r.inserted_rows + r.updated_rows for r in again_silver.values()),
        "quality": {k: quality[k] for k in ("total", "pass", "fail")},
        "views": len(policies.views_created),
        "region_filter": region_filter_proof(spark),
        "catalog": {"tables": len(report.checked_tables), "differences": len(report.issues)},
        "rollback_rows": [rollback.count_before, rollback.count_corrupt, rollback.count_after],
    }


def compare(left: dict[str, Any], right: dict[str, Any]) -> list[str]:
    """Names of the results that differ. Timings and versions are not compared."""
    different = [f"table {t}" for t in TABLES if left["tables"][t] != right["tables"][t]]
    keys = set(left) - {"spark", "seconds", "total_seconds", "tables"}
    return different + [k for k in sorted(keys) if left[k] != right[k]]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out")
    parser.add_argument("--compare", nargs=2, metavar="FILE")
    args = parser.parse_args()
    if args.compare:
        left, right = (json.loads(Path(p).read_text()) for p in args.compare)
        for name in left["seconds"]:
            print(f"{name:16}{left['seconds'][name]:8.1f} s{right['seconds'][name]:8.1f} s")
        print(f"{'total':16}{left['total_seconds']:8.1f} s{right['total_seconds']:8.1f} s")
        different = compare(left, right)
        print(
            "different: " + ", ".join(different)
            if different
            else "every table and result is the same"
        )
        raise SystemExit(bool(different))
    get_settings().ensure_dirs()
    result = full_run(get_spark("dlg-full-run"))
    text = json.dumps(result, indent=2, default=str) + "\n"
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text)
    print(text)


if __name__ == "__main__":
    main()
