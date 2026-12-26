"""The comparison between the laptop and Databricks must notice a difference."""

from __future__ import annotations

import copy

from dlg.full_run import TABLES, compare, fingerprint
from dlg.lakehouse import ddl_for
from dlg.schemas import SILVER_SCHEMAS

SCHEMA = "id string, amount double, note string, _batch_id string"


def _print(spark, rows):
    return fingerprint(spark.createDataFrame(rows, SCHEMA))


def test_fingerprint_ignores_order_load_columns_and_float_noise(spark):
    first = _print(spark, [("a", 0.3, None, "b1"), ("b", 2.0, "x", "b1")])
    second = _print(spark, [("b", 2.0, "x", "b2"), ("a", 0.1 + 0.2, None, "b2")])
    assert first == second


def test_fingerprint_notices_a_changed_value_a_moved_null_and_a_repeated_row(spark):
    base = _print(spark, [("a", 1.0, "x", "b")])
    assert base != _print(spark, [("a", 1.01, "x", "b")])
    assert base != _print(spark, [("a", 1.0, None, "b")])
    assert base != _print(spark, [("a", 1.0, "x", "b"), ("a", 1.0, "x", "b")])


def test_compare_names_what_differs():
    left = {
        "spark": "3.5.1",
        "seconds": {},
        "total_seconds": 1,
        "tables": {t: {"rows": 1, "hash": "1"} for t in TABLES},
        "headline": {"players": 2},
    }
    right = copy.deepcopy(left) | {"spark": "4.2.0", "total_seconds": 9}
    assert compare(left, right) == []
    right["tables"]["gold.dim_player"]["hash"] = "2"
    right["headline"]["players"] = 3
    assert compare(left, right) == ["table gold.dim_player", "headline"]


def test_managed_tables_have_no_location():
    assert "LOCATION" not in ddl_for("x", SILVER_SCHEMAS["sessions"], None)
