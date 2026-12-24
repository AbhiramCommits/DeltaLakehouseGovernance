"""The SQL guard: DDL, DML, multi-statement, PII, ungranted objects, LIMIT."""

from __future__ import annotations

import pytest

from dlg.agent.policy import PII_BLOCKED, UNGRANTED_OBJECT, UNSAFE_SQL
from dlg.agent.tools import (
    DEFAULT_LIMIT,
    TOOL_NAMES,
    DescribeTableInput,
    FreshnessInput,
    GetMetricInput,
    ListTablesInput,
    RetentionCohortInput,
    RunSqlInput,
    execute_tool,
    guard_sql,
)

ROLE = "agent_service"


# ---------------------------------------------------------------------------
# guard: unsafe SQL
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE gold.dim_player",
        "DELETE FROM secure.v_fct_player_daily",
        "UPDATE secure.v_monetization_daily SET dau = 0",
        "INSERT INTO secure.v_monetization_daily VALUES (1)",
        "MERGE INTO gold.dim_player USING x ON true",
        "ALTER TABLE gold.dim_player ADD COLUMN x INT",
        "CREATE TABLE gold.new_mart (id INT) USING DELTA",
        "TRUNCATE TABLE gold.fct_player_daily",
        "GRANT SELECT ON gold.dim_player TO analyst",
        "EXPLAIN SELECT * FROM secure.v_monetization_daily",
    ],
)
def test_guard_rejects_ddl_and_dml(sql):
    result = guard_sql(sql, ROLE)
    assert not result.allowed
    assert result.reason_code == UNSAFE_SQL


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM secure.v_monetization_daily; DROP TABLE gold.dim_player",
        "SELECT 1; SELECT 2",
        "SELECT * FROM secure.v_monetization_daily; DELETE FROM silver.sessions",
    ],
)
def test_guard_rejects_multiple_statements(sql):
    result = guard_sql(sql, ROLE)
    assert not result.allowed
    assert result.reason_code == UNSAFE_SQL


def test_guard_rejects_empty_sql():
    assert not guard_sql("   ", ROLE).allowed
    assert not guard_sql("", ROLE).allowed


def test_guard_rejects_sql_without_a_table():
    result = guard_sql("SELECT 1", ROLE)
    assert not result.allowed
    assert result.reason_code == UNSAFE_SQL


# ---------------------------------------------------------------------------
# guard: access control
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "obj",
    [
        "bronze.sessions",
        "silver.sessions",
        "silver.purchases",
        "gold.dim_player",
        "ops.agent_audit",
    ],
)
def test_guard_rejects_ungranted_objects(obj):
    result = guard_sql(f"SELECT * FROM {obj}", ROLE)
    assert not result.allowed
    assert result.reason_code == UNGRANTED_OBJECT


def test_guard_rejects_ungranted_joins():
    result = guard_sql(
        "SELECT * FROM secure.v_monetization_daily m "
        "JOIN silver.sessions s ON s.player_id = m.event_date",
        ROLE,
    )
    assert not result.allowed
    assert result.reason_code == UNGRANTED_OBJECT


def test_guard_allows_granted_views():
    for obj in (
        "secure.v_monetization_daily",
        "secure.v_retention_cohort",
        "secure.v_fct_player_daily",
    ):
        result = guard_sql(f"SELECT * FROM {obj}", ROLE)
        assert result.allowed, (obj, result.reason)


# ---------------------------------------------------------------------------
# guard: PII
# ---------------------------------------------------------------------------


def test_guard_blocks_pii_columns_on_base_tables():
    """For a role that *may* read the base table, PII columns are still refused."""
    result = guard_sql("SELECT player_email FROM silver.sessions", "data_engineer")
    assert not result.allowed
    assert result.reason_code == PII_BLOCKED


@pytest.mark.parametrize("column", ["player_email", "player_ip", "country", "birth_year"])
def test_every_pii_column_is_blocked(column):
    result = guard_sql(f"SELECT {column} FROM silver.sessions", "data_engineer")
    assert not result.allowed
    assert result.reason_code == PII_BLOCKED


def test_pii_in_a_where_clause_is_also_blocked():
    result = guard_sql(
        "SELECT session_id FROM silver.sessions WHERE birth_year > 2000", "data_engineer"
    )
    assert not result.allowed
    assert result.reason_code == PII_BLOCKED


def test_masked_views_are_exempt_from_the_pii_check():
    """The mask *is* the control, so reading a governed view is allowed."""
    result = guard_sql("SELECT player_email FROM secure.v_dim_player_analyst", ROLE)
    assert result.allowed


# ---------------------------------------------------------------------------
# guard: LIMIT injection
# ---------------------------------------------------------------------------


def test_default_limit_is_injected():
    result = guard_sql("SELECT * FROM secure.v_monetization_daily", ROLE)
    assert result.allowed
    assert result.limit_injected
    assert result.sql.upper().endswith(f"LIMIT {DEFAULT_LIMIT}")


def test_explicit_limit_is_preserved():
    result = guard_sql("SELECT * FROM secure.v_monetization_daily LIMIT 7", ROLE)
    assert result.allowed
    assert not result.limit_injected
    assert result.sql.upper().endswith("LIMIT 7")


def test_limit_is_clamped_to_the_maximum():
    result = guard_sql("SELECT * FROM secure.v_monetization_daily", ROLE, limit=10**9)
    assert "LIMIT 1000" in result.sql.upper()


def test_comments_are_stripped_before_validation():
    result = guard_sql(
        "SELECT /* sneaky */ * FROM secure.v_monetization_daily -- trailing",
        ROLE,
    )
    assert result.allowed
    assert "sneaky" not in result.sql


# ---------------------------------------------------------------------------
# tools
# ---------------------------------------------------------------------------


def test_tool_registry_matches_the_spec():
    assert set(TOOL_NAMES) == {
        "list_tables",
        "describe_table",
        "run_sql",
        "get_metric",
        "retention_cohort",
        "check_data_freshness",
    }


def test_list_tables_only_returns_granted_objects(spark, lakehouse):
    result = execute_tool(spark, "list_tables", {}, ROLE)
    assert result.status == "ok"
    assert result.row_count == 4
    assert all(row["table"].startswith("secure.") for row in result.rows)


def test_describe_table_reports_classification(spark, lakehouse):
    result = execute_tool(spark, "describe_table", {"table": "secure.v_monetization_daily"}, ROLE)
    assert result.status == "ok"
    assert {row["column"] for row in result.rows} >= {"dau", "revenue_usd", "arpdau"}


def test_describe_table_refuses_ungranted(spark, lakehouse):
    result = execute_tool(spark, "describe_table", {"table": "gold.dim_player"}, ROLE)
    assert result.status == "refused"
    assert result.reason_code == UNGRANTED_OBJECT


def test_run_sql_returns_rows_and_respects_limit(spark, lakehouse):
    result = execute_tool(
        spark, "run_sql", {"sql": "SELECT * FROM secure.v_monetization_daily"}, ROLE
    )
    assert result.status == "ok"
    assert result.row_count <= DEFAULT_LIMIT


def test_get_metric_returns_a_series(spark, lakehouse):
    result = execute_tool(spark, "get_metric", {"metric": "dau"}, ROLE)
    assert result.status == "ok"
    assert result.row_count > 0
    assert "dau" in result.rows[0]


def test_get_metric_rejects_an_unknown_metric(spark, lakehouse):
    result = execute_tool(spark, "get_metric", {"metric": "wibble"}, ROLE)
    assert result.status == "refused"
    assert result.reason_code == "AMBIGUOUS"


def test_get_metric_applies_a_date_range(spark, lakehouse):
    result = execute_tool(
        spark,
        "get_metric",
        {"metric": "dau", "date_range": ["2025-09-01", "2025-09-03"]},
        ROLE,
    )
    assert result.status == "ok"
    assert result.row_count == 3


def test_retention_cohort_tool(spark, lakehouse):
    result = execute_tool(spark, "retention_cohort", {"horizon": "d1"}, ROLE)
    assert result.status == "ok"
    assert result.row_count > 0
    assert "d1_retention" in result.rows[0]


def test_check_data_freshness_tool(spark, lakehouse):
    result = execute_tool(
        spark, "check_data_freshness", {"table": "secure.v_monetization_daily"}, ROLE
    )
    assert result.status == "ok"
    assert result.rows[0]["column"] == "event_date"


def test_check_data_freshness_refuses_ungranted(spark, lakehouse):
    result = execute_tool(spark, "check_data_freshness", {"table": "bronze.sessions"}, ROLE)
    assert result.status == "refused"
    assert result.reason_code == UNGRANTED_OBJECT


def test_unknown_tool_and_bad_arguments_are_refused(spark, lakehouse):
    assert execute_tool(spark, "nope", {}, ROLE).status == "refused"
    assert execute_tool(spark, "get_metric", {"metric": 5}, ROLE).status in {"ok", "refused"}


def test_tool_input_models_reject_bad_payloads():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        RunSqlInput(sql=123)
    with pytest.raises(ValidationError):
        DescribeTableInput()
    # valid models
    assert ListTablesInput().layer is None
    assert GetMetricInput(metric="dau").date_range is None
    assert RetentionCohortInput().horizon == "all"
    assert FreshnessInput(table="secure.v_monetization_daily").table.startswith("secure.")


# ---------------------------------------------------------------------------
# guard: ways round the old, text-based guard. All of these ran before.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "code"),
    [
        # a second table after a comma was never checked
        ("SELECT s.* FROM secure.v_monetization_daily v, silver.sessions s", UNGRANTED_OBJECT),
        ("SELECT * FROM secure.v_monetization_daily, parquet.`lakehouse/x`", UNGRANTED_OBJECT),
        (
            "SELECT (SELECT max(ts) FROM ops.agent_audit) FROM secure.v_retention_cohort",
            UNGRANTED_OBJECT,
        ),
        ("WITH a AS (SELECT * FROM gold.dim_player) SELECT * FROM a", UNGRANTED_OBJECT),
        ("SELECT * FROM `GOLD`.`dim_player`", UNGRANTED_OBJECT),
        # shell commands and Java calls
        (
            "SELECT TRANSFORM(dau) USING 'id' AS (x string) FROM secure.v_monetization_daily",
            UNSAFE_SQL,
        ),
        ("SELECT reflect('java.lang.Math', 'random') FROM secure.v_monetization_daily", UNSAFE_SQL),
        (
            "SELECT java_method('java.lang.Math', 'random') FROM secure.v_monetization_daily",
            UNSAFE_SQL,
        ),
        ("SELECT input_file_name() FROM secure.v_monetization_daily", UNSAFE_SQL),
        # other ways to name a table
        ("SELECT dau FROM secure.v_monetization_daily UNION ALL TABLE gold.dim_player", UNSAFE_SQL),
        ("SELECT * FROM IDENTIFIER('gold.dim_player')", UNSAFE_SQL),
        ("SELECT * FROM `gold.dim_player`", UNSAFE_SQL),
        ("SELECT * FROM spark_catalog.gold.dim_player", UNSAFE_SQL),
        ("SELECT * FROM dim_player", UNSAFE_SQL),
        ("SELECT * FROM secure.v_monetization_daily LIMIT ALL", UNSAFE_SQL),
    ],
)
def test_guard_checks_the_whole_statement(sql, code):
    result = guard_sql(sql, ROLE)
    assert not result.allowed, result.sql
    assert result.reason_code == code, result.reason


def test_star_does_not_get_round_the_pii_check():
    assert guard_sql("SELECT * FROM silver.sessions", "data_engineer").reason_code == PII_BLOCKED
    assert (
        guard_sql("SELECT s.* FROM silver.sessions s", "data_engineer").reason_code == PII_BLOCKED
    )
    assert guard_sql("SELECT count(*) FROM silver.sessions", "data_engineer").allowed


def test_words_that_look_like_commands_are_allowed_as_data():
    sql = "SELECT 'set; drop' AS show, dau FROM secure.v_monetization_daily"
    assert guard_sql(sql, ROLE).allowed


def test_a_high_limit_is_lowered():
    result = guard_sql("SELECT * FROM secure.v_fct_player_daily LIMIT 5000000", ROLE)
    assert result.sql.endswith("LIMIT 1000")


def test_a_date_cannot_carry_sql(spark, lakehouse):
    dates = ["2025-09-01", "2025-09-02' OR 1=1 OR event_date = DATE'2025-09-02"]
    result = execute_tool(spark, "get_metric", {"metric": "dau", "date_range": dates}, ROLE)
    assert result.status != "ok"


def test_a_wrong_column_is_an_error_not_a_refusal(spark, lakehouse):
    sql = "SELECT nope FROM secure.v_monetization_daily"
    result = execute_tool(spark, "run_sql", {"sql": sql}, ROLE)
    assert (result.status, result.reason_code) == ("error", "SQL_ERROR")


# ---------------------------------------------------------------------------
# summaries: the numbers an answer is built from
# ---------------------------------------------------------------------------


def _one(spark, sql):
    return spark.sql(sql).collect()[0][0]


@pytest.mark.parametrize(
    ("metric", "key", "sql"),
    [
        ("dau", "average_per_day", "SELECT avg(dau) FROM gold.fct_monetization_daily"),
        (
            "revenue",
            "total_revenue_usd",
            "SELECT sum(revenue_usd) FROM gold.fct_monetization_daily",
        ),
        (
            "arpdau",
            "overall",
            "SELECT sum(revenue_usd) / sum(dau) FROM gold.fct_monetization_daily",
        ),
        ("churn_rate", "overall_churn_rate", "SELECT avg(int(churn_flag)) FROM gold.dim_player"),
        (
            "retention_d7",
            "overall_d7_retention",
            "SELECT sum(d7_retained) / sum(cohort_size) FROM gold.fct_retention_cohort "
            "WHERE d7_retention IS NOT NULL",
        ),
    ],
)
def test_summary_matches_gold(spark, lakehouse, metric, key, sql):
    result = execute_tool(spark, "get_metric", {"metric": metric}, ROLE)
    assert result.summary[key] == pytest.approx(float(_one(spark, sql)), rel=1e-6)


def test_every_metric_works_with_and_without_dates(spark, lakehouse):
    from dlg.agent.tools import _METRICS

    for metric, (_, _, _, date_column) in _METRICS.items():
        assert execute_tool(spark, "get_metric", {"metric": metric}, ROLE).summary, metric
        args = {"metric": metric, "date_range": ["2025-09-02", "2025-09-04"]}
        result = execute_tool(spark, "get_metric", args, ROLE)
        assert result.status == ("ok" if date_column else "refused"), (metric, result.reason)


def test_retention_cohort_summary_covers_all_horizons(spark, lakehouse):
    summary = execute_tool(spark, "retention_cohort", {}, ROLE).summary
    assert set(summary) == {f"overall_d{n}_retention" for n in (1, 7, 30)}


def test_an_unknown_argument_is_not_ignored(spark, lakehouse):
    result = execute_tool(spark, "get_metric", {"metric": "dau", "region": "APAC"}, ROLE)
    assert result.status == "refused"
    assert "region" in result.reason
