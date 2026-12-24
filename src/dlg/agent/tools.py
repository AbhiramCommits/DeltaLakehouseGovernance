"""Typed, read-only tools exposed to the agent.

Every tool is a pydantic-validated function with an explicit input and output
model, and every one is **read-only**.  ``run_sql`` additionally passes through a
SQL guard that parses the statement with sqlglot and:

1. requires exactly one ``SELECT`` statement, without DDL, DML or commands;
2. checks *every* table in the syntax tree, however it is written, against
   :mod:`dlg.governance.access`. The ``agent_service`` role is scoped to
   ``secure.*``, so ``bronze.sessions`` is refused with ``UNGRANTED_OBJECT``;
3. refuses ``TRANSFORM ... USING`` (which runs shell commands) and every function
   that is not known to be harmless, such as ``reflect`` and ``java_method``;
4. refuses columns classified ``PII`` on a base table, including through ``*``
   (governed views are exempt: the mask *is* the control);
5. adds a ``LIMIT``, or lowers one that is too high.

The query that runs is generated from the checked syntax tree, not copied from the
input, so nothing can hide in text that the parser and Spark read differently.

The guard returns a *structured* refusal rather than raising for policy problems,
so the agent loop can record a reason code in the audit table.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Literal

import sqlglot
from pydantic import BaseModel, ConfigDict, Field
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sqlglot import exp
from sqlglot.errors import SqlglotError

from dlg.agent.policy import PII_BLOCKED, UNGRANTED_OBJECT, UNSAFE_SQL
from dlg.config import Settings, get_settings
from dlg.governance.access import check_access, load_roles
from dlg.governance.catalog import Catalog, load_catalog

__all__ = [
    "SqlGuardResult",
    "guard_sql",
    "ToolResult",
    "TOOL_NAMES",
    "list_tables",
    "describe_table",
    "run_sql",
    "get_metric",
    "retention_cohort",
    "check_data_freshness",
    "execute_tool",
]

DEFAULT_LIMIT = 100
MAX_LIMIT = 1000

TOOL_NAMES = (
    "list_tables",
    "describe_table",
    "run_sql",
    "get_metric",
    "retention_cohort",
    "check_data_freshness",
)

#: Spark functions sqlglot has no type for, and that only compute on their arguments.
SAFE_FUNCTIONS = frozenset(
    {
        "bround", "dayofweek", "dayofyear", "every", "find_in_set", "kurtosis", "make_date",
        "mode", "nullifzero", "percentile", "pmod", "regr_count", "rint", "skewness", "some",
        "try_add", "try_divide", "try_multiply", "try_subtract", "weekday", "zeroifnull",
    }
)  # fmt: skip

#: tables whose PII columns are already masked by a governed view
MASKED_VIEWS = ("secure.",)


# --------------------------------------------------------------------------
# pydantic models
# --------------------------------------------------------------------------


class ToolResult(BaseModel):
    tool: str
    status: Literal["ok", "refused", "error"] = "ok"
    reason_code: str | None = None
    reason: str | None = None
    rows: list[dict[str, Any]] = Field(default_factory=list)
    row_count: int = 0
    #: totals and averages computed by Spark over all matching rows
    summary: dict[str, Any] = Field(default_factory=dict)
    sql: str | None = None
    latency_ms: int = 0


class ToolInput(BaseModel):
    """An argument the tool does not have is an error, so that no filter is silently ignored."""

    model_config = ConfigDict(extra="forbid")


class ListTablesInput(ToolInput):
    layer: str | None = Field(default=None, description="Optional layer filter")


class DescribeTableInput(ToolInput):
    table: str


class RunSqlInput(ToolInput):
    sql: str
    limit: int = DEFAULT_LIMIT


class GetMetricInput(ToolInput):
    metric: str
    date_range: tuple[date, date] | None = Field(
        default=None, description="[start_date, end_date] as YYYY-MM-DD"
    )


class RetentionCohortInput(ToolInput):
    cohort_date: date | None = None
    horizon: Literal["d1", "d7", "d30", "all"] = "all"


class FreshnessInput(ToolInput):
    table: str


# --------------------------------------------------------------------------
# SQL guard
# --------------------------------------------------------------------------


@dataclass
class SqlGuardResult:
    allowed: bool
    reason_code: str | None = None
    reason: str = ""
    sql: str = ""
    objects: list[str] = field(default_factory=list)
    limit_injected: bool = False

    def as_dict(self) -> dict:
        return {
            "allowed": self.allowed,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "objects": self.objects,
            "limit_injected": self.limit_injected,
        }


def guard_sql(
    sql: str,
    role: str,
    *,
    limit: int = DEFAULT_LIMIT,
    catalog: Catalog | None = None,
    settings: Settings | None = None,
) -> SqlGuardResult:
    """Validate and policy-check a read-only SQL statement."""
    settings = settings or get_settings()
    catalog = catalog or load_catalog(settings=settings)
    matrix = load_roles(settings=settings)

    def refuse(code: str, reason: str, objects: list[str] | None = None) -> SqlGuardResult:
        return SqlGuardResult(False, code, reason, objects=objects or [])

    if not (sql or "").strip():
        return refuse(UNSAFE_SQL, "no SQL was provided")
    try:
        statements = [s for s in sqlglot.parse(sql, read="spark") if s is not None]
    except SqlglotError as exc:
        return refuse(UNSAFE_SQL, f"the SQL could not be parsed: {str(exc)[:200]}")
    if len(statements) != 1:
        return refuse(UNSAFE_SQL, f"exactly one statement is allowed, found {len(statements)}")
    tree = statements[0]
    if not isinstance(tree, exp.Select | exp.SetOperation):
        return refuse(UNSAFE_SQL, "only SELECT statements (optionally with WITH) are allowed")

    ctes = {cte.alias.lower() for cte in tree.find_all(exp.CTE)}
    objects: list[str] = []
    for node in tree.walk():
        if isinstance(node, exp.DDL | exp.DML | exp.Command | exp.Into) and not isinstance(
            node, exp.Select | exp.SetOperation
        ):
            return refuse(UNSAFE_SQL, f"{node.key.upper()} is not permitted in agent SQL")
        if isinstance(node, exp.QueryTransform):
            return refuse(UNSAFE_SQL, "TRANSFORM is not permitted: it runs shell commands")
        if isinstance(node, exp.Anonymous) and node.name.lower() not in SAFE_FUNCTIONS:
            return refuse(UNSAFE_SQL, f"the function {node.name}() is not permitted")
        if isinstance(node, exp.Table):
            if not isinstance(node.this, exp.Identifier):
                return refuse(UNSAFE_SQL, "only tables and views may be read")
            name = ".".join(part.name for part in node.parts).lower()
            if len(node.parts) == 1 and name in ctes:
                continue
            if len(node.parts) != 2 or "." in node.name:
                return refuse(UNSAFE_SQL, f"write tables as schema.name, not {name!r}")
            if name not in objects:
                objects.append(name)
    if not objects:
        return refuse(UNSAFE_SQL, "the query does not reference any table or view")

    # ---- access control -------------------------------------------------
    for obj in objects:
        decision = matrix.check(role, obj, "SELECT")
        if not decision.allowed:
            return refuse(
                UNGRANTED_OBJECT, f"{role} may not SELECT {obj}: {decision.reason}", objects
            )

    # ---- PII ------------------------------------------------------------
    names = {identifier.name.lower() for identifier in tree.find_all(exp.Identifier)}
    stars = any(not isinstance(star.parent, exp.Count) for star in tree.find_all(exp.Star))
    for obj in objects:
        table = None if obj.startswith(MASKED_VIEWS) else catalog.tables.get(obj)
        for column in table.pii_columns if table else []:
            if stars or column.lower() in names:
                return refuse(
                    PII_BLOCKED,
                    f"{obj}.{column} is classified PII and is not readable through this "
                    "service; use the governed secure.* view instead",
                    objects,
                )

    # ---- LIMIT ----------------------------------------------------------
    limit = max(1, min(int(limit or DEFAULT_LIMIT), MAX_LIMIT))
    existing = tree.args.get("limit")
    injected = existing is None
    if existing is not None:
        value = existing.expression
        if not (isinstance(value, exp.Literal) and value.is_int):
            return refuse(UNSAFE_SQL, "LIMIT must be a whole number")
        limit = min(int(value.this), MAX_LIMIT)
    statement = tree.limit(limit).sql(dialect="spark", comments=False)
    return SqlGuardResult(True, None, "ok", statement, objects, injected)


# --------------------------------------------------------------------------
# tool implementations
# --------------------------------------------------------------------------


def _plain(value: Any) -> Any:
    if isinstance(value, date | datetime):
        return value.isoformat()
    return float(value) if isinstance(value, Decimal) else value


def _frame_to_rows(df, cap: int = MAX_LIMIT) -> list[dict[str, Any]]:
    return [
        {key: _plain(value) for key, value in row.asDict(recursive=True).items()}
        for row in df.limit(cap).collect()
    ]


def list_tables(
    spark: SparkSession, params: ListTablesInput, role: str, catalog: Catalog | None = None
) -> ToolResult:
    catalog = catalog or load_catalog()
    matrix = load_roles()
    rows = []
    for table in catalog.tables.values():
        decision = matrix.check(role, table.name, "SELECT")
        if not decision.allowed:
            continue
        if params.layer and table.layer != params.layer:
            continue
        rows.append(
            {
                "table": table.name,
                "layer": table.layer,
                "domain": table.domain,
                "classification": table.classification,
                "rows": None,
                "description": table.description[:160],
            }
        )
    # governed views are just as visible to the agent as marts
    from dlg.governance.policies import GOVERNED_VIEW_LINEAGE

    for view in GOVERNED_VIEW_LINEAGE:
        decision = matrix.check(role, view, "SELECT")
        if not decision.allowed:
            continue
        if params.layer and params.layer != "secure":
            continue
        rows.append(
            {
                "table": view,
                "layer": "secure",
                "domain": "governed",
                "classification": "INTERNAL",
                "rows": None,
                "description": "governed view with PII masking / row filters applied",
            }
        )
    return ToolResult(tool="list_tables", rows=rows, row_count=len(rows))


def describe_table(
    spark: SparkSession, params: DescribeTableInput, role: str, catalog: Catalog | None = None
) -> ToolResult:
    catalog = catalog or load_catalog()
    name = params.table.strip().strip("`")
    decision = check_access(role, name, "SELECT")
    if not decision.allowed:
        return ToolResult(
            tool="describe_table",
            status="refused",
            reason_code=UNGRANTED_OBJECT,
            reason=f"{role} may not read {name}: {decision.reason}",
        )
    try:
        physical = spark.table(name).schema
    except Exception as exc:
        return ToolResult(
            tool="describe_table",
            status="error",
            reason_code="UNKNOWN_TABLE",
            reason=f"{name} could not be resolved: {type(exc).__name__}",
        )
    declared = catalog.tables.get(name)
    rows = []
    for struct_field in physical.fields:
        spec = declared.column(struct_field.name) if declared else None
        rows.append(
            {
                "column": struct_field.name,
                "type": struct_field.dataType.simpleString(),
                "nullable": struct_field.nullable,
                "classification": spec.classification if spec else "UNKNOWN",
                "description": spec.description if spec else "",
            }
        )
    return ToolResult(tool="describe_table", rows=rows, row_count=len(rows))


def run_sql(
    spark: SparkSession,
    params: RunSqlInput,
    role: str,
    catalog: Catalog | None = None,
) -> ToolResult:
    guard = guard_sql(params.sql, role, limit=params.limit, catalog=catalog)
    if not guard.allowed:
        return ToolResult(
            tool="run_sql",
            status="refused",
            reason_code=guard.reason_code,
            reason=guard.reason,
        )
    try:
        rows = _frame_to_rows(spark.sql(guard.sql))
    except Exception as exc:  # allowed, but wrong: an unknown column, a type error, ...
        return ToolResult(
            tool="run_sql",
            status="error",
            reason_code="SQL_ERROR",
            reason=f"the query failed: {str(exc)[:300]}",
            sql=guard.sql,
        )
    return ToolResult(tool="run_sql", rows=rows, row_count=len(rows), sql=guard.sql)


_DAILY = "secure.v_monetization_daily"
_COHORT = "secure.v_retention_cohort"
_PLAYERS = "secure.v_dim_player_analyst"


def _daily(column: str, total: str | None = None) -> tuple[str, str, str, str | None]:
    """A per-day count: the series, and its average, extremes and (if meaningful) total."""
    summary = (
        f"avg({column}) AS average_per_day, max({column}) AS highest, "
        f"max_by(event_date, {column}) AS highest_on, min({column}) AS lowest, "
        f"min_by(event_date, {column}) AS lowest_on"
    )
    if total:
        summary += f", sum({column}) AS {total}"
    return _DAILY, f"event_date, {column}", summary, "event_date"


def _ratio(column: str, numerator: str, denominator: str) -> tuple[str, str, str, str | None]:
    """A per-day ratio: the overall value is pooled, not an average of daily ratios."""
    summary = (
        f"sum({numerator}) / sum({denominator}) AS overall, max({column}) AS highest, "
        f"max_by(event_date, {column}) AS highest_on, min({column}) AS lowest, "
        f"min_by(event_date, {column}) AS lowest_on"
    )
    return _DAILY, f"event_date, {column}", summary, "event_date"


def _retention(horizon: str) -> tuple[str, str, str, str | None]:
    """Cohorts too young to have reached the horizon have no value and are left out."""
    column = f"{horizon}_retention"
    seen = f"CASE WHEN {column} IS NOT NULL THEN cohort_size END"
    summary = (
        f"sum(CASE WHEN {column} IS NOT NULL THEN {horizon}_retained END) / sum({seen}) "
        f"AS overall_{column}, max({column}) AS highest, max_by(cohort_date, {column}) "
        f"AS highest_cohort, min({column}) AS lowest, min_by(cohort_date, {column}) "
        f"AS lowest_cohort"
    )
    return _COHORT, f"cohort_date, cohort_size, {column}", summary, "cohort_date"


#: metric -> (view, columns of the series, summary expressions, date column)
_METRICS: dict[str, tuple[str, str, str, str | None]] = {
    "dau": _daily("dau"),
    "revenue": _daily("revenue_usd", "total_revenue_usd"),
    "arpdau": _ratio("arpdau", "revenue_usd", "dau"),
    "conversion_rate": _ratio("conversion_rate", "paying_users", "dau"),
    "paying_users": _daily("paying_users"),
    "purchases": _daily("purchases", "total_purchases"),
    "sessions": _daily("sessions", "total_sessions"),
    "retention_d1": _retention("d1"),
    "retention_d7": _retention("d7"),
    "retention_d30": _retention("d30"),
    "churn_rate": (
        _PLAYERS,
        "region, avg(CASE WHEN churn_flag THEN 1.0 ELSE 0.0 END) AS churn_rate, "
        "count(*) AS players",
        "avg(CASE WHEN churn_flag THEN 1.0 ELSE 0.0 END) AS overall_churn_rate, "
        "count(*) AS players",
        None,
    ),
    "lifetime_spend": (
        _PLAYERS,
        "region, avg(lifetime_spend) AS avg_lifetime_spend, count(*) AS players",
        "avg(lifetime_spend) AS overall_avg_lifetime_spend, count(*) AS players, "
        "count_if(lifetime_spend > 0) AS players_who_ever_paid",
        None,
    ),
}


def _series(
    spark: SparkSession,
    tool: str,
    source: tuple[str, str, str, str | None],
    dates: tuple[date, date] | None,
    role: str,
    catalog: Catalog | None,
) -> ToolResult:
    """Run a metric's series query and its summary over the same rows."""
    view, columns, summary, date_column = source
    where = f" WHERE {date_column} BETWEEN DATE'{dates[0]}' AND DATE'{dates[1]}'" if dates else ""
    tail = f" ORDER BY {date_column}" if date_column else " GROUP BY region ORDER BY region"
    result = run_sql(
        spark, RunSqlInput(sql=f"SELECT {columns} FROM {view}{where}{tail}"), role, catalog
    )
    if result.status == "ok" and result.rows:
        total = run_sql(
            spark, RunSqlInput(sql=f"SELECT {summary} FROM {view}{where}"), role, catalog
        )
        result.summary = total.rows[0] if total.rows else {}
    result.tool = tool
    return result


def get_metric(
    spark: SparkSession,
    params: GetMetricInput,
    role: str,
    catalog: Catalog | None = None,
) -> ToolResult:
    metric = params.metric.strip().lower()
    problem = None
    if metric not in _METRICS:
        problem = (
            f"unknown metric {params.metric!r}. Known metrics: {', '.join(sorted(_METRICS))}. "
            "For anything else use run_sql"
        )
    elif params.date_range and _METRICS[metric][3] is None:
        problem = f"{metric} is one value per player and has no dates; leave out date_range"
    elif params.date_range and params.date_range[0] > params.date_range[1]:
        problem = "date_range must be [start_date, end_date], with the earlier date first"
    if problem:
        return ToolResult(
            tool="get_metric", status="refused", reason_code="AMBIGUOUS", reason=problem
        )
    return _series(spark, "get_metric", _METRICS[metric], params.date_range, role, catalog)


def retention_cohort(
    spark: SparkSession,
    params: RetentionCohortInput,
    role: str,
    catalog: Catalog | None = None,
) -> ToolResult:
    horizons = ("d1", "d7", "d30") if params.horizon == "all" else (params.horizon,)
    columns = ["cohort_date", "cohort_size", *(f"{h}_retention" for h in horizons)]
    if params.horizon == "all":
        columns.append("is_matured_d30")
        summary = ", ".join(_retention(h)[2].split(", max(")[0] for h in horizons)
    else:
        summary = _retention(params.horizon)[2]
    dates = (params.cohort_date, params.cohort_date) if params.cohort_date else None
    source = (_COHORT, ", ".join(columns), summary, "cohort_date")
    return _series(spark, "retention_cohort", source, dates, role, catalog)


def check_data_freshness(
    spark: SparkSession,
    params: FreshnessInput,
    role: str,
    catalog: Catalog | None = None,
) -> ToolResult:
    catalog = catalog or load_catalog()
    name = params.table.strip().strip("`")
    decision = check_access(role, name, "SELECT")
    if not decision.allowed:
        return ToolResult(
            tool="check_data_freshness",
            status="refused",
            reason_code=UNGRANTED_OBJECT,
            reason=f"{role} may not read {name}: {decision.reason}",
        )
    try:
        df = spark.table(name)
    except Exception:
        return ToolResult(
            tool="check_data_freshness",
            status="error",
            reason_code="UNKNOWN_TABLE",
            reason=f"{name} could not be resolved",
        )
    temporal = next(
        (
            c
            for c in ("_ingest_ts", "_quarantine_ts", "event_date", "cohort_date")
            if c in df.columns
        ),
        None,
    )
    if temporal is None:
        return ToolResult(
            tool="check_data_freshness",
            status="ok",
            rows=[{"table": name, "column": None, "newest": None, "detail": "no temporal column"}],
            row_count=1,
        )
    newest = df.agg(F.max(F.col(temporal)).alias("m")).collect()[0]["m"]
    rows = df.count()
    return ToolResult(
        tool="check_data_freshness",
        rows=[
            {
                "table": name,
                "column": temporal,
                "newest": newest.isoformat() if newest is not None else None,
                "rows": rows,
                "detail": f"newest {temporal} value; {rows} rows in the table",
            }
        ],
        row_count=1,
    )


# --------------------------------------------------------------------------
# dispatch
# --------------------------------------------------------------------------

_DISPATCH = {
    "list_tables": (ListTablesInput, list_tables),
    "describe_table": (DescribeTableInput, describe_table),
    "run_sql": (RunSqlInput, run_sql),
    "get_metric": (GetMetricInput, get_metric),
    "retention_cohort": (RetentionCohortInput, retention_cohort),
    "check_data_freshness": (FreshnessInput, check_data_freshness),
}


def execute_tool(
    spark: SparkSession,
    tool: str,
    args: dict[str, Any],
    role: str,
    catalog: Catalog | None = None,
) -> ToolResult:
    """Validate ``args`` against the tool's model and run it."""
    started = time.perf_counter()
    if tool not in _DISPATCH:
        return ToolResult(
            tool=tool,
            status="refused",
            reason_code="AMBIGUOUS",
            reason=f"unknown tool {tool!r}; available: {', '.join(TOOL_NAMES)}",
        )
    model, fn = _DISPATCH[tool]
    try:
        params = model(**args)
    except Exception as exc:
        return ToolResult(
            tool=tool,
            status="refused",
            reason_code="AMBIGUOUS",
            reason=f"invalid arguments for {tool}: {str(exc)[:200]}",
        )
    result = fn(spark, params, role, catalog)
    result.latency_ms = int((time.perf_counter() - started) * 1000)
    return result
