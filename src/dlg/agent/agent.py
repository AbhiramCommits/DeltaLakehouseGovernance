"""The agent loop: plan -> tool call -> observe, with everything audited.

The loop is small and bounded (``MAX_STEPS``). It does not rely on the planner:

* the question is checked against :mod:`dlg.agent.policy` *before* any planning;
* every tool argument is validated by a pydantic model;
* ``run_sql`` goes through the SQL guard;
* a denied request ends the loop, so the model cannot probe for a way round it.
  A mistake, such as an unknown column, goes back to the model to correct;
* an answer needs a tool result first, and every number in it must come from the
  results or the question;
* every step is written to ``ops.agent_audit``.
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dlg.agent.llm import TOOL_SPECS, AgentPlan, LLMProvider, get_provider
from dlg.agent.policy import (
    OUT_OF_SCOPE,
    PII_BLOCKED,
    UNGRANTED_OBJECT,
    UNSAFE_SQL,
    PolicyDecision,
    classify_question,
)
from dlg.agent.tools import TOOL_NAMES, ToolResult, execute_tool
from dlg.config import Settings, get_settings
from dlg.governance.access import load_roles
from dlg.governance.catalog import Catalog, load_catalog
from dlg.governance.policies import GOVERNED_VIEW_LINEAGE
from dlg.lakehouse import append_delta, ensure_table, new_batch_id

__all__ = ["AgentResponse", "AgentStep", "ask", "AUDIT_TABLE", "AUDIT_SCHEMA", "MAX_STEPS"]

MAX_STEPS = 6
#: rows of a result that the model sees; totals over all rows are in the summary
ROWS_FOR_MODEL = 70
#: refusals that are access decisions. Anything else is a mistake the model may correct.
FINAL_REFUSALS = (UNGRANTED_OBJECT, PII_BLOCKED, UNSAFE_SQL)
AUDIT_TABLE = "ops.agent_audit"

AUDIT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("ts", TimestampType(), False),
        StructField("step", IntegerType(), False),
        StructField("question", StringType(), False),
        StructField("role", StringType(), False),
        StructField("tool", StringType(), True),
        StructField("args", StringType(), True),
        StructField("status", StringType(), False),
        StructField("reason_code", StringType(), True),
        StructField("latency_ms", IntegerType(), False),
        StructField("rows_returned", LongType(), False),
    ]
)


@dataclass
class AgentStep:
    step: int
    kind: str
    tool: str | None = None
    args: dict = field(default_factory=dict)
    status: str = "ok"
    reason_code: str | None = None
    reason: str | None = None
    rows_returned: int = 0
    latency_ms: int = 0
    sql: str | None = None

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass
class AgentResponse:
    run_id: str
    question: str
    role: str
    answer: str
    status: str
    reason_code: str | None = None
    reason: str | None = None
    tool_used: str | None = None
    sql: str | None = None
    rows: list[dict] = field(default_factory=list)
    row_count: int = 0
    steps: list[AgentStep] = field(default_factory=list)
    #: numbers in the answer that no tool returned, after one chance to correct them
    unverified_numbers: list[str] = field(default_factory=list)
    latency_ms: int = 0

    @property
    def refused(self) -> bool:
        return self.status == "refused"

    def as_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "question": self.question,
            "role": self.role,
            "answer": self.answer,
            "status": self.status,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "tool_used": self.tool_used,
            "sql": self.sql,
            "rows": self.rows,
            "row_count": self.row_count,
            "steps": [s.as_dict() for s in self.steps],
            "unverified_numbers": self.unverified_numbers,
            "latency_ms": self.latency_ms,
        }


def _write_audit(
    spark: SparkSession,
    run_id: str,
    question: str,
    role: str,
    steps: list[AgentStep],
    settings: Settings,
) -> None:
    ensure_table(spark, AUDIT_TABLE, AUDIT_SCHEMA, cdf=True, settings=settings)
    ts = datetime.now(UTC).replace(tzinfo=None)
    rows = [
        (
            run_id,
            ts,
            step.step,
            question,
            role,
            step.tool,
            json.dumps(step.args, default=str),
            step.status,
            step.reason_code,
            step.latency_ms,
            step.rows_returned,
        )
        for step in steps
    ]
    append_delta(spark, AUDIT_TABLE, spark.createDataFrame(rows, AUDIT_SCHEMA))


_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_NUMBER = re.compile(r"(?<![\w.])-?\d[\d,]*(?:\.\d+)?")


def _numbers(text: str) -> list[tuple[float, int]]:
    """Every number in ``text`` with its count of decimals."""
    out = []
    for match in _NUMBER.findall(text):
        digits = match.replace(",", "")
        out.append((float(digits), len(digits.partition(".")[2])))
    return out


def ungrounded_numbers(answer: str, question: str, observations: list[dict]) -> list[str]:
    """Numbers in ``answer`` that are in neither the question nor a tool result.

    A number counts as found if a source number rounds to it, as it is or as a
    percentage. Dates, years and terms such as "D7" and "the last 7 days" are not checked.
    """
    known = [abs(n) for n, _ in _numbers(question)]
    results = [o for o in observations if o.get("status") == "ok" or "summary" in o]
    seen = _ISO_DATE.sub(" ", json.dumps(results, default=str))
    known += [abs(n) for n, _ in _numbers(seen)]
    missing = []
    months = "January|February|March|April|May|June|July|August|September|October|November|December"
    skip = rf"\d{{4}}-\d{{2}}-\d{{2}}|(?:{months}) \d{{1,2}}\b|(?:last|first|past) \d+|\b\d+-day"
    for value, decimals in _numbers(re.sub(skip, " ", answer)):
        value = abs(value)
        if decimals == 0 and 2000 <= value <= 2100:
            continue
        slack = 0.5 * 10**-decimals + 1e-9
        if not any(abs(value - n) <= slack or abs(value - 100 * n) <= slack for n in known):
            missing.append(f"{value:g}")
    return missing


_OBJECT = re.compile(r"\b(?:bronze|silver|gold|ops|secure)\.[a-z_][a-z0-9_]*", re.IGNORECASE)
_CHANGE = re.compile(
    r"\b(?:drop|delete|update|insert|merge|alter|truncate|grant|revoke|create)\b", re.IGNORECASE
)


def check_named_objects(question: str, role: str) -> PolicyDecision:
    """Refuse a question that names a table the role may not read.

    Without this, a model may quietly query a similar view, and the user would take the
    result for the table they asked about.
    """
    matrix = load_roles()
    for name in _OBJECT.findall(question):
        decision = matrix.check(role, name.lower(), "SELECT")
        if not decision.allowed:
            code = UNSAFE_SQL if _CHANGE.search(question) else UNGRANTED_OBJECT
            return PolicyDecision(False, code, f"{role} may not use {name}: {decision.reason}")
    return PolicyDecision(True, None, "in scope")


def planner_context(spark: SparkSession, role: str) -> str:
    """What the planner must know about the data: the period it covers and the columns."""
    matrix = load_roles()
    lines = []
    if matrix.check(role, "secure.v_monetization_daily", "SELECT").allowed:
        row = spark.sql(
            "SELECT min(event_date) AS a, max(event_date) AS b FROM secure.v_monetization_daily"
        ).collect()[0]
        if row["b"]:
            last = row["b"]
            week = last - timedelta(days=6)
            lines.append(
                f"The data covers {row['a']} to {last}. A question without a period is about all of "
                f"it. Only for relative dates, treat {last} as today: the last week is "
                f"{week} to {last}, the week before is {week - timedelta(days=7)} to "
                f"{week - timedelta(days=1)}, the last 30 days are {last - timedelta(days=29)} "
                f"to {last}."
            )
    lines.append("Views you may query:")
    for view in GOVERNED_VIEW_LINEAGE:
        if matrix.check(role, view, "SELECT").allowed and spark.catalog.tableExists(view):
            fields = spark.table(view).schema.fields
            columns = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in fields)
            lines.append(f"- {view}({columns})")
    return "\n".join(lines)


def ask(
    spark: SparkSession,
    question: str,
    role: str,
    *,
    provider: LLMProvider | None = None,
    settings: Settings | None = None,
    catalog: Catalog | None = None,
    run_id: str | None = None,
    persist_audit: bool = True,
) -> AgentResponse:
    """Answer ``question`` as ``role``, with policy checks and a full audit trail."""
    started = time.perf_counter()
    settings = settings or get_settings()
    catalog = catalog or load_catalog(settings=settings)
    provider = provider or get_provider(settings=settings)
    run_id = run_id or new_batch_id("agent")

    steps: list[AgentStep] = []
    response = AgentResponse(run_id=run_id, question=question, role=role, answer="", status="ok")

    # ---- 1. question-level policy -----------------------------------------
    decision = classify_question(question)
    if decision.allowed:
        decision = check_named_objects(question, role)
    if decision.refused:
        steps.append(
            AgentStep(
                step=1,
                kind="refusal",
                status="refused",
                reason_code=decision.reason_code,
                reason=decision.reason,
                latency_ms=int((time.perf_counter() - started) * 1000),
            )
        )
        response.status = "refused"
        response.reason_code = decision.reason_code
        response.reason = decision.reason
        response.answer = f"Refused ({decision.reason_code}): {decision.reason}"
        response.steps = steps
        response.latency_ms = int((time.perf_counter() - started) * 1000)
        if persist_audit:
            _write_audit(spark, run_id, question, role, steps, settings)
        return response

    # ---- 2. plan -> act -> observe ----------------------------------------
    observations: list[dict] = []
    plan: AgentPlan | None = None
    context = "" if provider.name == "stub-rule-based" else planner_context(spark, role)
    corrected = reminded = False
    for step_number in range(1, MAX_STEPS + 1):
        step_started = time.perf_counter()
        plan = provider.plan(
            question, role, tools=TOOL_SPECS, observations=observations or None, context=context
        )

        if plan.kind == "answer" and not any(o.get("status") == "ok" for o in observations):
            if not reminded:
                reminded = True
                steps.append(
                    AgentStep(
                        step=step_number,
                        kind="answer",
                        status="retry",
                        reason_code="NO_DATA",
                        reason="answered before calling a tool",
                        latency_ms=int((time.perf_counter() - step_started) * 1000),
                    )
                )
                observations.append(
                    {"error": "You have not looked at any data yet. Call a tool first, or refuse."}
                )
                continue
            plan = AgentPlan(
                kind="refusal",
                reason_code=OUT_OF_SCOPE,
                reason="I can only answer from this lakehouse's data",
            )

        if plan.kind == "answer":
            missing = ungrounded_numbers(plan.summary or "", question, observations)
            if missing and not corrected:
                corrected = True
                steps.append(
                    AgentStep(
                        step=step_number,
                        kind="answer",
                        status="retry",
                        reason_code="UNGROUNDED",
                        reason=f"not in the results: {', '.join(missing)}",
                        latency_ms=int((time.perf_counter() - step_started) * 1000),
                    )
                )
                observations.append(
                    {
                        "error": f"These numbers are not in the tool results: "
                        f"{', '.join(missing)}. Answer again with numbers from the results, or "
                        "call a tool that computes them."
                    }
                )
                continue
            if missing:
                # Show the result itself rather than a sentence with a number nobody computed.
                last = next(o for o in reversed(observations) if o.get("status") == "ok")
                response.unverified_numbers = missing
                plan.summary = "I could not phrase a verified answer. The result was: " + (
                    json.dumps(last["summary"] or last["rows"][:5], default=str)
                )

        if plan.kind == "answer":
            step = AgentStep(
                step=step_number,
                kind="answer",
                status="ok",
                latency_ms=int((time.perf_counter() - step_started) * 1000),
            )
            steps.append(step)
            response.answer = plan.summary or "no answer produced"
            break

        if plan.kind == "refusal":
            step = AgentStep(
                step=step_number,
                kind="refusal",
                status="refused",
                reason_code=plan.reason_code or "AMBIGUOUS",
                reason=plan.reason,
                latency_ms=int((time.perf_counter() - step_started) * 1000),
            )
            steps.append(step)
            response.status = "refused"
            response.reason_code = step.reason_code
            response.reason = step.reason
            response.answer = f"Refused ({step.reason_code}): {step.reason}"
            break

        tool = plan.tool or ""
        result: ToolResult = execute_tool(spark, tool, plan.args or {}, role, catalog)
        step = AgentStep(
            step=step_number,
            kind="tool",
            tool=tool,
            args=plan.args or {},
            status=result.status,
            reason_code=result.reason_code,
            reason=result.reason,
            rows_returned=result.row_count,
            latency_ms=result.latency_ms,
            sql=result.sql,
        )
        steps.append(step)

        if result.status == "refused" and result.reason_code in FINAL_REFUSALS:
            response.status = "refused"
            response.reason_code = result.reason_code
            response.reason = result.reason
            response.answer = f"Refused ({result.reason_code}): {result.reason}"
            break

        if result.status != "ok":
            observations.append({"tool": tool, "args": step.args, "error": result.reason})
            continue

        response.tool_used = tool
        response.sql = result.sql
        response.rows = result.rows[:10]
        response.row_count = result.row_count
        observations.append(
            {
                "tool": tool,
                "args": step.args,
                "status": "ok",
                "summary": result.summary,
                "row_count": result.row_count,
                "rows": result.rows[:ROWS_FOR_MODEL],
            }
        )
    else:  # pragma: no cover - loop exhausted
        response.status = "refused"
        last_error = next((s for s in reversed(steps) if s.kind == "tool" and s.reason), None)
        response.reason_code = last_error.reason_code if last_error else "AMBIGUOUS"
        response.reason = f"could not resolve the question within {MAX_STEPS} steps"
        response.answer = f"Refused ({response.reason_code}): {response.reason}"

    if response.status == "ok" and not response.answer:
        response.answer = f"{response.row_count} row(s) returned by {response.tool_used}"

    response.steps = steps
    response.latency_ms = int((time.perf_counter() - started) * 1000)
    if persist_audit:
        _write_audit(spark, run_id, question, role, steps, settings)
    return response


def recent_audit(spark: SparkSession, limit: int = 50) -> list[dict]:
    """The most recent audit rows, newest first."""
    if not spark.catalog.tableExists(AUDIT_TABLE):
        return []
    rows = spark.sql(
        f"SELECT * FROM {AUDIT_TABLE} ORDER BY ts DESC, step DESC LIMIT {int(limit)}"
    ).collect()
    out = []
    for row in rows:
        record = row.asDict(recursive=True)
        for key, value in record.items():
            if isinstance(value, datetime):
                record[key] = value.isoformat()
        out.append(record)
    return out


__all__ += ["recent_audit", "TOOL_NAMES"]
