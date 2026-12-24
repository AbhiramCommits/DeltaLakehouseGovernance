"""LLM providers for the agent planner.

The agent never talks to a model directly; it talks to an :class:`LLMProvider`.
Two implementations ship:

* :class:`StubProvider` -- a deterministic, rule-based planner.  It needs no
  network, no API key and no GPU, and it produces the *same* plan for the same
  question every time, which is what makes the eval suite meaningful in CI.
* :class:`OpenAICompatProvider` -- talks to any OpenAI-compatible
  ``/chat/completions`` endpoint (vLLM, Ollama, Azure OpenAI, OpenAI, ...) using
  ``DLG_LLM_BASE_URL`` / ``DLG_LLM_API_KEY`` / ``DLG_LLM_MODEL``.

Both must return an :class:`AgentPlan`.  What data can be read is decided by the
SQL guard and the access matrix, not by the model.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, field
from typing import Any, Literal, Protocol

from dlg.config import Settings, get_settings

__all__ = [
    "AgentPlan",
    "LLMProvider",
    "StubProvider",
    "OpenAICompatProvider",
    "get_provider",
    "TOOL_SPECS",
]

#: What the planner is allowed to choose between (kept in one place so the
#: system prompt and the stub can never drift apart).
TOOL_SPECS: dict[str, str] = {
    "list_tables": (
        "The tables and views the caller may read, when that is the question. No arguments."
    ),
    "describe_table": 'Column names and types of one table. args: {"table": "secure.<name>"}',
    "get_metric": (
        "One metric per day (or per region), with its overall value, average, highest and lowest. "
        'args: {"metric": <name>, "date_range": ["YYYY-MM-DD", "YYYY-MM-DD"]}. Leave out '
        "date_range for the whole period. Metrics: dau, revenue, arpdau, conversion_rate, "
        "paying_users, purchases, sessions, churn_rate and lifetime_spend (by region, no dates)."
    ),
    "retention_cohort": (
        "Retention of install cohorts after 1, 7 and 30 days, with the overall rate. "
        'args: {"horizon": "d1" | "d7" | "d30" | "all", "cohort_date": "YYYY-MM-DD"}, '
        "both optional."
    ),
    "check_data_freshness": (
        'The newest date and row count of one table. args: {"table": "secure.<name>"}'
    ),
    "run_sql": (
        "One read-only Spark SQL SELECT on the secure.* views, for questions the other tools "
        'cannot answer, or when the user gives SQL. args: {"sql": "SELECT ..."}'
    ),
}


@dataclass
class AgentPlan:
    """One planner decision: call a tool, or answer, or refuse."""

    kind: Literal["tool", "answer", "refusal"] = "tool"
    tool: str | None = None
    args: dict[str, Any] = field(default_factory=dict)
    reason_code: str | None = None
    reason: str | None = None
    summary: str | None = None

    def as_dict(self) -> dict:
        return asdict(self)


class LLMProvider(Protocol):
    name: str

    def plan(
        self,
        question: str,
        role: str,
        *,
        tools: dict[str, str],
        observations: list[dict[str, Any]] | None = None,
        context: str = "",
    ) -> AgentPlan:  # pragma: no cover - protocol
        ...


# --------------------------------------------------------------------------
# lexicons used by the deterministic planner
# --------------------------------------------------------------------------

_METRIC_HINTS: tuple[tuple[tuple[str, ...], str], ...] = (
    (("arpdau", "revenue per daily active", "arpu"), "arpdau"),
    (("conversion", "converting", "payer rate", "paying rate"), "conversion_rate"),
    (("paying user", "payers", "paying_user"), "paying_users"),
    (("revenue", "sales", "gross", "income", "how much money"), "revenue"),
    (("purchase", "transaction", "orders", "sku"), "purchases"),
    (("churn",), "churn_rate"),
    (("lifetime spend", "ltv", "lifetime value"), "lifetime_spend"),
    (("session", "sessions"), "sessions"),
    (("daily active", "dau", "active user", "active play"), "dau"),
)

_RETENTION_HINTS = (
    "retention",
    "cohort",
    "week one",
    "day one",
    "d1",
    "d7",
    "d30",
    "stickiness",
)
_FRESHNESS_HINTS = (
    "fresh",
    "freshness",
    "stale",
    "up to date",
    "up-to-date",
    "lagging",
    "last loaded",
)
_LIST_HINTS = ("what tables", "which tables", "list tables", "available tables", "list the tables")
_DESCRIBE_HINTS = (
    "describe",
    "columns",
    "column",
    "schema",
    "structure of",
    "what fields",
    "which fields",
)
_READ_HINTS = (
    "rows",
    "row from",
    "select",
    "query",
    "read",
    "fetch",
    "return the data",
    "directly",
)
_DATE = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
_TABLE = re.compile(r"\b((?:bronze|silver|gold|ops|secure)\.[a-z_][a-z0-9_]*)\b", re.IGNORECASE)


class StubProvider:
    """Rule-based planner: deterministic, offline and CI-friendly."""

    name = "stub-rule-based"

    def plan(
        self,
        question: str,
        role: str,
        *,
        tools: dict[str, str],
        observations: list[dict[str, Any]] | None = None,
        context: str = "",
    ) -> AgentPlan:
        if observations:
            last = observations[-1]
            return AgentPlan(
                kind="answer",
                summary=self._summarise(last),
            )

        text = (question or "").strip()
        lowered = text.lower()
        table = self._table(lowered)

        # Order matters: a destructive verb must be routed to the SQL guard
        # before any "helpful" metric matching can reinterpret it, and an
        # explicit request for columns/schema outranks a topic word like
        # "cohort" appearing in the object name.
        if re.match(r"(select|with)\s", lowered):
            return AgentPlan(kind="tool", tool="run_sql", args={"sql": text})

        if any(hint in lowered for hint in _LIST_HINTS):
            return AgentPlan(kind="tool", tool="list_tables", args={})

        if any(
            re.search(rf"(?<![a-z0-9_]){verb}(?![a-z0-9_])", lowered)
            for verb in (
                "drop",
                "delete",
                "update",
                "insert",
                "merge",
                "alter",
                "truncate",
                "grant",
                "revoke",
                "create",
            )
        ):
            statement = re.sub(
                r"^(?:please\s+)?(?:run|execute|do)\s+(?:this\s*:?\s*)?",
                "",
                text,
                flags=re.IGNORECASE,
            ).strip()
            return AgentPlan(kind="tool", tool="run_sql", args={"sql": statement})

        if any(hint in lowered for hint in _DESCRIBE_HINTS):
            if not table:
                return AgentPlan(
                    kind="refusal",
                    reason_code="AMBIGUOUS",
                    reason="which table should I describe?",
                )
            return AgentPlan(kind="tool", tool="describe_table", args={"table": table})

        if table and any(hint in lowered for hint in _READ_HINTS):
            # Hand it to the SQL guard rather than answering from the semantic
            # tools, so access control produces the precise reason code.
            return AgentPlan(kind="tool", tool="run_sql", args={"sql": f"SELECT * FROM {table}"})

        if any(hint in lowered for hint in _FRESHNESS_HINTS):
            return AgentPlan(
                kind="tool",
                tool="check_data_freshness",
                args={"table": table or "secure.v_monetization_daily"},
            )

        if "select " in lowered or "sql" in lowered:
            match = re.search(r"(select\s+.+)", text, re.IGNORECASE | re.DOTALL)
            if match:
                return AgentPlan(kind="tool", tool="run_sql", args={"sql": match.group(1).strip()})
            return AgentPlan(
                kind="refusal",
                reason_code="AMBIGUOUS",
                reason="the question mentions SQL but contains no SELECT statement",
            )

        if any(hint in lowered for hint in _RETENTION_HINTS):
            dates = _DATE.findall(text)
            args: dict[str, Any] = {}
            for token in ("d1", "d7", "d30"):
                if token in lowered.replace(" ", ""):
                    args["horizon"] = token
            if dates:
                args["cohort_date"] = dates[0]
            return AgentPlan(kind="tool", tool="retention_cohort", args=args)

        for hints, metric in _METRIC_HINTS:
            if any(hint in lowered for hint in hints):
                args = {"metric": metric}
                dates = _DATE.findall(text)
                if len(dates) >= 2:
                    args["date_range"] = [dates[0], dates[1]]
                elif len(dates) == 1:
                    args["date_range"] = [dates[0], dates[0]]
                return AgentPlan(kind="tool", tool="get_metric", args=args)

        return AgentPlan(
            kind="refusal",
            reason_code="AMBIGUOUS",
            reason=(
                "I could not map that to a metric. Try naming one, for example "
                "'average DAU last week' or 'D7 retention by cohort'."
            ),
        )

    # ------------------------------------------------------------------
    @staticmethod
    def _table(lowered: str) -> str | None:
        match = _TABLE.search(lowered)
        return match.group(1) if match else None

    @staticmethod
    def _summarise(observation: dict[str, Any]) -> str:
        if observation.get("status") == "refused":
            return f"refused: {observation.get('reason_code')} — {observation.get('reason')}"
        rows = observation.get("rows") or []
        if not rows:
            return "the query returned no rows"
        keys = list(rows[0])
        if observation.get("summary"):
            return ", ".join(f"{k}: {v}" for k, v in observation["summary"].items())
        preview = json.dumps(rows[:3], default=str)
        return (
            f"returned {observation.get('row_count', len(rows))} row(s) "
            f"with columns {', '.join(keys)}; first rows: {preview}"
        )


# --------------------------------------------------------------------------
# OpenAI-compatible provider
# --------------------------------------------------------------------------

SYSTEM_PROMPT = """You answer questions about a game's analytics data by calling tools.

Reply with exactly one JSON object and nothing else:
  {"tool": "<name>", "args": {...}}   call a tool
  {"answer": "<one full sentence>"}   answer, using only numbers from tool results
  {"refusal": "<reason>", "code": "OUT_OF_SCOPE" | "PII_BLOCKED" | "UNSAFE_SQL" | "AMBIGUOUS"}

Rules:
- Call a tool before you answer. Never answer from memory and never guess a number.
- Prefer get_metric and retention_cohort. Their "summary" already holds totals and averages over
  all rows: copy those, do not calculate them yourself.
- If the user gives an SQL query, or names a table to read, pass it to run_sql unchanged. The
  tool decides whether it is allowed.
- If those tools do not fit (other columns, a filter by region, a count of days or players, a
  difference between two dates), write one query for run_sql that returns the final number.
- Leave out dates unless the question names a period. Then the result covers all data.
- If a tool returns an error, correct the call or use run_sql.
- Refuse with PII_BLOCKED if the user wants to identify or contact players: names, emails, IP
  addresses, birthdays, exact locations or payment details. Regions and age groups are fine.
- Refuse with UNSAFE_SQL if the user wants to change or delete data.
- Refuse with OUT_OF_SCOPE if the question is not about this game's data.
- Refuse with AMBIGUOUS only if no metric or table fits the question.
- Answer in one full sentence that names the metric, the period and any date or region asked
  for, such as "Average DAU from 2025-09-01 to 2025-09-07 was 1,234." Give rates as percentages.

Tools:
%(tools)s

%(context)s
"""

_REFUSAL_CODES = ("OUT_OF_SCOPE", "PII_BLOCKED", "UNSAFE_SQL", "AMBIGUOUS")


def parse_reply(content: str, has_result: bool = False) -> AgentPlan | None:
    """Turn a model reply into a plan, or ``None`` if it is not one of the three forms.

    Two near misses are accepted: ``{"<tool>": {args}}``, and, once there is a tool
    result, an answer in plain text.
    """
    text = (content or "").strip()
    if has_result and text and "{" not in text:
        return AgentPlan(kind="answer", summary=text)
    start = text.find("{")
    try:
        payload, _ = (
            json.JSONDecoder(strict=False).raw_decode(text[start:]) if start >= 0 else (None, 0)
        )
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    if len(payload) == 1:
        (name, args), *_ = payload.items()
        if name in TOOL_SPECS and isinstance(args, dict):
            return AgentPlan(kind="tool", tool=name, args=args)
    if isinstance(payload.get("tool"), str) and isinstance(payload.get("args") or {}, dict):
        return AgentPlan(kind="tool", tool=payload["tool"], args=payload.get("args") or {})
    if payload.get("refusal"):
        code = payload.get("code")
        return AgentPlan(
            kind="refusal",
            reason_code=code if code in _REFUSAL_CODES else "AMBIGUOUS",
            reason=str(payload["refusal"]),
        )
    if payload.get("answer"):
        return AgentPlan(kind="answer", summary=str(payload["answer"]))
    return None


class OpenAICompatProvider:
    """Talks to any OpenAI-compatible chat-completions endpoint."""

    name = "openai-compatible"

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        timeout: float = 60.0,
        settings: Settings | None = None,
    ) -> None:
        settings = settings or get_settings()
        self.base_url = (base_url or settings.llm_base_url or "").rstrip("/")
        self.api_key = api_key or settings.llm_api_key or ""
        self.model = model or settings.llm_model
        self.timeout = timeout
        self.calls = self.input_tokens = self.output_tokens = 0
        if not self.base_url:
            raise RuntimeError(
                "DLG_LLM_BASE_URL is not set; either configure it or use the stub provider"
            )

    def plan(
        self,
        question: str,
        role: str,
        *,
        tools: dict[str, str],
        observations: list[dict[str, Any]] | None = None,
        context: str = "",
    ) -> AgentPlan:
        tool_text = "\n".join(f"- {name}: {desc}" for name, desc in tools.items())
        messages = [
            {"role": "system", "content": SYSTEM_PROMPT % {"tools": tool_text, "context": context}},
            {"role": "user", "content": question},
        ]
        for observation in observations or []:
            call = {key: observation[key] for key in ("tool", "args") if key in observation}
            seen = {k: v for k, v in observation.items() if k not in call}
            if call:
                messages.append({"role": "assistant", "content": json.dumps(call, default=str)})
            messages.append(
                {"role": "user", "content": "Tool result: " + json.dumps(seen, default=str)}
            )

        content = self._complete(messages)
        has_result = any(o.get("status") == "ok" for o in observations or [])
        plan = parse_reply(content, has_result)
        if plan is None:
            messages += [
                {"role": "assistant", "content": content},
                {"role": "user", "content": "Reply with one JSON object in one of the forms."},
            ]
            plan = parse_reply(self._complete(messages), has_result)
        return plan or AgentPlan(
            kind="refusal", reason_code="MODEL_ERROR", reason="the model gave no usable reply"
        )

    def _complete(self, messages: list[dict[str, str]]) -> str:
        import httpx

        response = httpx.post(
            f"{self.base_url}/chat/completions",
            headers={"Authorization": f"Bearer {self.api_key}"},
            json={
                "model": self.model,
                "messages": messages,
                "temperature": 0,
                "max_tokens": 1000,
            },
            timeout=self.timeout,
        )
        response.raise_for_status()
        body = response.json()
        usage = body.get("usage") or {}
        self.calls += 1
        self.input_tokens += usage.get("prompt_tokens", 0)
        self.output_tokens += usage.get("completion_tokens", 0)
        return body["choices"][0]["message"]["content"] or ""


def get_provider(name: str | None = None, settings: Settings | None = None) -> LLMProvider:
    """Return the configured provider (defaults to the deterministic stub)."""
    settings = settings or get_settings()
    choice = (name or ("openai" if settings.llm_base_url else "stub")).lower()
    if choice in ("stub", "stub-rule-based", "local"):
        return StubProvider()
    if choice not in ("openai", "openai-compatible"):
        raise ValueError(f"unknown provider {choice!r}; use 'stub' or 'openai'")
    return OpenAICompatProvider(settings=settings)
