"""FastAPI service exposing the governed analytics agent.

Endpoints:

* ``POST /ask``   -- ``{"question": "..."}``.
* ``GET /health`` -- liveness, the tool list and the model in use.
* ``GET /tools``  -- the typed tool registry (name, description, input model).
* ``GET /audit``  -- recent rows from ``ops.agent_audit``, for roles that may read it.

A request runs as ``agent_service``, which can only read ``secure.*``. To get another
role, send a key from ``DLG_API_KEYS`` as ``Authorization: Bearer <key>``. The role
belongs to the key: a caller cannot choose one.

Run it with ``make serve`` (uvicorn on 127.0.0.1:8000).
"""

from __future__ import annotations

import hmac
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

from dlg.agent.agent import AUDIT_TABLE, ask, recent_audit
from dlg.agent.llm import TOOL_SPECS
from dlg.agent.tools import (
    DescribeTableInput,
    FreshnessInput,
    GetMetricInput,
    ListTablesInput,
    RetentionCohortInput,
    RunSqlInput,
)
from dlg.config import get_settings
from dlg.governance.access import check_access
from dlg.spark import get_spark

__all__ = ["app", "AskRequest", "AskResponse"]

DEFAULT_ROLE = "agent_service"

app = FastAPI(
    title="DeltaLakehouseGovernance — governed analytics agent",
    version="0.1.0",
    description=(
        "Read-only agentic analytics over the governed gold marts. Every request is "
        "policy-checked, SQL-guarded and written to ops.agent_audit."
    ),
)

_INPUT_MODELS = {
    "list_tables": ListTablesInput,
    "describe_table": DescribeTableInput,
    "run_sql": RunSqlInput,
    "get_metric": GetMetricInput,
    "retention_cohort": RetentionCohortInput,
    "check_data_freshness": FreshnessInput,
}


class AskRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    question: str = Field(min_length=1, max_length=2000)


def caller_role(authorization: str | None = Header(default=None)) -> str:
    """The role of the caller's key, or the default role if there is no key."""
    if authorization is None:
        return DEFAULT_ROLE
    given = authorization.removeprefix("Bearer ").strip().encode()
    for key, role in get_settings().api_keys.items():
        if hmac.compare_digest(given, key.encode()):
            return role
    raise HTTPException(status_code=401, detail="unknown API key")


Role = Annotated[str, Depends(caller_role)]


class AskResponse(BaseModel):
    run_id: str
    question: str
    role: str
    status: str
    answer: str
    reason_code: str | None = None
    reason: str | None = None
    tool_used: str | None = None
    sql: str | None = None
    row_count: int = 0
    rows: list[dict[str, Any]] = Field(default_factory=list)
    steps: list[dict[str, Any]] = Field(default_factory=list)
    unverified_numbers: list[str] = Field(default_factory=list)
    latency_ms: int = 0


@app.get("/health")
def health() -> dict[str, Any]:
    settings = get_settings()
    return {
        "status": "ok",
        "default_role": DEFAULT_ROLE,
        "tools": sorted(TOOL_SPECS),
        "provider": settings.llm_model if settings.llm_base_url else "stub-rule-based",
    }


@app.get("/tools")
def tools() -> dict[str, Any]:
    registry = []
    for name, description in sorted(TOOL_SPECS.items()):
        model = _INPUT_MODELS[name]
        registry.append(
            {
                "name": name,
                "description": description,
                "input_schema": model.model_json_schema(),
            }
        )
    return {"count": len(registry), "tools": registry}


@app.get("/audit")
def audit(role: Role, limit: Annotated[int, Query(ge=1, le=1000)] = 50) -> dict[str, Any]:
    decision = check_access(role, AUDIT_TABLE, "SELECT")
    if not decision.allowed:
        raise HTTPException(status_code=403, detail=decision.reason)
    rows = recent_audit(get_spark("dlg-agent-audit"), limit=limit)
    return {"count": len(rows), "rows": rows}


@app.post("/ask", response_model=AskResponse)
def ask_endpoint(request: AskRequest, role: Role) -> AskResponse:
    response = ask(get_spark("dlg-agent"), request.question, role)
    return AskResponse(**response.as_dict())
