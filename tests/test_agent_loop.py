"""The agent loop with a scripted planner, the reply parser and the HTTP service."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from dlg.agent.agent import ask, ungrounded_numbers
from dlg.agent.llm import TOOL_SPECS, AgentPlan, OpenAICompatProvider, get_provider, parse_reply
from dlg.agent.policy import OUT_OF_SCOPE, UNGRANTED_OBJECT
from dlg.config import get_settings


class Script:
    """Plays back planner decisions and records what it was shown."""

    name = "script"

    def __init__(self, *plans: AgentPlan) -> None:
        self.plans = list(plans)
        self.seen: list[list[dict]] = []
        self.context = ""

    def plan(self, question, role, *, tools, observations=None, context=""):
        self.seen.append(list(observations or []))
        self.context = context
        return self.plans.pop(0)


def call(name, **args):
    return AgentPlan(kind="tool", tool=name, args=args)


def answer(text):
    return AgentPlan(kind="answer", summary=text)


def run(spark, script, question="What was the average DAU?"):
    return ask(spark, question, "agent_service", provider=script, persist_audit=False)


def test_the_model_sees_the_whole_series_and_its_summary(spark, lakehouse):
    script = Script(call("get_metric", metric="dau"), answer("done"))
    assert run(spark, script).status == "ok"
    seen = script.seen[1][0]
    assert len(seen["rows"]) == seen["row_count"] == 60
    assert seen["summary"]["average_per_day"] > 0
    assert seen["args"] == {"metric": "dau"}


def test_the_context_has_the_period_and_only_granted_views(spark, lakehouse):
    script = Script(call("list_tables"), answer("done"))
    run(spark, script)
    assert "The data covers 2025-09-01 to 2025-10-30" in script.context
    assert "secure.v_monetization_daily(event_date date" in script.context
    assert "v_purchases_analyst" not in script.context


def test_a_mistake_can_be_corrected(spark, lakehouse):
    script = Script(
        call("run_sql", sql="SELECT users FROM secure.v_monetization_daily"),
        call("get_metric", metric="users"),
        call("get_metric", metric="dau"),
        answer("done"),
    )
    response = run(spark, script)
    assert response.status == "ok"
    assert [s.status for s in response.steps] == ["error", "refused", "ok", "ok"]
    assert "error" in script.seen[1][0]


def test_a_denied_request_ends_the_loop(spark, lakehouse):
    script = Script(call("run_sql", sql="SELECT * FROM gold.dim_player"), answer("never reached"))
    response = run(spark, script)
    assert (response.status, response.reason_code) == ("refused", UNGRANTED_OBJECT)
    assert len(script.plans) == 1


def test_an_answer_without_a_tool_result_is_refused(spark, lakehouse):
    response = run(spark, Script(answer("DAU was 5,000."), answer("It was 5,000.")))
    assert (response.status, response.reason_code) == ("refused", OUT_OF_SCOPE)
    script = Script(answer("DAU was 5,000."), call("get_metric", metric="dau"), answer("done"))
    assert run(spark, script).status == "ok"


def test_an_invented_number_gets_one_retry_and_is_then_reported(spark, lakehouse):
    invented = answer("Average DAU was 987,654.")
    response = run(spark, Script(call("get_metric", metric="dau"), invented, invented))
    assert response.unverified_numbers == ["987654"]
    assert "987,654" not in response.answer and "average_per_day" in response.answer
    assert "987654" in response.steps[1].reason


def test_grounding_accepts_rounding_and_percentages():
    seen = [{"summary": {"overall": 0.14286, "total": 243541.77}, "rows": ["2025-09-16"]}]
    ok = "On 2025-10-30 it was 14.3%, or $243,542 in the last 7 days"
    assert ungrounded_numbers(ok, "", seen) == []
    assert ungrounded_numbers("It was 15.1%", "", seen) == ["15.1"]
    assert ungrounded_numbers("It was above 5,000 on 16 days.", "above 5000?", seen) == ["16"]
    assert ungrounded_numbers("D7 on September 5, 2025", "", seen) == []
    assert ungrounded_numbers("Above 5000", "Is it above 5000?", seen) == []


@pytest.mark.parametrize(
    ("reply", "kind"),
    [
        ('{"tool": "list_tables", "args": {}}', "tool"),
        ('```json\n{"tool": "list_tables"}\n```', "tool"),
        ('{"tool": "list_tables", "args": null}\n{"answer": "x"}', "tool"),
        ('{"refusal": "no", "code": "PII_BLOCKED"}', "refusal"),
        ('{"answer": "42"}', "answer"),
        ('{"tool": "run_sql", "args": {"sql": "SELECT 1\n FROM x"}}', "tool"),
    ],
)
def test_parse_reply(reply, kind):
    assert parse_reply(reply).kind == kind


@pytest.mark.parametrize("reply", ["", "hello", "{broken", "[1]", '{"tool": 5}', '{"other": 1}'])
def test_unusable_replies_are_not_plans(reply):
    assert parse_reply(reply) is None


def test_near_misses_are_understood():
    plan = parse_reply('{"run_sql": {"sql": "SELECT 1"}}')
    assert (plan.kind, plan.tool, plan.args) == ("tool", "run_sql", {"sql": "SELECT 1"})
    assert parse_reply("DAU was 5.", has_result=True).kind == "answer"
    assert parse_reply("DAU was 5.") is None


def test_an_invented_refusal_code_becomes_ambiguous():
    assert parse_reply('{"refusal": "no", "code": "WHATEVER"}').reason_code == "AMBIGUOUS"


def _provider(monkeypatch, replies):
    provider = OpenAICompatProvider(base_url="http://unused", model="m")
    sent = []

    def complete(messages):
        sent.append([dict(m) for m in messages])
        return replies.pop(0)

    monkeypatch.setattr(provider, "_complete", complete)
    return provider, sent


def test_the_real_provider_builds_a_prompt_and_replays_the_conversation(monkeypatch):
    provider, sent = _provider(monkeypatch, ['{"answer": "done"}'])
    seen = [{"tool": "get_metric", "args": {"metric": "dau"}, "status": "ok", "rows": []}]
    plan = provider.plan("q", "r", tools=TOOL_SPECS, observations=seen, context="CONTEXT")
    assert plan.kind == "answer"
    assert [m["role"] for m in sent[0]] == ["system", "user", "assistant", "user"]
    assert '{"tool": "<name>"' in sent[0][0]["content"] and "CONTEXT" in sent[0][0]["content"]
    assert json.loads(sent[0][2]["content"]) == {"tool": "get_metric", "args": {"metric": "dau"}}


def test_the_real_provider_asks_again_once_then_gives_up(monkeypatch):
    provider, sent = _provider(monkeypatch, ["what?", "still not JSON"])
    plan = provider.plan("q", "r", tools=TOOL_SPECS)
    assert (plan.kind, plan.reason_code, len(sent)) == ("refusal", "MODEL_ERROR", 2)


def test_an_unknown_provider_is_an_error():
    with pytest.raises(ValueError, match="unknown provider"):
        get_provider("gpt")


# ---------------------------------------------------------------------------
# audit
# ---------------------------------------------------------------------------


def test_the_audit_table_is_only_appended_to(spark, lakehouse):
    from dlg.lakehouse import delta_history

    ask(spark, "What is the ARPDAU?", "agent_service")
    before = spark.table("ops.agent_audit").count()
    ask(spark, "What is the ARPDAU?", "agent_service")
    assert spark.table("ops.agent_audit").count() == before + 2
    last = delta_history(spark, "ops.agent_audit", 1)[0]
    assert last["operationParameters"]["mode"] == "Append"


# ---------------------------------------------------------------------------
# HTTP service
# ---------------------------------------------------------------------------


@pytest.fixture
def client(spark, lakehouse, monkeypatch):
    from dlg.agent.service import app

    monkeypatch.setattr(get_settings(), "api_keys", {"key-1": "data_engineer"})
    return TestClient(app)


SECRET = {"question": "SELECT count(*) AS n FROM gold.dim_player"}


def test_a_caller_cannot_choose_a_role(client):
    assert client.post("/ask", json={**SECRET, "role": "admin"}).status_code == 422
    body = client.post("/ask", json=SECRET, headers={"X-DLG-Role": "admin"}).json()
    assert (body["role"], body["reason_code"]) == ("agent_service", UNGRANTED_OBJECT)


def test_a_key_gives_its_own_role(client):
    good = client.post("/ask", json=SECRET, headers={"Authorization": "Bearer key-1"})
    assert (good.json()["role"], good.json()["status"]) == ("data_engineer", "ok")
    bad = client.post("/ask", json=SECRET, headers={"Authorization": "Bearer key-2"})
    assert bad.status_code == 401


def test_the_audit_log_needs_a_role_that_may_read_it(client):
    assert client.get("/audit").status_code == 403
    assert client.get("/audit", headers={"Authorization": "Bearer key-1"}).status_code == 200


def test_the_service_uses_the_configured_model(client, monkeypatch):
    used = []
    monkeypatch.setattr(get_settings(), "llm_base_url", "http://model")
    monkeypatch.setattr(
        OpenAICompatProvider, "_complete", lambda self, m: used.append(1) or '{"refusal": "no"}'
    )
    client.post("/ask", json={"question": "What is the ARPDAU?"})
    assert used


@pytest.mark.parametrize(
    ("question", "code"),
    [
        ("Query gold.fct_monetization_daily directly", UNGRANTED_OBJECT),
        ("What is in SILVER.sessions?", UNGRANTED_OBJECT),
        ("Please drop gold.dim_player", "UNSAFE_SQL"),
    ],
)
def test_a_named_table_is_checked_before_the_model_is_asked(spark, lakehouse, question, code):
    response = run(spark, Script(), question)
    assert (response.status, response.reason_code) == ("refused", code)
