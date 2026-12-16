from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from threading import Event
from uuid import uuid4

import pytest

from pbx_cron_scheduler.engine import Scheduler
from pbx_cron_scheduler.models import Identity
from pbx_cron_scheduler.schedule import Timing
from pbx_cron_scheduler.store import Ledger

NOW = 1796952000
CALLER = Identity("caller", "alpha", "caller", "thread-a")
OPERATOR = Identity("operator", "beta", "operator", "thread-b")


def epoch(value):
    return int(datetime.fromisoformat(value).timestamp())


def test_dst_gap_fold_and_bounds():
    def preview(expr, start, fold="first"):
        when = epoch(start)
        return Timing.parse({
            "kind": "cron", "cron": expr, "timezone": "America/New_York",
            "fold": fold, "start": when,
        }, when).preview(when)
    assert preview("30 2 * * *", "2026-03-08T00:00:00+00:00")[:2] == [
        epoch("2026-03-09T06:30:00+00:00"), epoch("2026-03-10T06:30:00+00:00"),
    ]
    assert preview("30 1 * * *", "2026-11-01T00:00:00+00:00", "both")[:2] == [
        epoch("2026-11-01T05:30:00+00:00"), epoch("2026-11-01T06:30:00+00:00"),
    ]
    assert preview("30 1 * * *", "2026-11-01T00:00:00+00:00", "second")[0] == (
        epoch("2026-11-01T06:30:00+00:00")
    )
    assert Timing.parse({"kind": "interval", "interval_seconds": 60, "count": 2}, NOW).preview(
        NOW,
    ) == [NOW, NOW + 60]


@pytest.fixture
def fixture(tmp_path):
    identities = {identity.agent_id: identity for identity in (CALLER, OPERATOR)}
    time = [NOW]
    calls = []

    def deliver(job, guard):
        assert guard()
        calls.append(job)
        return {"outcome": "delivered", "command_id": f"cmd-{job['step']}"}

    def authorize(owner, step, grant):
        return identities.get(owner.agent_id) == owner and (
            identities.get(step["target"]["agent_id"]) in identities.values()
        )

    scheduler = Scheduler(
        Ledger(tmp_path / "cron.sqlite"), identities.__getitem__, authorize, deliver,
        clock=lambda: time[0],
    )
    return scheduler, time, calls


def plan(*, timing=None, steps=None):
    return {"title": "Workspace follow-up", "timing": timing or {"kind": "once", "start": NOW},
            "steps": steps or [{"target": OPERATOR.agent_id, "prompt": "Check workspace health"}]}


def act(scheduler, proposal, action, value=None):
    return scheduler.decide(
        proposal["id"], revision=proposal["revision"], plan_sha=proposal["digest"],
        action=action, value=value,
    )


def test_proposal_grant_and_exact_ordered_reporting(fixture):
    scheduler, _, calls = fixture
    body = plan(steps=[
        {"target": OPERATOR.agent_id, "prompt": "Check health", "action": "operator_followup"},
        {"target": CALLER.agent_id, "prompt": "Read the checkpoint"},
    ])
    key = str(uuid4())
    proposed = scheduler.propose(CALLER, key, body)
    assert scheduler.propose(CALLER, key, body) == proposed
    with pytest.raises(ValueError, match="different input"):
        scheduler.propose(OPERATOR, key, body)
    assert scheduler.tick() is False
    act(scheduler, proposed, "approve", {"mode": "once"})
    assert scheduler.tick()
    assert scheduler.tick() is False
    run = calls[0]["run_id"]
    with pytest.raises(ValueError, match="scheduled target"):
        scheduler.report(CALLER, run, 0, True, "wrong caller")
    progress = scheduler.report(OPERATOR, run, 0, True, "healthy")
    assert scheduler.report(OPERATOR, run, 0, True, "healthy") == progress
    assert scheduler.tick()
    scheduler.report(CALLER, run, 1, True, "checkpoint read")
    assert [(job["step"], job["target"]["agent_id"]) for job in calls] == [
        (0, "operator"), (1, "caller"),
    ]
    assert scheduler.tick() is False
    detail = scheduler.ledger.inspect(proposed["id"])
    assert detail["runs"][0]["state"] == "complete"
    assert detail["grant"]["bound_run"] == run


def test_parallel_claim_crash_and_manual_resolution(fixture):
    scheduler, _, calls = fixture
    proposed = scheduler.propose(CALLER, str(uuid4()), plan())
    act(scheduler, proposed, "approve", {"mode": "until_revoked"})
    entered, release = Event(), Event()

    def interrupted(job, guard):
        calls.append(job)
        entered.set()
        assert release.wait(5)
        raise SystemExit("simulated abrupt stop")

    scheduler.dispatch = interrupted
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(scheduler.tick)
        assert entered.wait(5)
        assert pool.submit(scheduler.tick).result(5) is False
        release.set()
        with pytest.raises(SystemExit):
            first.result(5)
    scheduler.recover()
    assert scheduler.tick() is False
    assert len(calls) == 1
    assert scheduler.ledger.inspect(proposed["id"])["runs"][0]["state"] == "uncertain"
    act(scheduler, proposed, "resolve_uncertain", "Owner inspected the target thread")
    assert scheduler.tick() is False
    assert scheduler.ledger.inspect(proposed["id"])["runs"][0]["state"] == "resolved"


@pytest.mark.parametrize("policy, expected", [("skip", "skipped"), ("catch_up_once", "awaiting_report")])
def test_missed_interval_is_coalesced(fixture, policy, expected):
    scheduler, time, calls = fixture
    row = scheduler.propose(CALLER, str(uuid4()), plan(timing={
        "kind": "interval", "interval_seconds": 60, "missed": policy, "start": NOW,
    }))
    act(scheduler, row, "approve", {"mode": "until_revoked"})
    time[0] += 600
    scheduler.tick()
    detail = scheduler.ledger.inspect(row["id"])
    assert len(detail["runs"]) == 1 and detail["runs"][0]["state"] == expected
    assert detail["next_due"] == NOW + 660
    assert len(calls) == int(policy == "catch_up_once")


def test_revocation_between_claim_and_send(fixture):
    scheduler, _, _ = fixture
    row = scheduler.propose(CALLER, str(uuid4()), plan())
    act(scheduler, row, "approve", {"mode": "once"})

    def revoke(job, guard):
        act(scheduler, row, "revoke")
        assert guard() is False
        return {"outcome": "blocked", "reason_code": "revoked"}

    scheduler.dispatch = revoke
    scheduler.tick()
    detail = scheduler.ledger.inspect(row["id"])
    assert not detail["grant"]["enabled"]
    assert detail["runs"][0]["reason"] == "revoked"


def test_stale_revision_and_expired_grant(fixture):
    scheduler, time, calls = fixture
    row = scheduler.propose(CALLER, str(uuid4()), plan())
    new = act(scheduler, row, "edit", plan(timing={"kind": "once", "after_seconds": 5}))
    with pytest.raises(ValueError, match="Reload"):
        act(scheduler, row, "approve", {"mode": "once"})
    act(scheduler, new, "approve", {"mode": "expires", "expires_at": NOW + 2})
    time[0] += 5
    scheduler.tick()
    assert calls == []
    assert scheduler.ledger.inspect(row["id"])["runs"][0]["state"] == "failed"


def test_report_timeout_prevents_next_step(fixture):
    scheduler, time, calls = fixture
    row = scheduler.propose(CALLER, str(uuid4()), plan(steps=[
        {"target": "operator", "prompt": "First", "timeout_seconds": 30},
        {"target": "caller", "prompt": "Second"},
    ]))
    act(scheduler, row, "approve", {"mode": "once"})
    scheduler.tick()
    time[0] += 31
    scheduler.tick()
    with pytest.raises(ValueError, match="unavailable"):
        scheduler.report(OPERATOR, calls[0]["run_id"], 0, True, "too late")
    assert len(calls) == 1
    assert scheduler.ledger.inspect(row["id"])["runs"][0]["state"] == "uncertain"



def test_exact_decision_retry_does_not_run_twice(fixture):
    scheduler, _, calls = fixture
    proposed = scheduler.propose(CALLER, str(uuid4()), plan(timing={
        "kind": "interval", "interval_seconds": 60, "start": NOW + 600,
    }))
    act(scheduler, proposed, "approve", {"mode": "until_revoked"})
    arguments = {"decision_id": str(uuid4()), "revision": 1, "plan_sha": proposed["digest"],
                 "action": "run_now"}
    scheduler.decide(proposed["id"], **arguments)
    scheduler.tick()
    scheduler.report(OPERATOR, calls[0]["run_id"], 0, True, "Complete")
    scheduler.decide(proposed["id"], **arguments)
    assert scheduler.tick() is False
    assert len(calls) == 1
    with pytest.raises(ValueError, match="different input"):
        scheduler.decide(proposed["id"], **(arguments | {"action": "skip"}))


def test_workflow_prompt_is_pinned_at_proposal(fixture):
    scheduler, _, calls = fixture
    texts = {"diagnose": "Check the workspace fixture."}
    scheduler.workflow = lambda reference, target: texts[reference]

    def authority(owner, step, grant):
        return step["prompt"] == texts[step["workflow_ref"]]

    scheduler.authorize = authority
    row = scheduler.propose(CALLER, str(uuid4()), plan(steps=[
        {"target": "operator", "action": "workflow", "workflow_ref": "diagnose"},
    ]))
    assert row["plan"]["steps"][0]["prompt"] == texts["diagnose"]
    act(scheduler, row, "approve", {"mode": "campaign", "campaign_id": "fixture-campaign"})
    texts["diagnose"] = "Different action"
    assert scheduler.tick()
    assert calls == []
    assert scheduler.ledger.inspect(row["id"])["runs"][0]["state"] == "failed"
