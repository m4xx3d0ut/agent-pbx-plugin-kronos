"""Exact requester, target and grant records for the Scheduler."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Callable

from .schedule import MAX_EPOCH, Timing, bounded_text, fields, integer


@dataclass(frozen=True)
class Identity:
    agent_id: str
    project: str
    role: str
    session_id: str


def parse_plan(
    body: dict, now: int, target: Callable[[str], Identity],
    workflow: Callable[[str, Identity], str] | None,
) -> dict:
    fields(body, {"title", "timing", "steps"})
    title = bounded_text(body.get("title"), 160, "title")
    timing = Timing.parse(body.get("timing"), now)
    steps = body.get("steps")
    if not isinstance(steps, list) or not 1 <= len(steps) <= 16:
        raise ValueError("A schedule needs 1–16 ordered steps")
    parsed = []
    for value in steps:
        fields(value, {"target", "action", "prompt", "timeout_seconds", "workflow_ref"})
        recipient = target(bounded_text(value.get("target"), 120, "target"))
        action = value.get("action", "prompt")
        if action not in ("prompt", "operator_followup", "workflow"):
            raise ValueError("Action must be prompt, operator_followup or workflow")
        if action == "operator_followup" and recipient.role != "operator":
            raise ValueError("Operator follow-up requires an Operator target")
        if action == "workflow":
            reference = bounded_text(value.get("workflow_ref"), 120, "workflow_ref")
            if "prompt" in value:
                raise ValueError("Workflow steps use the pinned workflow prompt")
            if workflow is None:
                raise ValueError("No approved Scheduler workflow registry is configured")
            prompt = workflow(reference, recipient)
        else:
            if "workflow_ref" in value:
                raise ValueError("workflow_ref requires a workflow step")
            reference = None
            prompt = bounded_text(value.get("prompt"), 12000, "prompt")
        parsed.append({
            "target": asdict(recipient),
            "action": action,
            "prompt": prompt,
            "workflow_ref": reference,
            "timeout": integer(value.get("timeout_seconds", 900), 30, 86400, "timeout_seconds"),
        })
    if timing.search(timing.start, 1) is None:
        raise ValueError("Schedule has no occurrence in its window")
    return {"title": title, "timing": asdict(timing), "steps": parsed}


def parse_grant(value: dict, now: int) -> dict:
    fields(value, {"mode", "expires_at", "campaign_id"})
    mode = value.get("mode")
    if mode not in ("once", "expires", "campaign", "until_revoked"):
        raise ValueError("Grant mode must be once, expires, campaign or until_revoked")
    expires = value.get("expires_at")
    if mode == "expires":
        expires = integer(expires, now + 1, MAX_EPOCH, "expires_at")
    elif expires is not None:
        raise ValueError("expires_at requires an expiring grant")
    campaign = value.get("campaign_id")
    if mode == "campaign":
        campaign = bounded_text(campaign, 120, "campaign_id")
    elif campaign is not None:
        raise ValueError("campaign_id requires a campaign grant")
    return {"mode": mode, "expires_at": expires, "campaign_id": campaign}
