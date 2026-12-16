"""Controller decisions and a durable, single-flight scheduling loop."""

from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import asdict
from typing import Callable
from uuid import UUID, uuid4

from .models import Identity, parse_grant, parse_plan
from .schedule import Timing, bounded_text, canonical, digest
from .store import Ledger

Authority = Callable[[Identity, dict, dict], bool]
Delivery = Callable[[dict, Callable[[], bool]], dict]


class Scheduler:
    def __init__(
        self,
        ledger: Ledger,
        identity: Callable[[str], Identity],
        authorize: Authority,
        dispatch: Delivery,
        *,
        clock: Callable[[], float] = time.time,
        workflow: Callable[[str, Identity], str] | None = None,
    ):
        self.ledger = ledger
        self.identity = identity
        self.authorize = authorize
        self.dispatch = dispatch
        self.clock = clock
        self.workflow = workflow

    def now(self) -> int:
        return int(self.clock())

    def propose(self, identity: Identity, request_id: str, body: dict) -> dict:
        request_id = str(UUID(request_id))
        owner = asdict(identity)
        request_sha = digest(body)
        now = self.now()
        with self.ledger.write() as db:
            old = db.execute("SELECT * FROM schedules WHERE id=?", (request_id,)).fetchone()
            if old:
                if json.loads(old["owner"]) != owner or old["request_sha"] != request_sha:
                    raise ValueError("Request identity is already bound to different input")
            else:
                if self.identity(identity.agent_id) != identity:
                    raise ValueError("Request requires a current managed Agent or Operator")
                plan = parse_plan(body, now, self.identity, self.workflow)
                timing = Timing(**plan["timing"])
                db.execute(
                    "INSERT INTO schedules VALUES (?,?,?,?,?,?,?,?)",
                    (request_id, canonical(owner), request_sha, 1, "proposed",
                     timing.search(timing.start, 1), timing.count, now),
                )
                self._insert_revision(db, request_id, 1, plan, now)
        # A requester sees its immutable proposal and preview, without other run details.
        row = self.ledger.inspect(request_id)
        return self.preview(row)

    def preview(self, row: dict) -> dict:
        timing = Timing(**row["plan"]["timing"])
        start = max(row["next_due"], self.now()) if row["next_due"] is not None else None
        preview = timing.preview(start) if start is not None else []
        if row["remaining"] is not None:
            preview = preview[:row["remaining"]]
        return {
            field: row[field] for field in ("id", "state", "revision", "digest", "plan")
        } | {"preview_utc": preview}

    def _insert_revision(self, db, schedule_id, revision, plan, now):
        db.execute(
            "INSERT INTO revisions VALUES (?,?,?,?)",
            (schedule_id, revision, canonical(plan), digest(plan)),
        )
        db.execute(
            "UPDATE audit SET attention=0 WHERE schedule_id=? AND action='approval_requested'",
            (schedule_id,),
        )
        self.ledger.log(db, schedule_id, now, "approval_requested", {
            "revision": revision, "digest": digest(plan),
        }, attention=True)

    def decide(
        self, schedule_id: str, *, revision: int, plan_sha: str, action: str, value=None,
        decision_id: str | None = None,
    ) -> dict:
        now = self.now()
        decision_key = str(UUID(decision_id)) if decision_id is not None else None
        decision_sha = digest([schedule_id, revision, plan_sha, action, value])
        with self.ledger.write() as db:
            if decision_key:
                prior = db.execute("SELECT request_sha FROM decisions WHERE id=?", (decision_key,)).fetchone()
                if prior:
                    if prior["request_sha"] != decision_sha:
                        raise ValueError("Decision ID is bound to different input")
                    return self.ledger.inspect(schedule_id)
            row = self.ledger.schedule(db, schedule_id)
            if row["revision"] != revision or row["digest"] != plan_sha:
                raise ValueError("Reload the current revision before making a decision")
            if row["state"] == "canceled":
                raise ValueError("Schedule is canceled")
            plan = json.loads(row["plan"])
            grant_key = (schedule_id, revision)
            busy = self.ledger.busy(db, schedule_id)
            grant = self.ledger.grant(db, {"schedule_id": schedule_id, "revision": revision})
            changes = {"action": action, "revision": revision}
            if action == "approve":
                if row["state"] != "proposed" or busy:
                    raise ValueError("Only a pending revision can receive a new grant")
                terms = parse_grant(value, now)
                if not all(
                    self.authorize(Identity(**json.loads(row["owner"])), step, terms)
                    for step in plan["steps"]
                ):
                    raise ValueError("The requester, targets or workflow are unavailable for this grant")
                db.execute(
                    "INSERT INTO grants VALUES (?,?,?,1,NULL)", (*grant_key, canonical(terms)),
                )
                self._state(db, schedule_id, "enabled")
                db.execute(
                    "UPDATE audit SET attention=0 WHERE schedule_id=? AND action='approval_requested'",
                    (schedule_id,),
                )
                changes["grant"] = terms
            elif action == "edit":
                if busy:
                    raise ValueError("Resolve the current occurrence before editing future runs")
                next_plan = parse_plan(value, now, self.identity, self.workflow)
                timing = Timing(**next_plan["timing"])
                db.execute("UPDATE grants SET enabled=0 WHERE schedule_id=?", (schedule_id,))
                db.execute(
                    """UPDATE schedules SET revision=?, state='proposed', next_due=?,
                       remaining=? WHERE id=?""",
                    (revision + 1, timing.search(timing.start, 1), timing.count, schedule_id),
                )
                self._insert_revision(db, schedule_id, revision + 1, next_plan, now)
            elif action in ("pause", "enable"):
                if row["state"] not in ("paused", "enabled") or not grant or not grant["enabled"]:
                    raise ValueError("A valid grant is required to pause or enable")
                if action == "enable" and not all(
                    self.authorize(Identity(**json.loads(row["owner"])), step, grant)
                    for step in plan["steps"]
                ):
                    raise ValueError("Current requester, target or grant authority has changed")
                self._state(db, schedule_id, "paused" if action == "pause" else "enabled")
            elif action in ("cancel", "revoke"):
                db.execute("UPDATE grants SET enabled=0 WHERE schedule_id=?", (schedule_id,))
                if action == "revoke":
                    if not grant or not grant["enabled"]:
                        raise ValueError("No current grant to revoke")
                    self._state(db, schedule_id, "paused")
                else:
                    self._state(db, schedule_id, "canceled")
                    db.execute("UPDATE audit SET attention=0 WHERE schedule_id=?", (schedule_id,))
            elif action in ("skip", "run_now"):
                if row["state"] != "enabled" or row["next_due"] is None or busy:
                    raise ValueError("An enabled idle schedule with a future occurrence is required")
                if action == "skip":
                    self._record_run(db, row, row["next_due"], "scheduled", "skipped")
                    self._advance(db, row, Timing(**plan["timing"]), row["next_due"])
                else:
                    self._record_run(db, row, now, "manual", "ready")
                    timing = Timing(**plan["timing"])
                    if timing.kind == "once":
                        self._advance(db, row, timing, row["next_due"])
                    else:
                        self._advance(db, row, timing, None)
            elif action == "resolve_uncertain":
                if not busy or busy["state"] != "uncertain":
                    raise ValueError("No uncertain delivery requires resolution")
                explanation = bounded_text(value, 1200, "resolution")
                self._finish(db, busy, "resolved", explanation, now)
                changes["run_id"] = busy["id"]
            else:
                raise ValueError("Unknown Scheduler decision")
            if decision_key:
                db.execute("INSERT INTO decisions VALUES (?,?,?)", (decision_key, schedule_id, decision_sha))
            self.ledger.log(db, schedule_id, now, "controller_decision", changes)
        return self.ledger.inspect(schedule_id)

    @staticmethod
    def _state(db, schedule_id, state):
        db.execute("UPDATE schedules SET state=? WHERE id=?", (state, schedule_id))

    @staticmethod
    def _record_run(db, row, due, kind, state):
        try:
            db.execute(
                """INSERT INTO runs(id,schedule_id,revision,due,kind,state)
                   VALUES (?,?,?,?,?,?)""",
                (str(uuid4()), row["id"], row["revision"], due, kind, state),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError("This occurrence already exists") from exc

    @staticmethod
    def _advance(db, row, timing, after):
        remaining = row["remaining"]
        if remaining is not None:
            remaining = max(remaining - 1, 0)
        due = row["next_due"] if after is None else timing.search(after + 1, 1)
        if remaining == 0:
            due = None
        db.execute("UPDATE schedules SET next_due=?, remaining=? WHERE id=?", (
            due, remaining, row["id"],
        ))

    def _finish(self, db, row, state, reason, now):
        db.execute("UPDATE runs SET state=?, reason=?, deadline=NULL WHERE id=?", (
            state, reason, row["id"],
        ))
        self.ledger.log(db, row["schedule_id"], now, state, {
            "run_id": row["id"], "step": row["step"], "reason": reason,
        }, attention=state in ("failed", "uncertain"))

    def acknowledge_alert(self, alert_id: int) -> None:
        with self.ledger.write() as db:
            db.execute("UPDATE audit SET attention=0 WHERE id=?", (alert_id,))

    def recover(self) -> None:
        """Call at startup under the exclusive process lock on this ledger."""
        with self.ledger.write() as db:
            for row in db.execute("SELECT * FROM runs WHERE state='dispatching'").fetchall():
                self._finish(db, row, "uncertain", "restart_during_dispatch", self.now())

    def _materialize(self, db, now):
        for row in db.execute(
            """SELECT * FROM schedules AS s WHERE state='enabled' AND next_due<=?
               AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.schedule_id=s.id
               AND r.state IN ('ready','dispatching','awaiting_report','uncertain'))
               ORDER BY next_due, id LIMIT 32""",
            (now,),
        ).fetchall():
            full = self.ledger.schedule(db, row["id"])
            timing = Timing(**json.loads(full["plan"])["timing"])
            due = row["next_due"]
            if now - due > timing.grace:
                if timing.missed == "skip":
                    self._record_run(db, row, due, "scheduled", "skipped")
                    self.ledger.log(db, row["id"], now, "skipped", {
                        "from_due": due, "through": now, "reason": "missed_window",
                    }, attention=True)
                    self._advance(db, row, timing, now)
                    continue
                due = timing.search(now, -1)
            self._record_run(db, row, due, "scheduled", "ready")
            self._advance(db, row, timing, now)

    def tick(self) -> bool:
        now = self.now()
        with self.ledger.write() as db:
            for timed_out in db.execute(
                "SELECT * FROM runs WHERE state='awaiting_report' AND deadline<=?", (now,),
            ).fetchall():
                self._finish(db, timed_out, "uncertain", "terminal_report_timeout", now)
            self._materialize(db, now)
            candidate = db.execute(
                """SELECT r.id FROM runs r JOIN schedules s ON s.id=r.schedule_id
                   WHERE r.state='ready' AND s.state!='paused'
                   ORDER BY r.due, r.rowid LIMIT 1"""
            ).fetchone()
            if not candidate:
                return False
            row = self.ledger.run(db, candidate["id"])
            plan = json.loads(row["plan"])
            step = plan["steps"][row["step"]]
            owner = Identity(**json.loads(row["owner"]))
            grant = self.ledger.grant(db, row)
            if not self._allowed(row, owner, step, grant, now):
                self._finish(db, row, "failed", "grant_or_identity_unavailable", now)
                self._state_unless_canceled(db, row["schedule_id"])
                return True
            if grant["mode"] == "once" and grant["bound_run"] is None:
                db.execute(
                    "UPDATE grants SET bound_run=? WHERE schedule_id=? AND revision=?",
                    (row["id"], row["schedule_id"], row["revision"]),
                )
                # The same grant can authorize later steps in this occurrence.
                db.execute("UPDATE schedules SET next_due=NULL WHERE id=?", (row["schedule_id"],))
            db.execute("UPDATE runs SET state='dispatching' WHERE id=?", (row["id"],))
            db.execute("INSERT INTO receipts(run_id,step) VALUES (?,?)", (row["id"], row["step"]))
            job = step | {
                "requester": asdict(owner), "run_id": row["id"], "step": row["step"],
                "schedule_id": row["schedule_id"], "plan_sha": row["digest"],
                "title": plan["title"],
            }
        try:
            receipt = self.dispatch(job, lambda: self._before_send(row["id"], owner, step))
        except Exception:
            receipt = {"outcome": "ambiguous", "reason_code": "dispatch_exception"}
        with self.ledger.write() as db:
            db.execute(
                "UPDATE receipts SET transport=? WHERE run_id=? AND step=?",
                (canonical(receipt), row["id"], row["step"]),
            )
            outcome = receipt.get("outcome")
            if outcome == "delivered" and receipt.get("command_id"):
                db.execute("UPDATE runs SET state='awaiting_report', deadline=? WHERE id=?", (
                    self.now() + step["timeout"], row["id"],
                ))
                self.ledger.log(db, row["schedule_id"], self.now(), "submitted", {
                    "run_id": row["id"], "step": row["step"], "command_id": receipt["command_id"],
                })
            elif outcome in ("target_not_ready", "overlay_active", "blocked", "stale_mapping"):
                self._finish(db, row, "failed", receipt.get("reason_code") or outcome, self.now())
            else:
                self._finish(db, row, "uncertain", "delivery_unconfirmed", self.now())
        return True

    @staticmethod
    def _state_unless_canceled(db, schedule_id):
        db.execute("UPDATE schedules SET state='paused' WHERE id=? AND state='enabled'", (
            schedule_id,
        ))

    def _before_send(self, run_id, owner, step) -> bool:
        with self.ledger.connect() as db:
            row = self.ledger.run(db, run_id)
            state = self.ledger.schedule(db, row["schedule_id"])["state"]
            return state == "enabled" and row["state"] == "dispatching" and self._allowed(
                row, owner, step, self.ledger.grant(db, row), self.now(),
            )

    def _allowed(self, row, owner, step, grant, now) -> bool:
        if not grant or not grant["enabled"]:
            return False
        if grant["expires_at"] is not None and grant["expires_at"] <= now:
            return False
        if grant["bound_run"] is not None and grant["bound_run"] != row["id"]:
            return False
        return self.authorize(owner, step, grant)

    def report(self, actor: Identity, run_id: str, step_number: int, success: bool, summary: str,
               *, check: dict | None = None, plan_sha: str | None = None) -> dict:
        now = self.now()
        summary = bounded_text(summary, 1600, "terminal summary")
        progress = {"run_id": run_id, "step": step_number, "success": success, "summary": summary}
        if check is not None:
            progress["check"] = check
        with self.ledger.write() as db:
            row = self.ledger.run(db, run_id)
            if plan_sha is not None and row["digest"] != plan_sha:
                raise ValueError("The report does not match the admitted schedule revision")
            steps = json.loads(row["plan"])["steps"]
            if not 0 <= step_number < len(steps) or steps[step_number]["target"] != asdict(actor):
                raise ValueError("Report must come from the scheduled target and retained thread")
            if self.identity(actor.agent_id) != actor:
                raise ValueError("Report must come from the current retained thread")
            receipt = db.execute("SELECT * FROM receipts WHERE run_id=? AND step=?", (
                run_id, step_number,
            )).fetchone()
            if receipt and receipt["report"]:
                if json.loads(receipt["report"]) != progress:
                    raise ValueError("A different terminal report was already recorded")
                return progress
            if row["step"] != step_number or row["state"] != "awaiting_report" or now >= row["deadline"]:
                raise ValueError("Current submitted occurrence is unavailable for terminal reporting")
            db.execute("UPDATE receipts SET report=? WHERE run_id=? AND step=?", (
                canonical(progress), run_id, step_number,
            ))
            self.ledger.log(db, row["schedule_id"], now, "terminal_report", {
                "run_id": run_id, "step": step_number, "success": success,
            })
            if check is None:
                self._complete_report(db, row, steps, success, now)
        return progress

    def release_checked_report(self, actor: Identity, progress: dict) -> None:
        """Release the following step after the host has durably joined the typed result."""
        run_id, step = progress["run_id"], progress["step"]
        now = self.now()
        with self.ledger.write() as db:
            row = self.ledger.run(db, run_id)
            steps = json.loads(row["plan"])["steps"]
            receipt = db.execute("SELECT report FROM receipts WHERE run_id=? AND step=?", (run_id, step)).fetchone()
            if (
                not receipt or not receipt["report"] or json.loads(receipt["report"]) != progress
                or "check" not in progress or not 0 <= step < len(steps)
                or steps[step]["target"] != asdict(actor) or self.identity(actor.agent_id) != actor
            ):
                raise ValueError("Typed check release requires the exact terminal report and reporter")
            if row["step"] > step or row["state"] in {"complete", "failed"}:
                return
            if row["step"] != step or row["state"] != "awaiting_report" or now >= row["deadline"]:
                raise ValueError("The typed check no longer has a releasable scheduler occurrence")
            self._complete_report(db, row, steps, progress["success"], now)

    def _complete_report(self, db, row, steps: list, success: bool, now: int) -> None:
        if not success:
            self._finish(db, row, "failed", "recipient_reported_failure", now)
        elif row["step"] + 1 == len(steps):
            self._finish(db, row, "complete", "terminal_report_joined", now)
        else:
            db.execute(
                "UPDATE runs SET step=step+1, state='ready', deadline=NULL WHERE id=?",
                (row["id"],),
            )
