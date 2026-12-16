"""SQLite state, short claim transactions and immutable schedule revisions."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
import os
import stat

from .schedule import canonical

BUSY = ("ready", "dispatching", "awaiting_report", "uncertain")

SCHEMA = """
CREATE TABLE IF NOT EXISTS schedules (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL, request_sha TEXT NOT NULL, revision INTEGER NOT NULL,
    state TEXT NOT NULL, next_due INTEGER, remaining INTEGER, created INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS revisions (
    schedule_id TEXT NOT NULL REFERENCES schedules(id), revision INTEGER NOT NULL,
    plan TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY (schedule_id, revision)
);
CREATE TABLE IF NOT EXISTS grants (
    schedule_id TEXT NOT NULL, revision INTEGER NOT NULL, terms TEXT NOT NULL,
    enabled INTEGER NOT NULL, bound_run TEXT,
    PRIMARY KEY (schedule_id, revision),
    FOREIGN KEY (schedule_id, revision) REFERENCES revisions(schedule_id, revision)
);
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY, schedule_id TEXT NOT NULL, revision INTEGER NOT NULL, due INTEGER NOT NULL,
    kind TEXT NOT NULL, state TEXT NOT NULL, step INTEGER NOT NULL DEFAULT 0, deadline INTEGER,
    reason TEXT, UNIQUE (schedule_id, revision, due, kind),
    FOREIGN KEY (schedule_id, revision) REFERENCES revisions(schedule_id, revision)
);
CREATE UNIQUE INDEX IF NOT EXISTS busy_schedule ON runs(schedule_id)
    WHERE state IN ('ready', 'dispatching', 'awaiting_report', 'uncertain');
CREATE TABLE IF NOT EXISTS receipts (
    run_id TEXT NOT NULL REFERENCES runs(id), step INTEGER NOT NULL, transport TEXT,
    report TEXT, PRIMARY KEY(run_id, step)
);
CREATE TABLE IF NOT EXISTS decisions (
    id TEXT PRIMARY KEY, schedule_id TEXT NOT NULL REFERENCES schedules(id),
    request_sha TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY, schedule_id TEXT NOT NULL REFERENCES schedules(id), at INTEGER NOT NULL,
    action TEXT NOT NULL, data TEXT NOT NULL, attention INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS review_queue ON audit(attention, id);
CREATE INDEX IF NOT EXISTS due_schedule ON schedules(state, next_due);
"""


class Ledger:
    def __init__(self, path: Path):
        self.path = path
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or info.st_mode & 0o077):
            raise ValueError("Scheduler ledger requires owner-only single-link custody")
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        try:
            yield db
        finally:
            db.close()

    @contextmanager
    def write(self):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                db.rollback()
                raise
            else:
                db.commit()

    @staticmethod
    def schedule(db, schedule_id: str):
        row = db.execute(
            """SELECT s.*, r.plan, r.digest FROM schedules s JOIN revisions r
               ON r.schedule_id=s.id AND r.revision=s.revision WHERE s.id=?""",
            (schedule_id,),
        ).fetchone()
        if row is None:
            raise ValueError("Unknown schedule")
        return row

    @staticmethod
    def busy(db, schedule_id: str):
        return db.execute(
            """SELECT * FROM runs WHERE schedule_id=?
               AND state IN ('ready', 'dispatching', 'awaiting_report', 'uncertain')""",
            (schedule_id,),
        ).fetchone()

    @staticmethod
    def run(db, run_id: str):
        row = db.execute(
            """SELECT u.*, r.plan, r.digest, s.owner FROM runs u JOIN revisions r
               ON r.schedule_id=u.schedule_id AND r.revision=u.revision
               JOIN schedules s ON s.id=u.schedule_id WHERE u.id=?""",
            (run_id,),
        ).fetchone()
        if row is None:
            raise ValueError("Unknown occurrence")
        return row

    @staticmethod
    def grant(db, row):
        key = row["schedule_id"], row["revision"]
        stored = db.execute(
            "SELECT * FROM grants WHERE schedule_id=? AND revision=?", key,
        ).fetchone()
        return dict(stored) | json.loads(stored["terms"]) if stored else None

    @staticmethod
    def log(db, schedule_id: str, at: int, action: str, data: dict, *, attention=False):
        db.execute(
            "INSERT INTO audit(schedule_id,at,action,data,attention) VALUES (?,?,?,?,?)",
            (schedule_id, at, action, canonical(data), attention),
        )

    def overview(self) -> dict:
        with self.connect() as db:
            schedules = [
                {key: row[key] for key in row.keys() if key != "owner"}
                | {"owner_id": json.loads(row["owner"])["agent_id"]}
                for row in db.execute(
                    """SELECT id, owner, revision, state, next_due, remaining FROM schedules
                       ORDER BY created DESC, id LIMIT 250"""
                )
            ]
            alerts = [
                dict(row) | {"data": json.loads(row["data"])} for row in db.execute(
                    "SELECT * FROM audit WHERE attention=1 ORDER BY id LIMIT 100"
                )
            ]
        return {"schedules": schedules, "alerts": alerts}

    def inspect(self, schedule_id: str) -> dict:
        with self.connect() as db:
            row = self.schedule(db, schedule_id)
            runs = []
            for run in db.execute(
                "SELECT * FROM runs WHERE schedule_id=? ORDER BY rowid DESC LIMIT 50",
                (schedule_id,),
            ):
                receipts = [
                    dict(receipt) | {
                        field: json.loads(receipt[field]) if receipt[field] else None
                        for field in ("transport", "report")
                    }
                    for receipt in db.execute(
                        "SELECT * FROM receipts WHERE run_id=? ORDER BY step", (run["id"],),
                    )
                ]
                runs.append(dict(run) | {"receipts": receipts})
            grant = self.grant(db, {"schedule_id": schedule_id, "revision": row["revision"]})
            return dict(row) | {
                "plan": json.loads(row["plan"]), "owner": json.loads(row["owner"]),
                "runs": runs, "grant": grant,
            }
