"""Calendar rules and validation for durable Scheduler requests."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .cron import Cron, MAX_SEARCH_DAYS

UTC = timezone.utc
MIN_EPOCH = 946684800
MAX_EPOCH = 253402128000


def canonical(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def digest(data: Any) -> str:
    return hashlib.sha256(canonical(data).encode("utf-8")).hexdigest()


def integer(value: Any, minimum: int, maximum: int, label: str) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{label} must be an integer between {minimum} and {maximum}")
    return value


def bounded_text(value: Any, maximum: int, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        raise ValueError(f"{label} must contain 1–{maximum} characters")
    value.encode("utf-8")
    return value


def fields(data: Any, allowed: set[str]) -> None:
    if not isinstance(data, dict) or data.keys() - allowed:
        raise ValueError("Unexpected Scheduler fields")


@dataclass(frozen=True)
class Timing:
    kind: str
    start: int
    end: int | None
    count: int | None
    missed: str
    grace: int
    timezone: str
    fold: str
    interval: int | None
    cron: str | None

    @classmethod
    def parse(cls, value: dict, now: int) -> Timing:
        fields(value, {
            "kind", "start", "after_seconds", "end", "count", "missed",
            "grace_seconds", "timezone", "fold", "interval_seconds", "cron",
        })
        kind = value.get("kind")
        if kind not in ("once", "interval", "cron"):
            raise ValueError("Timing kind must be once, interval or cron")
        if "start" in value and "after_seconds" in value:
            raise ValueError("Specify start or after_seconds")
        if "after_seconds" in value:
            start = now + integer(value["after_seconds"], 1, 366 * 86400, "after_seconds")
        else:
            start = value.get("start", now if kind != "once" else None)
        start = integer(start, MIN_EPOCH, MAX_EPOCH, "start")
        end = value.get("end")
        if end is not None:
            end = integer(end, start, MAX_EPOCH, "end")
        count = value.get("count")
        if count is not None:
            count = integer(count, 1, 10000, "count")
        if kind == "once" and count not in (None, 1):
            raise ValueError("A one-time schedule has one occurrence")
        missed = value.get("missed", "skip")
        if missed not in ("skip", "catch_up_once"):
            raise ValueError("Missed policy must be skip or catch_up_once")
        grace = integer(value.get("grace_seconds", 30), 1, 3600, "grace_seconds")
        zone = bounded_text(value.get("timezone", "UTC"), 100, "timezone")
        try:
            ZoneInfo(zone)
        except (ValueError, ZoneInfoNotFoundError) as exc:
            raise ValueError("Timezone must be a known IANA timezone") from exc
        fold = value.get("fold", "first")
        if fold not in ("first", "second", "both"):
            raise ValueError("Fold policy must be first, second or both")
        interval = value.get("interval_seconds")
        cron = value.get("cron")
        if kind == "interval":
            interval = integer(interval, 60, 366 * 86400, "interval_seconds")
        elif "interval_seconds" in value:
            raise ValueError("interval_seconds requires interval timing")
        if kind == "cron":
            cron = Cron.parse(bounded_text(cron, 200, "cron")).expression
        elif "cron" in value:
            raise ValueError("cron requires cron timing")
        return cls(kind, start, end, count, missed, grace, zone, fold, interval, cron)

    def search(self, boundary: int, direction: int) -> int | None:
        """Find an occurrence at or after/before the inclusive boundary."""
        if direction > 0:
            boundary = max(boundary, self.start)
        elif self.end is not None:
            boundary = min(boundary, self.end)
        if boundary > MAX_EPOCH or boundary < self.start or (
            self.end is not None and boundary > self.end
        ):
            return None
        if self.kind == "once":
            result = self.start if boundary == self.start or direction < 0 else None
        elif self.kind == "interval":
            distance = boundary - self.start
            if direction > 0:
                distance += self.interval - 1
            result = self.start + (distance // self.interval) * self.interval
        else:
            result = self._search_cron(boundary, direction)
        if result is not None and (result > MAX_EPOCH or self.end is not None and result > self.end):
            return None
        return result

    def _search_cron(self, boundary: int, direction: int) -> int | None:
        cron = Cron.parse(self.cron)
        zone = ZoneInfo(self.timezone)
        day = datetime.fromtimestamp(boundary, zone).date()
        first = datetime.fromtimestamp(self.start, zone).date()
        last = datetime.fromtimestamp(self.end if self.end is not None else MAX_EPOCH, zone).date()
        for _ in range(MAX_SEARCH_DAYS):
            if day < first or day > last:
                return None
            if cron.matches(day):
                midnight = datetime.combine(day, time())
                candidates = set()
                for minute in cron.minutes:
                    wall = midnight + timedelta(minutes=minute)
                    times = []
                    for fold in (0, 1):
                        stamp = int(wall.replace(tzinfo=zone, fold=fold).timestamp())
                        if datetime.fromtimestamp(stamp, zone).replace(tzinfo=None) == wall:
                            times.append(stamp)
                    if not times:
                        continue
                    if self.fold == "first":
                        times = [min(times)]
                    elif self.fold == "second":
                        times = [max(times)]
                    candidates.update(times)
                eligible = [
                    value for value in candidates
                    if value >= self.start and (value - boundary) * direction >= 0
                ]
                if eligible:
                    return min(eligible) if direction > 0 else max(eligible)
            day += timedelta(days=direction)
        return None

    def preview(self, after: int, limit: int = 3) -> list[int]:
        occurrences = []
        for _ in range(min(limit, self.count or limit)):
            next_due = self.search(after, 1)
            if next_due is None:
                break
            occurrences.append(next_due)
            after = next_due + 1
        return occurrences
