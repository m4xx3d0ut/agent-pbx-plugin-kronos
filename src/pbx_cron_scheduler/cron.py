"""Numeric five-field cron expressions with traditional day matching."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from itertools import product

MAX_SEARCH_DAYS = 146097
RANGE = re.compile(r"(\*|[0-9]{1,2}(?:-[0-9]{1,2})?)(?:/([0-9]{1,2}))?")


def parse_field(field: str, low: int, high: int) -> frozenset[int]:
    values = set()
    for item in field.split(","):
        match = RANGE.fullmatch(item)
        if match is None:
            raise ValueError("Use numeric cron fields with lists, ranges or steps")
        expression, step = match.groups()
        if expression == "*":
            first, last = low, high
        elif "-" in expression:
            first, last = map(int, expression.split("-"))
        else:
            if step:
                raise ValueError("Cron steps require a range or wildcard")
            first = last = int(expression)
        increment = int(step or 1)
        if not low <= first <= last <= high or not 1 <= increment <= high - low + 1:
            raise ValueError("Cron field is out of range")
        values.update(range(first, last + 1, increment))
    return frozenset(values)


@dataclass(frozen=True)
class Cron:
    expression: str
    minutes: tuple[int, ...]
    month_days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]
    any_month_day: bool
    any_weekday: bool

    @classmethod
    def parse(cls, expression: str) -> Cron:
        fields = expression.split()
        if len(fields) != 5 or "\n" in expression or "\r" in expression:
            raise ValueError("Cron requires five numeric fields")
        minute, hour, month_day, month, weekday = [
            parse_field(field, low, high)
            for field, (low, high) in zip(fields, ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7)))
        ]
        return cls(
            " ".join(fields), tuple(sorted(h * 60 + m for h, m in product(hour, minute))),
            month_day, month, frozenset(day % 7 for day in weekday),
            fields[2].startswith("*"), fields[4].startswith("*"),
        )

    def matches(self, day: date) -> bool:
        if day.month not in self.months:
            return False
        month_day = day.day in self.month_days
        weekday = (day.weekday() + 1) % 7 in self.weekdays
        if self.any_month_day or self.any_weekday:
            return month_day and weekday
        return month_day or weekday
