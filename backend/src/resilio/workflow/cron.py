"""Deterministic 5-field UTC cron parser and next-run calculator."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


class CronValidationError(ValueError):
    """A cron expression does not conform to standard 5-field UTC syntax."""


@dataclass(frozen=True)
class CronScheduleSpec:
    """Validated 5-field UTC cron schedule."""

    expression: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days_of_month: frozenset[int]
    months: frozenset[int]
    days_of_week: frozenset[int]
    dom_wildcard: bool
    dow_wildcard: bool

    def matches(self, candidate: datetime) -> bool:
        """Return True when a UTC minute matches all 5 cron fields."""

        if candidate.minute not in self.minutes:
            return False
        if candidate.hour not in self.hours:
            return False
        if candidate.month not in self.months:
            return False

        dom_match = candidate.day in self.days_of_month
        cron_dow = (candidate.weekday() + 1) % 7
        dow_match = cron_dow in self.days_of_week

        if self.dom_wildcard and self.dow_wildcard:
            return True
        if self.dom_wildcard:
            return dow_match
        if self.dow_wildcard:
            return dom_match
        return dom_match or dow_match

    def next_run_after(self, after: datetime) -> datetime:
        """Compute the earliest matching UTC minute strictly after `after`."""

        if after.tzinfo is None:
            after = after.replace(tzinfo=UTC)
        else:
            after = after.astimezone(UTC)

        cursor = after.replace(second=0, microsecond=0) + timedelta(minutes=1)
        max_iterations = 366 * 24 * 60 * 4
        for _ in range(max_iterations):
            if cursor.month not in self.months:
                if cursor.month == 12:
                    cursor = cursor.replace(year=cursor.year + 1, month=1, day=1, hour=0, minute=0)
                else:
                    cursor = cursor.replace(month=cursor.month + 1, day=1, hour=0, minute=0)
                continue
            if not self._day_matches(cursor):
                cursor = (cursor + timedelta(days=1)).replace(hour=0, minute=0)
                continue
            if cursor.hour not in self.hours:
                cursor = (cursor + timedelta(hours=1)).replace(minute=0)
                continue
            if cursor.minute not in self.minutes:
                cursor += timedelta(minutes=1)
                continue
            return cursor
        raise CronValidationError(
            f"Cron expression '{self.expression}' produced no run within 4 years"
        )

    def _day_matches(self, candidate: datetime) -> bool:
        dom_match = candidate.day in self.days_of_month
        cron_dow = (candidate.weekday() + 1) % 7
        dow_match = cron_dow in self.days_of_week
        if self.dom_wildcard and self.dow_wildcard:
            return True
        if self.dom_wildcard:
            return dow_match
        if self.dow_wildcard:
            return dom_match
        return dom_match or dow_match


def _parse_field(
    token: str,
    *,
    field_name: str,
    minimum: int,
    maximum: int,
    normalize_sunday: bool = False,
) -> tuple[frozenset[int], bool]:
    is_wildcard = token == "*"
    values: set[int] = set()
    for part in token.split(","):
        if not part:
            raise CronValidationError(f"Empty segment in cron {field_name} field")
        step = 1
        if "/" in part:
            range_part, step_str = part.split("/", 1)
            if not step_str.isdigit() or int(step_str) <= 0:
                raise CronValidationError(f"Invalid step '{step_str}' in cron {field_name} field")
            step = int(step_str)
        else:
            range_part = part

        if range_part == "*":
            start, end = minimum, maximum
        elif "-" in range_part:
            start_str, end_str = range_part.split("-", 1)
            if not (start_str.isdigit() and end_str.isdigit()):
                raise CronValidationError(
                    f"Invalid range '{range_part}' in cron {field_name} field"
                )
            start, end = int(start_str), int(end_str)
        else:
            if not range_part.isdigit():
                raise CronValidationError(
                    f"Invalid value '{range_part}' in cron {field_name} field"
                )
            start = end = int(range_part)

        upper_bound = 7 if normalize_sunday else maximum
        if start < minimum or end > upper_bound or start > end:
            raise CronValidationError(
                f"Value out of bounds ({minimum}-{upper_bound}) in cron {field_name} field"
            )
        for value in range(start, end + 1, step):
            values.add(0 if (normalize_sunday and value == 7) else value)

    return frozenset(values), is_wildcard


def parse_cron(expression: str) -> CronScheduleSpec:
    """Validate a 5-field cron expression (`minute hour dom month dow`)."""

    normalized = " ".join(expression.strip().split())
    fields = normalized.split(" ")
    if len(fields) != 5:
        raise CronValidationError(
            "Cron expression must contain 5 fields: minute hour day_of_month month day_of_week"
        )
    minutes, _ = _parse_field(fields[0], field_name="minute", minimum=0, maximum=59)
    hours, _ = _parse_field(fields[1], field_name="hour", minimum=0, maximum=23)
    days_of_month, dom_wild = _parse_field(
        fields[2], field_name="day_of_month", minimum=1, maximum=31
    )
    months, _ = _parse_field(fields[3], field_name="month", minimum=1, maximum=12)
    days_of_week, dow_wild = _parse_field(
        fields[4],
        field_name="day_of_week",
        minimum=0,
        maximum=6,
        normalize_sunday=True,
    )
    if all(day > 29 for day in days_of_month) and months == frozenset({2}):
        raise CronValidationError("Cron expression specifies impossible February dates")

    return CronScheduleSpec(
        expression=normalized,
        minutes=minutes,
        hours=hours,
        days_of_month=days_of_month,
        months=months,
        days_of_week=days_of_week,
        dom_wildcard=dom_wild,
        dow_wildcard=dow_wild,
    )
