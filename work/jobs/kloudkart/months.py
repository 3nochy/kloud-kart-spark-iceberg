"""One calendar month, and the raw rows that can belong to it."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta

# Genuine events have arrived up to four days late, and resent ones up to seven
# (F-07, F-09). Two weeks leaves room without reading another whole month.
LATEST_ARRIVAL = timedelta(days=14)


@dataclass(frozen=True)
class Month:
    start: date

    @classmethod
    def parse(cls, text: str) -> "Month":
        """Read a month written as 2026-03."""
        return cls(datetime.strptime(text, "%Y-%m").date())

    @property
    def end(self) -> date:
        """The first day of the following month."""
        return (self.start + timedelta(days=31)).replace(day=1)

    def __str__(self) -> str:
        return f"{self.start:%Y-%m}"

    def covers(self, column: str, margin_minutes: int = 0) -> str:
        """SQL for "this time falls in the month", optionally widened on both sides."""
        margin = f"INTERVAL {margin_minutes} MINUTES"
        return (f"({column} >= TIMESTAMP_NTZ'{self.start}' - {margin}"
                f" AND {column} < TIMESTAMP_NTZ'{self.end}' + {margin})")

    def old_platform_folders(self) -> str:
        """Old folders are monthly, so late events sit in the next month's folder."""
        return (f"make_date(year, month, 1) BETWEEN DATE'{self.start}' AND DATE'{self.end}'")

    def new_platform_folders(self) -> str:
        return (f"ingest_date BETWEEN DATE'{self.start}'"
                f" AND DATE'{self.end + LATEST_ARRIVAL}'")
