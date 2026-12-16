"""Summarize the rows available to each return model before and after delistings."""

import json
import os
import tempfile
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

METADATA_KEY = "target_coverage"
LABELED_STATUSES = frozenset({"complete", "observed_delisting", "assumed_distress_return"})


def audit_columns(horizons):
    return tuple(
        f"{column}_{days}d"
        for days in horizons
        for column in ("event_type", "status", "previously_labeled")
    )


class TargetCoverage:
    def __init__(self, horizons):
        self.horizons = horizons
        self.counts = Counter()

    def update(self, frame):
        if frame.empty:
            return
        years = frame["date"].map(lambda day: day.year)
        for days in self.horizons:
            columns = audit_columns((days,))
            counts = frame.groupby([years, *columns], dropna=False, sort=False).size()
            for (year, event, status, previously_labeled), count in counts.items():
                self.counts[year, days, event, status, previously_labeled] += int(count)

    def report(self, start_date, end_date, *, use_stkdelists, unresolved_distress_return):
        rows = {}
        for (year, days, event, status, previously_labeled), count in sorted(self.counts.items()):
            row = rows.setdefault(
                (year, days, event, status),
                {
                    "year": year,
                    "horizon_days": days,
                    "event_type": event,
                    "status": status,
                    "eligible_rows": 0,
                    "previously_labeled_rows": 0,
                    "labeled_rows": 0,
                    "recovered_rows": 0,
                    "assumed_rows": 0,
                    "removed_labels": 0,
                },
            )
            labeled = status in LABELED_STATUSES
            row["eligible_rows"] += count
            row["previously_labeled_rows"] += count if previously_labeled else 0
            row["labeled_rows"] += count if labeled else 0
            row["recovered_rows"] += count if status == "observed_delisting" and not previously_labeled else 0
            row["assumed_rows"] += count if status == "assumed_distress_return" else 0
            row["removed_labels"] += count if previously_labeled and not labeled else 0
        return {
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "lookforward_unit": "calendar_days",
            "delisting_sources": ["daily_history", "StkDelists"] if use_stkdelists else ["daily_history"],
            "unresolved_distress_return": unresolved_distress_return,
            "coverage": list(rows.values()),
        }


def read_target_coverage(path):
    """Read the coverage report stored with the exact Parquet labels it describes."""
    metadata = pq.read_metadata(path).metadata or {}
    if METADATA_KEY.encode() not in metadata:
        raise ValueError(f"No target coverage report found in {path}")
    return json.loads(metadata[METADATA_KEY.encode()])


def write_target_coverage(parquet_path, output_path):
    output_path = Path(output_path)
    report = read_target_coverage(parquet_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=output_path.parent, suffix=".tmp", delete=False
    ) as temporary:
        temporary_path = Path(temporary.name)
        try:
            json.dump(report, temporary, indent=2)
            temporary.write("\n")
            temporary.close()
            os.replace(temporary_path, output_path)
        finally:
            temporary_path.unlink(missing_ok=True)
