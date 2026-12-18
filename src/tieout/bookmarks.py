"""A local stand-in for AWS Glue job bookmarks.

On Glue, bookmarks record which S3 objects a job has already read (through the
``transformation_ctx`` of each DynamicFrame read) and only move forward when the script calls
``job.commit()``. A run that fails before the commit reads the same objects again next time.

This store keeps the same contract for the local run: ``pending()`` lists the landed drops the job
has not committed, and ``commit()`` is the only thing that moves the bookmark. A quarantined drop is
committed too (it was read and rejected; it is not retried every night) and listed separately so it
can be replayed with ``tieout replay-quarantine`` once fixed.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class JobState:
    processed: list[str] = field(default_factory=list)
    quarantined: list[str] = field(default_factory=list)
    runs: int = 0


class BookmarkStore:
    def __init__(self, path: Path) -> None:
        self.path = path

    def _load(self) -> dict[str, JobState]:
        if not self.path.exists():
            return {}
        raw = json.loads(self.path.read_text())
        return {k: JobState(**v) for k, v in raw.items()}

    def state(self, job: str) -> JobState:
        return self._load().get(job, JobState())

    def pending(self, job: str, available: list[str]) -> list[str]:
        done = set(self.state(job).processed)
        return [d for d in sorted(available) if d not in done]

    def commit(self, job: str, loaded: list[str], quarantined: list[str]) -> JobState:
        states = self._load()
        st = states.get(job, JobState())
        st.processed = sorted(set(st.processed) | set(loaded) | set(quarantined))
        st.quarantined = sorted(set(st.quarantined) | set(quarantined))
        st.runs += 1
        states[job] = st
        tmp = self.path.with_suffix(".tmp")
        tmp.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(
            json.dumps({k: vars(v) for k, v in states.items()}, indent=1, sort_keys=True) + "\n"
        )
        tmp.replace(self.path)  # atomic: a crash leaves the old bookmark
        return st

    def release(self, job: str, drop: str) -> None:
        """Forget a quarantined drop so the next run reads it again."""
        states = self._load()
        st = states.get(job, JobState())
        st.processed = [d for d in st.processed if d != drop]
        st.quarantined = [d for d in st.quarantined if d != drop]
        states[job] = st
        self.path.write_text(
            json.dumps({k: vars(v) for k, v in states.items()}, indent=1, sort_keys=True) + "\n"
        )
