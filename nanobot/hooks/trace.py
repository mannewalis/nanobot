"""Per-event JSONL decision trace.

A `Trace` is created when an event starts flowing through the pipeline.
Every decision point calls `step(name, decision, **extra)` to record its
outcome. When the final decision is known, caller invokes `finalize(decision)`
which appends one JSON line to `$NANOBOT_TRACE_FILE` (default
`/home/nanobot/.nanobot/events.jsonl`).

Tracing must never break the request path — all I/O errors are swallowed.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

TRACE_PATH = Path(
    os.environ.get("NANOBOT_TRACE_FILE", "/home/nanobot/.nanobot/events.jsonl")
)


class Trace:
    __slots__ = (
        "event_id",
        "channel",
        "chat_id",
        "user_id",
        "channel_type",
        "text_len",
        "_started_ms",
        "_steps",
        "_final",
        "_finalized",
        "_extra",
    )

    def __init__(
        self,
        event_id: str,
        channel: str,
        chat_id: str,
        user_id: str,
        channel_type: str,
        text_len: int,
    ) -> None:
        self.event_id = event_id
        self.channel = channel
        self.chat_id = chat_id
        self.user_id = user_id
        self.channel_type = channel_type
        self.text_len = text_len
        self._started_ms = int(time.time() * 1000)
        self._steps: list[dict[str, Any]] = []
        self._final: str = "unknown"
        self._finalized: bool = False
        self._extra: dict[str, Any] = {}

    def step(self, name: str, decision: str, **extra: Any) -> None:
        """Record a decision point (filter pass/fail)."""
        self._steps.append(
            {
                "name": name,
                "decision": decision,
                "at_ms": int(time.time() * 1000) - self._started_ms,
                **extra,
            }
        )

    def attach(self, **extra: Any) -> None:
        """Attach arbitrary key/value pairs to the top-level record."""
        self._extra.update(extra)

    def finalize(self, decision: str) -> None:
        """Flush the accumulated trace as one JSONL line."""
        if self._finalized:
            return
        self._finalized = True
        self._final = decision
        record = {
            "ts_ms": self._started_ms,
            "event_id": self.event_id,
            "channel": self.channel,
            "chat_id": self.chat_id,
            "user_id": self.user_id,
            "channel_type": self.channel_type,
            "text_len": self.text_len,
            "elapsed_ms": int(time.time() * 1000) - self._started_ms,
            "steps": self._steps,
            "final_decision": self._final,
        }
        if self._extra:
            record.update(self._extra)
        try:
            TRACE_PATH.parent.mkdir(parents=True, exist_ok=True)
            with TRACE_PATH.open("a") as f:
                f.write(json.dumps(record, separators=(",", ":")) + "\n")
        except Exception:
            # Tracing must never break the request path.
            pass
