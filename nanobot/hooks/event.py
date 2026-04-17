"""Channel-agnostic inbound event shape.

Every adapter (slack, telegram, ...) lowers its native payload to this before
handing off to the hook pipeline. Fields are deliberately narrow — anything
channel-specific stays in `raw`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class InboundEvent:
    event_id: str
    channel: str                  # "slack" | "telegram" | ...
    chat_id: str                  # adapter-native channel / DM identifier
    user_id: str
    text: str
    channel_type: str             # "im" | "channel" | "group" | "app_home" | ""
    ts: str                       # adapter-native timestamp
    event_type: str = ""          # adapter-native (Slack: "message" | "app_mention")
    subtype: str | None = None    # adapter-native (Slack: "message_changed" | ...)
    thread_ts: str | None = None
    files: list[dict[str, Any]] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)
