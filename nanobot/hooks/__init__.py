"""Nanobot hook framework.

This package sits at `nanobot.hooks` inside the container. The plugin
pipeline (`plugin.py`) is the single routing concept — one thing per
event either claims it or passes; first claim wins; YAML order =
priority.

Kept deliberately minimal:
- `InboundEvent` is the channel-agnostic event shape every adapter
  lowers to.
- `Trace` is a per-event decision recorder that flushes a JSONL row
  when `finalize()` is called. Tracing must never break the request
  path.
- Plugins live in `workspace/hooks/plugins/` and are declared in
  `workspace/hooks/plugins.yaml`.
"""

from nanobot.hooks.trace import Trace
from nanobot.hooks.event import InboundEvent
from nanobot.hooks.llm import ask_llm, LLMError

__all__ = [
    "InboundEvent",
    "Trace",
    "ask_llm",
    "LLMError",
]
