"""Single-shot LLM helper for in-container tools.

Posts an OpenAI-compatible chat-completions request to the local
claude-bridge on 127.0.0.1:8081 (the same one nanobot talks to). Tools
can use this to mix models per call, process output between calls, and
loop until a done-state is reached — deterministic orchestration with
fuzzy LLM glue.

Example:
    from nanobot.hooks.llm import ask_llm
    summary = ask_llm(
        prompt="Summarize in 1 sentence:\\n" + text,
        model="claude-haiku-4-5-20251001",
        max_tokens=60,
    )
"""

from __future__ import annotations

import json
import os
import urllib.request


BRIDGE_URL = os.environ.get(
    "NANOBOT_BRIDGE_URL", "http://127.0.0.1:8081/v1/chat/completions"
)
DEFAULT_MODEL = os.environ.get(
    "NANOBOT_DEFAULT_TOOL_MODEL", "claude-haiku-4-5-20251001"
)


class LLMError(RuntimeError):
    pass


def ask_llm(
    prompt: str,
    *,
    model: str = DEFAULT_MODEL,
    system: str = "",
    max_tokens: int = 1024,
    timeout_sec: float = 60.0,
    response_format: dict | None = None,
) -> str:
    """Blocking single-shot chat-completion. Returns the assistant text."""
    messages: list[dict] = []
    if system:
        messages.append({"role": "system", "content": system})
    messages.append({"role": "user", "content": prompt})

    body: dict = {"model": model, "messages": messages, "max_tokens": max_tokens}
    if response_format is not None:
        body["response_format"] = response_format

    req = urllib.request.Request(
        BRIDGE_URL,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        raise LLMError(f"bridge request failed: {e}") from e

    try:
        return data["choices"][0]["message"]["content"] or ""
    except (KeyError, IndexError, TypeError) as e:
        raise LLMError(f"unexpected bridge response shape: {data!r}") from e
