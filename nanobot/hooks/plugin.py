"""Plugin pipeline — one concept to replace classify + tools.

Each plugin sees the full (event, ctx) and either claims the message
or passes. First plugin to claim wins. YAML order = priority.

Transports:
  - script: spawn a process, JSON on stdin, JSON on stdout
  - http:   POST JSON to a URL, JSON body back
  - builtin: in-process callable registered by name

Plugin output (required shape):

    { "claim": false }                                 # pass — next plugin tries

    { "claim": true, "action": "drop" }                # silently drop

    { "claim": true, "action": "respond",              # post this
      "text": "...",
      "blocks": [...],           (optional; channel-specific rendering hint)
      "expects_update": true     (optional; plugin will POST to /update later)
    }

    { "claim": true, "action": "defer",                # hold; re-fire on merge
      "await_key": "...",
      "ttl_ms": 5000
    }

    { "claim": true, "action": "agent" }               # hand off to adapter's
                                                       # agent/LLM path

This module is the pipeline itself. The HTTP /update endpoint lives in
update_endpoint.py. Channel integration (Slack etc.) lives in the
channel adapters and invokes `run_pipeline()` per event.
"""

from __future__ import annotations

import asyncio
import dataclasses
import importlib.util
import json
import os
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

import yaml
from loguru import logger

from nanobot.hooks.event import InboundEvent


PLUGINS_YAML = Path(
    os.environ.get("NANOBOT_WORKSPACE", "/home/nanobot/.nanobot/workspace")
) / "hooks" / "plugins.yaml"


# ---------- data model ----------

@dataclass
class PluginSpec:
    name: str
    kind: str                              # "script" | "http" | "builtin"
    # script
    cmd: list[str] | None = None
    timeout_ms: int = 60_000
    # http
    url: str | None = None
    # builtin
    id: str | None = None                  # key into _builtin_registry
    module: str | None = None              # abs path to .py file to import
                                           # (so its @builtin decorators register)
    # common
    env_passthrough: list[str] = field(default_factory=list)


@dataclass
class PluginClaim:
    """Normalized plugin output. `claim=False` means the plugin passed."""
    claim: bool = False
    action: str = ""                       # "drop" | "respond" | "defer"
    text: str = ""
    blocks: list[dict] | None = None
    expects_update: bool = False
    update_token: str = ""                 # plugin-generated uuid; keyed in adapter's update map
    await_key: str = ""
    ttl_ms: int = 0
    plugin: str = ""                       # populated by dispatcher for traceability
    elapsed_ms: float = 0.0
    error: str = ""                        # populated on transport failure


# ---------- registry ----------

_plugins: list[PluginSpec] = []
_builtin_registry: dict[str, Callable[[dict], Awaitable[dict]]] = {}


def builtin(*, name: str):
    """Register an in-process async plugin under `name`. The callable
    receives the input dict and returns the output dict (same schema as
    the stdin/stdout contract).
    """
    def deco(fn: Callable[[dict], Awaitable[dict]]) -> Callable:
        _builtin_registry[name] = fn
        return fn
    return deco


def load_all() -> None:
    """Load the ordered plugin list from `workspace/hooks/plugins.yaml`.

    For `kind: builtin` entries, the referenced `module:` file is imported
    once so its `@builtin(name=...)` decorators register into
    `_builtin_registry`.
    """
    _plugins.clear()
    if not PLUGINS_YAML.exists():
        logger.info("plugin: no plugins.yaml at {}", PLUGINS_YAML)
        return
    with PLUGINS_YAML.open() as f:
        raw = yaml.safe_load(f) or {}
    entries = raw.get("plugins") or []
    for entry in entries:
        try:
            _plugins.append(_parse_spec(entry))
        except Exception as e:
            logger.warning("plugin: bad entry {}: {}", entry, e)

    imported: set[str] = set()
    for spec in _plugins:
        if spec.kind == "builtin" and spec.module and spec.module not in imported:
            try:
                _import_module_file(spec.module)
                imported.add(spec.module)
            except Exception as e:
                logger.warning(
                    "plugin: failed to import builtin module {}: {}", spec.module, e
                )

    logger.info(
        "plugin: loaded {} plugins from {}: {}",
        len(_plugins),
        PLUGINS_YAML,
        [p.name for p in _plugins],
    )


def _import_module_file(path: str) -> None:
    p = Path(path)
    module_name = f"nanobot_plugin_{p.stem}"
    mspec = importlib.util.spec_from_file_location(module_name, p)
    if mspec and mspec.loader:
        module = importlib.util.module_from_spec(mspec)
        mspec.loader.exec_module(module)


def _parse_spec(entry: dict) -> PluginSpec:
    name = entry.get("name") or ""
    kind = entry.get("kind") or ""
    if not name or kind not in ("script", "http", "builtin"):
        raise ValueError(f"missing name or invalid kind: {entry}")
    return PluginSpec(
        name=name,
        kind=kind,
        cmd=list(entry.get("cmd") or []) or None,
        timeout_ms=int(entry.get("timeout_ms", 60_000)),
        url=entry.get("url"),
        id=entry.get("id"),
        module=entry.get("module"),
        env_passthrough=list(entry.get("env") or []),
    )


# ---------- dispatcher ----------

async def run_pipeline(
    event: InboundEvent,
    ctx: dict[str, Any],
    update_endpoint: str = "",
) -> PluginClaim:
    """Run plugins in order. Return the first plugin's claim, or a
    no-claim sentinel if none claimed."""
    payload = {
        "event": dataclasses.asdict(event),
        "ctx": dict(ctx or {}),
        "update_endpoint": update_endpoint,
    }
    for spec in _plugins:
        t0 = time.time()
        try:
            out = await _invoke(spec, payload)
        except Exception as e:
            logger.warning("plugin {}: transport error: {}", spec.name, e)
            continue
        claim = _coerce(out, spec.name, (time.time() - t0) * 1000)
        if claim.claim:
            return claim
    return PluginClaim(claim=False)


async def _invoke(spec: PluginSpec, payload: dict) -> dict:
    if spec.kind == "script":
        return await _invoke_script(spec, payload)
    if spec.kind == "http":
        return await _invoke_http(spec, payload)
    if spec.kind == "builtin":
        return await _invoke_builtin(spec, payload)
    raise ValueError(f"unknown plugin kind: {spec.kind}")


async def _invoke_script(spec: PluginSpec, payload: dict) -> dict:
    def _run() -> dict:
        proc = subprocess.run(
            spec.cmd or [],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            timeout=spec.timeout_ms / 1000.0,
        )
        if proc.returncode != 0:
            return {"claim": False, "error": proc.stderr or f"exit={proc.returncode}"}
        stdout = (proc.stdout or "").strip()
        if not stdout:
            return {"claim": False}
        return json.loads(stdout)
    return await asyncio.to_thread(_run)


async def _invoke_http(spec: PluginSpec, payload: dict) -> dict:
    def _run() -> dict:
        import urllib.request
        req = urllib.request.Request(
            spec.url or "",
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=spec.timeout_ms / 1000.0) as resp:
            body = resp.read().decode()
        return json.loads(body) if body else {"claim": False}
    return await asyncio.to_thread(_run)


async def _invoke_builtin(spec: PluginSpec, payload: dict) -> dict:
    fn = _builtin_registry.get(spec.id or spec.name)
    if fn is None:
        raise KeyError(f"no builtin plugin registered: {spec.id or spec.name}")
    return await fn(payload)


def _coerce(out: dict, name: str, elapsed_ms: float) -> PluginClaim:
    if not isinstance(out, dict):
        return PluginClaim(plugin=name, elapsed_ms=elapsed_ms)
    blocks = out.get("blocks")
    if blocks is not None and not isinstance(blocks, list):
        blocks = None
    return PluginClaim(
        claim=bool(out.get("claim")),
        action=str(out.get("action") or ""),
        text=str(out.get("text") or ""),
        blocks=blocks,
        expects_update=bool(out.get("expects_update")),
        update_token=str(out.get("update_token") or ""),
        await_key=str(out.get("await_key") or ""),
        ttl_ms=int(out.get("ttl_ms", 0) or 0),
        plugin=name,
        elapsed_ms=elapsed_ms,
        error=str(out.get("error") or ""),
    )
