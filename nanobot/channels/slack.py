"""Slack channel implementation — Socket Mode or HTTP Events API."""

import asyncio
import hashlib
import hmac
import json
import re
import time
from typing import Any

from aiohttp import web
from loguru import logger
from pydantic import Field
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.socket_mode.response import SocketModeResponse
from slack_sdk.socket_mode.websockets import SocketModeClient
from slack_sdk.web.async_client import AsyncWebClient
from slackify_markdown import slackify_markdown

from nanobot.bus.events import OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.base import BaseChannel
from nanobot.config.schema import Base
from nanobot.hooks import InboundEvent, Trace
from nanobot.hooks.plugin import load_all as _load_plugins, run_pipeline

# Slack rejects signed requests older than 5 minutes (replay-attack mitigation).
_SLACK_SIG_MAX_AGE_SEC = 60 * 5


class SlackDMConfig(Base):
    """Slack DM policy configuration."""

    enabled: bool = True
    policy: str = "open"
    allow_from: list[str] = Field(default_factory=list)


class SlackConfig(Base):
    """Slack channel configuration."""

    enabled: bool = False
    mode: str = "socket"  # "socket" or "http"
    webhook_path: str = "/slack/events"
    http_host: str = "0.0.0.0"
    http_port: int = 3000
    signing_secret: str = ""  # required for mode="http" — verifies Slack request signatures
    bot_token: str = ""
    app_token: str = ""
    user_token_read_only: bool = True
    reply_in_thread: bool = True
    react_emoji: str = "eyes"
    done_emoji: str = "white_check_mark"
    allow_from: list[str] = Field(default_factory=list)
    group_policy: str = "mention"
    group_allow_from: list[str] = Field(default_factory=list)
    dm: SlackDMConfig = Field(default_factory=SlackDMConfig)


class SlackChannel(BaseChannel):
    """Slack channel using Socket Mode."""

    name = "slack"
    display_name = "Slack"
    _SLACK_ID_RE = re.compile(r"^[CDGUW][A-Z0-9]{2,}$")
    _SLACK_CHANNEL_REF_RE = re.compile(r"^<#([A-Z0-9]+)(?:\|[^>]+)?>$")
    _SLACK_USER_REF_RE = re.compile(r"^<@([A-Z0-9]+)(?:\|[^>]+)?>$")

    @classmethod
    def default_config(cls) -> dict[str, Any]:
        return SlackConfig().model_dump(by_alias=True)

    def __init__(self, config: Any, bus: MessageBus):
        if isinstance(config, dict):
            config = SlackConfig.model_validate(config)
        super().__init__(config, bus)
        self.config: SlackConfig = config
        self._web_client: AsyncWebClient | None = None
        self._socket_client: SocketModeClient | None = None
        self._bot_user_id: str | None = None
        self._target_cache: dict[str, str] = {}
        self._http_runner: web.AppRunner | None = None
        self._http_site: web.TCPSite | None = None
        self._seen_event_ids: dict[str, float] = {}
        # Plugin async-update registry: update_token -> (chat_id, ts, expires_at)
        self._pending_updates: dict[str, tuple[str, str, float]] = {}
        self._pending_update_ttl_s: float = 3600.0  # 1 hour

    async def start(self) -> None:
        """Start the Slack client — Socket Mode or HTTP Events API."""
        if not self.config.bot_token:
            logger.error("Slack bot token not configured")
            return

        mode = (self.config.mode or "socket").lower()

        if mode == "socket":
            if not self.config.app_token:
                logger.error("Slack app_token required for socket mode")
                return
        elif mode == "http":
            if not self.config.signing_secret:
                logger.error("Slack signing_secret required for http mode")
                return
        else:
            logger.error("Unsupported Slack mode: {}", self.config.mode)
            return

        self._running = True
        self._web_client = AsyncWebClient(token=self.config.bot_token)

        # Load plugin chain from workspace/hooks/plugins.yaml
        try:
            _load_plugins()
        except Exception as e:
            logger.warning("Failed to load plugins: {}", e)

        # Resolve bot user ID for mention handling (both modes need this)
        try:
            auth = await self._web_client.auth_test()
            self._bot_user_id = auth.get("user_id")
            logger.info("Slack bot connected as {}", self._bot_user_id)
        except Exception as e:
            logger.warning("Slack auth_test failed: {}", e)

        if mode == "socket":
            await self._start_socket_mode()
        else:
            await self._start_http_mode()

    async def _start_socket_mode(self) -> None:
        self._socket_client = SocketModeClient(
            app_token=self.config.app_token,
            web_client=self._web_client,
        )
        self._socket_client.socket_mode_request_listeners.append(self._on_socket_request)

        logger.info("Starting Slack Socket Mode client...")
        await self._socket_client.connect()

        while self._running:
            await asyncio.sleep(1)

    async def _start_http_mode(self) -> None:
        app = web.Application()
        app.router.add_post(self.config.webhook_path, self._handle_http_request)
        app.router.add_post("/update", self._handle_update_callback)

        self._http_runner = web.AppRunner(app)
        await self._http_runner.setup()
        self._http_site = web.TCPSite(
            self._http_runner,
            host=self.config.http_host,
            port=self.config.http_port,
        )
        await self._http_site.start()
        logger.info(
            "Slack HTTP Events API listening on {}:{}{}",
            self.config.http_host,
            self.config.http_port,
            self.config.webhook_path,
        )

        while self._running:
            await asyncio.sleep(1)

    async def stop(self) -> None:
        """Stop the Slack client."""
        self._running = False
        if self._socket_client:
            try:
                await self._socket_client.close()
            except Exception as e:
                logger.warning("Slack socket close failed: {}", e)
            self._socket_client = None
        if self._http_site:
            try:
                await self._http_site.stop()
            except Exception as e:
                logger.warning("Slack HTTP site stop failed: {}", e)
            self._http_site = None
        if self._http_runner:
            try:
                await self._http_runner.cleanup()
            except Exception as e:
                logger.warning("Slack HTTP runner cleanup failed: {}", e)
            self._http_runner = None

    async def send(self, msg: OutboundMessage) -> None:
        """Send a message through Slack."""
        if not self._web_client:
            logger.warning("Slack client not running")
            return
        # Drop sentinel no-reply responses. The bot's memory sometimes instructs
        # it to emit `NO_REPLY` / `HEARTBEAT_OK` as a "silent" signal; nanobot
        # has no runtime convention for these, so without this filter they'd
        # post literally to Slack.
        content_stripped = (msg.content or "").strip()
        if content_stripped.upper() in ("NO_REPLY", "HEARTBEAT_OK") and not (msg.media or []):
            logger.debug("Slack send: dropping sentinel content {!r}", content_stripped)
            return
        try:
            target_chat_id = await self._resolve_target_chat_id(msg.chat_id)
            slack_meta = msg.metadata.get("slack", {}) if msg.metadata else {}
            thread_ts = slack_meta.get("thread_ts")
            channel_type = slack_meta.get("channel_type")
            origin_chat_id = str((slack_meta.get("event", {}) or {}).get("channel") or msg.chat_id)
            # Slack DMs don't use threads; channel/group replies may keep thread_ts.
            thread_ts_param = (
                thread_ts
                if thread_ts and channel_type != "im" and target_chat_id == origin_chat_id
                else None
            )

            # Slack rejects empty text payloads. Keep media-only messages media-only,
            # but send a single blank message when the bot has no text or files to send.
            if msg.content or not (msg.media or []):
                await self._web_client.chat_postMessage(
                    channel=target_chat_id,
                    text=self._to_mrkdwn(msg.content) if msg.content else " ",
                    thread_ts=thread_ts_param,
                )

            for media_path in msg.media or []:
                try:
                    await self._web_client.files_upload_v2(
                        channel=target_chat_id,
                        file=media_path,
                        thread_ts=thread_ts_param,
                    )
                except Exception as e:
                    logger.error("Failed to upload file {}: {}", media_path, e)

            # Update reaction emoji when the final (non-progress) response is sent
            if not (msg.metadata or {}).get("_progress"):
                event = slack_meta.get("event", {})
                await self._update_react_emoji(origin_chat_id, event.get("ts"))

        except Exception as e:
            logger.error("Error sending Slack message: {}", e)
            raise

    async def _resolve_target_chat_id(self, target: str) -> str:
        """Resolve human-friendly Slack targets to concrete IDs when needed."""
        if not self._web_client:
            return target

        target = target.strip()
        if not target:
            return target

        if match := self._SLACK_CHANNEL_REF_RE.fullmatch(target):
            return match.group(1)
        if match := self._SLACK_USER_REF_RE.fullmatch(target):
            return await self._open_dm_for_user(match.group(1))
        if self._SLACK_ID_RE.fullmatch(target):
            if target.startswith(("U", "W")):
                return await self._open_dm_for_user(target)
            return target

        if target.startswith("#"):
            return await self._resolve_channel_name(target[1:])
        if target.startswith("@"):
            return await self._resolve_user_handle(target[1:])

        try:
            return await self._resolve_channel_name(target)
        except ValueError:
            return await self._resolve_user_handle(target)

    async def _resolve_channel_name(self, name: str) -> str:
        normalized = self._normalize_target_name(name)
        if not normalized:
            raise ValueError("Slack target channel name is empty")

        cache_key = f"channel:{normalized}"
        if cache_key in self._target_cache:
            return self._target_cache[cache_key]

        cursor: str | None = None
        while True:
            response = await self._web_client.conversations_list(
                types="public_channel,private_channel",
                exclude_archived=True,
                limit=200,
                cursor=cursor,
            )
            for channel in response.get("channels", []):
                if self._normalize_target_name(str(channel.get("name") or "")) == normalized:
                    channel_id = str(channel.get("id") or "")
                    if channel_id:
                        self._target_cache[cache_key] = channel_id
                        return channel_id
            cursor = ((response.get("response_metadata") or {}).get("next_cursor") or "").strip()
            if not cursor:
                break

        raise ValueError(
            f"Slack channel '{name}' was not found. Use a joined channel name like "
            f"'#general' or a concrete channel ID."
        )

    async def _resolve_user_handle(self, handle: str) -> str:
        normalized = self._normalize_target_name(handle)
        if not normalized:
            raise ValueError("Slack target user handle is empty")

        cache_key = f"user:{normalized}"
        if cache_key in self._target_cache:
            return self._target_cache[cache_key]

        cursor: str | None = None
        while True:
            response = await self._web_client.users_list(limit=200, cursor=cursor)
            for member in response.get("members", []):
                if self._member_matches_handle(member, normalized):
                    user_id = str(member.get("id") or "")
                    if not user_id:
                        continue
                    dm_id = await self._open_dm_for_user(user_id)
                    self._target_cache[cache_key] = dm_id
                    return dm_id
            cursor = ((response.get("response_metadata") or {}).get("next_cursor") or "").strip()
            if not cursor:
                break

        raise ValueError(
            f"Slack user '{handle}' was not found. Use '@name' or a concrete DM/channel ID."
        )

    async def _open_dm_for_user(self, user_id: str) -> str:
        response = await self._web_client.conversations_open(users=user_id)
        channel_id = str(((response.get("channel") or {}).get("id")) or "")
        if not channel_id:
            raise ValueError(f"Slack DM target for user '{user_id}' could not be opened.")
        return channel_id

    @staticmethod
    def _normalize_target_name(value: str) -> str:
        return value.strip().lstrip("#@").lower()

    @classmethod
    def _member_matches_handle(cls, member: dict[str, Any], normalized: str) -> bool:
        profile = member.get("profile") or {}
        candidates = {
            str(member.get("name") or ""),
            str(profile.get("display_name") or ""),
            str(profile.get("display_name_normalized") or ""),
            str(profile.get("real_name") or ""),
            str(profile.get("real_name_normalized") or ""),
        }
        return normalized in {cls._normalize_target_name(candidate) for candidate in candidates if candidate}

    async def _on_socket_request(
        self,
        client: SocketModeClient,
        req: SocketModeRequest,
    ) -> None:
        """Handle incoming Socket Mode requests."""
        if req.type != "events_api":
            return

        # Acknowledge right away
        await client.send_socket_mode_response(
            SocketModeResponse(envelope_id=req.envelope_id)
        )

        await self._dispatch_event_callback(req.payload or {}, self._begin_trace(req.payload or {}))

    async def _handle_http_request(self, request: web.Request) -> web.Response:
        """Handle incoming Slack HTTP Events API requests."""
        raw_body = await request.read()

        if not self._verify_slack_signature(request, raw_body):
            logger.warning("Slack HTTP request signature verification failed")
            return web.Response(status=401, text="invalid signature")

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as e:
            logger.warning("Slack HTTP request body parse failed: {}", e)
            return web.Response(status=400, text="bad json")

        payload_type = payload.get("type")

        # Slack URL verification handshake
        if payload_type == "url_verification":
            return web.json_response({"challenge": payload.get("challenge", "")})

        if payload_type == "event_callback":
            # Dedupe: Slack retries on timeout; event_id is stable across retries.
            event_id = payload.get("event_id")
            if event_id and self._is_duplicate_event(event_id):
                return web.Response(status=200, text="ok")

            # Build a Trace and a channel-agnostic event for the hook pipeline.
            trace = self._begin_trace(payload)

            # Ack immediately (Slack requires <3s); process in background.
            asyncio.create_task(self._dispatch_event_callback(payload, trace))
            return web.Response(status=200, text="ok")

        return web.Response(status=200, text="ok")

    def _verify_slack_signature(self, request: web.Request, body: bytes) -> bool:
        """Verify X-Slack-Signature per Slack's signed-request spec."""
        timestamp = request.headers.get("X-Slack-Request-Timestamp", "")
        signature = request.headers.get("X-Slack-Signature", "")
        if not timestamp or not signature:
            return False
        try:
            ts_int = int(timestamp)
        except ValueError:
            return False
        if abs(time.time() - ts_int) > _SLACK_SIG_MAX_AGE_SEC:
            return False

        basestring = b"v0:" + timestamp.encode("utf-8") + b":" + body
        mac = hmac.new(
            self.config.signing_secret.encode("utf-8"),
            basestring,
            hashlib.sha256,
        ).hexdigest()
        expected = f"v0={mac}"
        return hmac.compare_digest(expected, signature)

    def _begin_trace(self, payload: dict[str, Any]) -> Trace:
        """Construct a Trace from a raw Slack event_callback payload."""
        event = payload.get("event") or {}
        return Trace(
            event_id=payload.get("event_id", ""),
            channel="slack",
            chat_id=event.get("channel", ""),
            user_id=event.get("user", ""),
            channel_type=event.get("channel_type", ""),
            text_len=len(event.get("text") or ""),
        )

    def _make_inbound_event(self, payload: dict[str, Any]) -> InboundEvent:
        """Lower a Slack event_callback payload to a channel-agnostic InboundEvent."""
        event = payload.get("event") or {}
        return InboundEvent(
            event_id=payload.get("event_id", ""),
            channel="slack",
            chat_id=event.get("channel", ""),
            user_id=event.get("user", ""),
            text=event.get("text") or "",
            channel_type=event.get("channel_type", ""),
            ts=event.get("ts", ""),
            event_type=event.get("type", ""),
            subtype=event.get("subtype"),
            thread_ts=event.get("thread_ts"),
            files=event.get("files") or [],
            raw=payload,
        )

    def _gc_pending_updates(self) -> None:
        """Drop expired entries from the pending-update registry."""
        now = time.time()
        expired = [t for t, (_, _, exp) in self._pending_updates.items() if exp <= now]
        for t in expired:
            self._pending_updates.pop(t, None)

    def _register_pending_update(self, token: str, chat_id: str, ts: str) -> None:
        self._gc_pending_updates()
        self._pending_updates[token] = (
            chat_id,
            ts,
            time.time() + self._pending_update_ttl_s,
        )

    async def _handle_update_callback(self, request: web.Request) -> web.Response:
        """Plugin callback endpoint: POST /update with
        {token, text, blocks?}. Looks up the token → (chat_id, ts) and
        edits the message in place."""
        try:
            body = await request.json()
        except Exception:
            return web.Response(status=400, text="bad json")
        token = str(body.get("token") or "")
        text = str(body.get("text") or "")
        blocks = body.get("blocks")
        if blocks is not None and not isinstance(blocks, list):
            blocks = None
        if not token:
            return web.Response(status=400, text="missing token")
        self._gc_pending_updates()
        entry = self._pending_updates.get(token)
        if not entry:
            return web.Response(status=404, text="unknown token")
        chat_id, ts, _ = entry
        extra = {"blocks": blocks} if blocks else {}
        try:
            await self._web_client.chat_update(
                channel=chat_id, ts=ts, text=text or ":grey_question:", **extra
            )
        except Exception as e:
            logger.warning("update callback chat_update failed: {}", e)
            return web.Response(status=500, text=f"chat_update failed: {e}")
        # Keep token alive; plugins may post multiple progress updates.
        return web.Response(status=200, text="ok")

    async def _update_or_post(
        self,
        chat_id: str,
        ts: str | None,
        text: str,
        thread_ts: str | None,
        blocks: list[dict] | None = None,
    ) -> None:
        """Edit an existing bot message in place, or post fresh if we don't
        have a ts (placeholder send failed). Either way, end state matches.
        `text` is always sent (used as Slack notification/accessibility
        fallback); `blocks`, when present, render the visible body."""
        extra = {"blocks": blocks} if blocks else {}
        if ts:
            try:
                await self._web_client.chat_update(
                    channel=chat_id, ts=ts, text=text, **extra
                )
                return
            except Exception as e:
                logger.warning("chat_update failed, falling back to postMessage: {}", e)
        try:
            await self._web_client.chat_postMessage(
                channel=chat_id, text=text, thread_ts=thread_ts, **extra
            )
        except Exception as e:
            logger.warning("chat_postMessage (fallback) failed: {}", e)

    async def _react_add(self, chat_id: str, ts: str, name: str) -> None:
        """Add a reaction emoji (best-effort, errors swallowed)."""
        if not self._web_client or not ts or not name:
            return
        try:
            await self._web_client.reactions_add(channel=chat_id, name=name, timestamp=ts)
        except Exception as e:
            logger.debug("reactions_add {} failed: {}", name, e)

    async def _react_remove(self, chat_id: str, ts: str, name: str) -> None:
        """Remove a reaction emoji (best-effort, errors swallowed)."""
        if not self._web_client or not ts or not name:
            return
        try:
            await self._web_client.reactions_remove(channel=chat_id, name=name, timestamp=ts)
        except Exception as e:
            logger.debug("reactions_remove {} failed: {}", name, e)

    def _plugin_ctx(self, event: InboundEvent) -> dict[str, Any]:
        """Runtime + policy context passed to the plugin pipeline on each event.

        Enrichment happens here (intake-baked): derived fields like
        `mention_type` are computed once by the adapter rather than by a
        separate pipeline phase. Plugins read them off ctx.
        """
        if event.channel_type == "im":
            mention_type = "dm"
        elif "<@" in event.text:
            mention_type = "at_mention"
        else:
            mention_type = "plain"
        return {
            "bot_user_id": self._bot_user_id or "",
            "group_policy": self.config.group_policy,
            "group_allow_from": list(self.config.group_allow_from or []),
            "dm_enabled": bool(self.config.dm.enabled),
            "dm_policy": self.config.dm.policy,
            "dm_allow_from": list(self.config.dm.allow_from or []),
            "mention_type": mention_type,
            "tags": {},
        }

    def _is_duplicate_event(self, event_id: str) -> bool:
        """Track seen event_ids to drop Slack retries. Evicts entries older than 10 min."""
        now = time.time()
        # Opportunistic cleanup
        if len(self._seen_event_ids) > 1024:
            cutoff = now - 600
            self._seen_event_ids = {
                eid: t for eid, t in self._seen_event_ids.items() if t >= cutoff
            }
        if event_id in self._seen_event_ids:
            return True
        self._seen_event_ids[event_id] = now
        return False

    async def _dispatch_event_callback(
        self,
        payload: dict[str, Any],
        trace: Trace | None = None,
    ) -> None:
        """Shared event-dispatch pipeline for both Socket Mode and HTTP.

        All routing happens in the plugin pipeline. Plugins in
        `workspace/hooks/plugins/` (ordered by `plugins.yaml`) inspect
        the event and return one of:
          action: drop    — silently ignore
          action: respond — post plugin-provided text/blocks
          action: agent   — hand off to the adapter's agent/LLM path
        First plugin to claim wins. The agent catch-all is last.
        """
        event = payload.get("event") or {}
        if trace is not None:
            trace.attach(event_type=event.get("type"), subtype=event.get("subtype"))

        inbound = self._make_inbound_event(payload)
        ctx = self._plugin_ctx(inbound)
        event_ts = event.get("ts") or ""
        thread_ts = event.get("thread_ts")

        update_endpoint = f"http://localhost:{self.config.http_port}/update"
        claim = await run_pipeline(inbound, ctx, update_endpoint=update_endpoint)

        if not claim.claim:
            # Agent plugin is registered as catch-all; reaching here means
            # it wasn't configured or errored out. Log and drop silently.
            logger.warning("plugin pipeline returned no claim for event {}", inbound.event_id)
            if trace is not None:
                trace.finalize("deny:no_claim")
            return

        if claim.action == "drop":
            if trace is not None:
                trace.attach(plugin=claim.plugin, plugin_elapsed_ms=claim.elapsed_ms)
                trace.finalize(f"plugin:{claim.plugin}:drop")
            return

        if claim.action == "respond":
            # :eyes: signals "we're working on it" while the plugin result posts.
            await self._react_add(inbound.chat_id, event_ts, self.config.react_emoji)
            extra = {"blocks": claim.blocks} if claim.blocks else {}
            posted_ts: str | None = None
            try:
                resp = await self._web_client.chat_postMessage(
                    channel=inbound.chat_id,
                    text=claim.text,
                    thread_ts=thread_ts,
                    **extra,
                )
                posted_ts = resp.get("ts")
            except Exception as e:
                logger.warning(
                    "plugin {} chat_postMessage failed: {}", claim.plugin, e
                )
            if claim.expects_update and claim.update_token and posted_ts:
                self._register_pending_update(
                    claim.update_token, inbound.chat_id, posted_ts,
                )
            await self._react_remove(inbound.chat_id, event_ts, self.config.react_emoji)
            if self.config.done_emoji and not claim.expects_update:
                await self._react_add(inbound.chat_id, event_ts, self.config.done_emoji)
            if trace is not None:
                trace.attach(plugin=claim.plugin, plugin_elapsed_ms=claim.elapsed_ms)
                trace.finalize(f"plugin:{claim.plugin}:respond")
            return

        if claim.action == "agent":
            await self._react_add(inbound.chat_id, event_ts, self.config.react_emoji)
            if trace is not None:
                trace.attach(plugin=claim.plugin, plugin_elapsed_ms=claim.elapsed_ms)
                trace.finalize(f"plugin:{claim.plugin}:agent")
            text = self._strip_bot_mention(inbound.text)
            # Surface file attachments to the LLM so it knows they exist and
            # can feed the URLs to whatever skill handles them (image-vision,
            # etc). Without this, the LLM sees only the text and assumes
            # nothing was attached.
            if inbound.files:
                lines = []
                for f in inbound.files:
                    url = f.get("url_private") or f.get("url_private_download") or ""
                    if not url:
                        continue
                    mt = f.get("mimetype") or "unknown"
                    name = f.get("name") or ""
                    lines.append(f"- [{mt}] {name}: {url}")
                if lines:
                    text = (
                        f"{text.strip()}\n\n"
                        "[Attachments — fetch via curl with "
                        "`Authorization: Bearer $SLACK_BOT_TOKEN`]\n"
                        + "\n".join(lines)
                    ).strip()
            agent_thread_ts = thread_ts
            if self.config.reply_in_thread and not agent_thread_ts:
                agent_thread_ts = event.get("ts")
            session_key = (
                f"slack:{inbound.chat_id}:{agent_thread_ts}"
                if agent_thread_ts and inbound.channel_type != "im"
                else None
            )
            try:
                await self._handle_message(
                    sender_id=inbound.user_id,
                    chat_id=inbound.chat_id,
                    content=text,
                    metadata={
                        "slack": {
                            "event": event,
                            "thread_ts": agent_thread_ts,
                            "channel_type": inbound.channel_type,
                        },
                    },
                    session_key=session_key,
                )
            except Exception:
                logger.exception("Error handling Slack message from {}", inbound.user_id)
            return

        logger.warning(
            "plugin {} returned unsupported action '{}', dropping",
            claim.plugin, claim.action,
        )
        if trace is not None:
            trace.attach(plugin=claim.plugin, plugin_elapsed_ms=claim.elapsed_ms)
            trace.finalize(f"plugin:{claim.plugin}:unknown_action")

    async def _update_react_emoji(self, chat_id: str, ts: str | None) -> None:
        """Remove the in-progress reaction and optionally add a done reaction."""
        if not self._web_client or not ts:
            return
        try:
            await self._web_client.reactions_remove(
                channel=chat_id,
                name=self.config.react_emoji,
                timestamp=ts,
            )
        except Exception as e:
            logger.debug("Slack reactions_remove failed: {}", e)
        if self.config.done_emoji:
            try:
                await self._web_client.reactions_add(
                    channel=chat_id,
                    name=self.config.done_emoji,
                    timestamp=ts,
                )
            except Exception as e:
                logger.debug("Slack done reaction failed: {}", e)

    def _is_allowed(self, sender_id: str, chat_id: str, channel_type: str) -> bool:
        if channel_type == "im":
            if not self.config.dm.enabled:
                return False
            if self.config.dm.policy == "allowlist":
                return sender_id in self.config.dm.allow_from
            return True

        # Group / channel messages
        if self.config.group_policy == "allowlist":
            return chat_id in self.config.group_allow_from
        return True

    def _should_respond_in_channel(self, event_type: str, text: str, chat_id: str) -> bool:
        if self.config.group_policy == "open":
            return True
        if self.config.group_policy == "mention":
            if event_type == "app_mention":
                return True
            return self._bot_user_id is not None and f"<@{self._bot_user_id}>" in text
        if self.config.group_policy == "allowlist":
            return chat_id in self.config.group_allow_from
        return False

    def _strip_bot_mention(self, text: str) -> str:
        if not text or not self._bot_user_id:
            return text
        return re.sub(rf"<@{re.escape(self._bot_user_id)}>\s*", "", text).strip()

    _TABLE_RE = re.compile(r"(?m)^\|.*\|$(?:\n\|[\s:|-]*\|$)(?:\n\|.*\|$)*")
    _CODE_FENCE_RE = re.compile(r"```[\s\S]*?```")
    _INLINE_CODE_RE = re.compile(r"`[^`]+`")
    _LEFTOVER_BOLD_RE = re.compile(r"\*\*(.+?)\*\*")
    _LEFTOVER_HEADER_RE = re.compile(r"^#{1,6}\s+(.+)$", re.MULTILINE)
    _BARE_URL_RE = re.compile(r"(?<![|<])(https?://\S+)")

    @classmethod
    def _to_mrkdwn(cls, text: str) -> str:
        """Convert Markdown to Slack mrkdwn, including tables."""
        if not text:
            return ""
        text = cls._TABLE_RE.sub(cls._convert_table, text)
        return cls._fixup_mrkdwn(slackify_markdown(text))

    @classmethod
    def _fixup_mrkdwn(cls, text: str) -> str:
        """Fix markdown artifacts that slackify_markdown misses."""
        code_blocks: list[str] = []

        def _save_code(m: re.Match) -> str:
            code_blocks.append(m.group(0))
            return f"\x00CB{len(code_blocks) - 1}\x00"

        text = cls._CODE_FENCE_RE.sub(_save_code, text)
        text = cls._INLINE_CODE_RE.sub(_save_code, text)
        text = cls._LEFTOVER_BOLD_RE.sub(r"*\1*", text)
        text = cls._LEFTOVER_HEADER_RE.sub(r"*\1*", text)
        text = cls._BARE_URL_RE.sub(lambda m: m.group(0).replace("&amp;", "&"), text)

        for i, block in enumerate(code_blocks):
            text = text.replace(f"\x00CB{i}\x00", block)
        return text

    @staticmethod
    def _convert_table(match: re.Match) -> str:
        """Convert a Markdown table to a Slack-readable list."""
        lines = [ln.strip() for ln in match.group(0).strip().splitlines() if ln.strip()]
        if len(lines) < 2:
            return match.group(0)
        headers = [h.strip() for h in lines[0].strip("|").split("|")]
        start = 2 if re.fullmatch(r"[|\s:\-]+", lines[1]) else 1
        rows: list[str] = []
        for line in lines[start:]:
            cells = [c.strip() for c in line.strip("|").split("|")]
            cells = (cells + [""] * len(headers))[: len(headers)]
            parts = [f"**{headers[i]}**: {cells[i]}" for i in range(len(headers)) if cells[i]]
            if parts:
                rows.append(" · ".join(parts))
        return "\n".join(rows)
