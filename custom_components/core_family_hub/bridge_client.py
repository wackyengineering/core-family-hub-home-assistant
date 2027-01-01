"""Outbound HTTP and Realtime client for the CORE bridge."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import json
from typing import Any

# Keep in sync with manifest.json without reading files on HA's event loop.
COMPANION_VERSION = "0.2.10"


class CoreBridgeError(Exception):
    """A recoverable CORE bridge error."""


class CoreBridgeAuthenticationError(CoreBridgeError):
    """The connector was revoked or is no longer valid."""


class CoreBridgePayloadTooLargeError(CoreBridgeError):
    """The gateway rejected the request body or URL size."""


class CoreBridgeClient:
    """Small dependency-free client using Home Assistant's aiohttp session."""

    def __init__(
        self,
        session: Any,
        bridge_url: str,
        connection_id: str | None = None,
        connector_secret: str | None = None,
        realtime_url: str | None = None,
        realtime_key: str | None = None,
        wake_topic: str | None = None,
    ) -> None:
        self._session = session
        self.bridge_url = bridge_url.rstrip("/")
        self.connection_id = connection_id
        self.connector_secret = connector_secret
        self.realtime_url = realtime_url
        self.realtime_key = realtime_key
        self.wake_topic = wake_topic

    async def _request(self, payload: dict[str, Any], authenticated: bool = True) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if authenticated:
            if not self.connection_id or not self.connector_secret:
                raise CoreBridgeAuthenticationError("CORE connector is not paired")
            headers["Authorization"] = f"Bearer {self.connector_secret}"
            headers["x-core-connection-id"] = self.connection_id
        try:
            async with self._session.post(
                self.bridge_url,
                json={**payload, "companionVersion": COMPANION_VERSION},
                headers=headers,
                timeout=30,
            ) as response:
                # Proxies frequently return a plain-text or HTML error page.
                if response.status in (413, 414):
                    raise CoreBridgePayloadTooLargeError(f"CORE bridge returned HTTP {response.status}")
                try:
                    body = await response.json()
                except (ValueError, json.JSONDecodeError):
                    body = {}
                if response.status in (401, 403):
                    raise CoreBridgeAuthenticationError(
                        str(body.get("error") or "CORE connector authentication failed")
                    )
                if response.status >= 400:
                    raise CoreBridgeError(
                        str(body.get("error") or f"CORE bridge returned HTTP {response.status}")
                    )
                if not isinstance(body, dict):
                    raise CoreBridgeError("CORE bridge returned an invalid response")
                return body
        except (CoreBridgeError, CoreBridgeAuthenticationError):
            raise
        # aiohttp can surface transient disconnects through several exception
        # families (including provider-specific ClientError subclasses). Wrap
        # every ordinary request failure so long-running coordinator workers
        # retry instead of silently terminating until the integration reloads.
        except Exception as err:
            raise CoreBridgeError(f"CORE bridge is unavailable: {err}") from err

    async def async_pair(
        self,
        pairing_code: str,
        protocol_version: int,
        home_assistant_version: str,
    ) -> dict[str, Any]:
        return await self._request(
            {
                "action": "pair",
                "pairingCode": pairing_code,
                "protocolVersion": protocol_version,
                "homeAssistantVersion": home_assistant_version,
            },
            authenticated=False,
        )

    async def async_heartbeat(
        self,
        state_cursor: int,
        home_assistant_version: str,
        status: str = "connected",
        error: str | None = None,
    ) -> dict[str, Any]:
        return await self._request(
            {
                "action": "heartbeat",
                "stateCursor": state_cursor,
                "homeAssistantVersion": home_assistant_version,
                "status": status,
                "error": error,
            }
        )

    async def async_selection(self) -> dict[str, Any]:
        """Resolve the household selection before the first inventory upload."""
        return await self._request({"action": "selection"})

    async def async_reconcile(
        self,
        state_cursor: int,
        home_assistant_version: str,
        camera_session_ids: tuple[str, ...] = (),
    ) -> dict[str, Any]:
        """Refresh liveness and claim all durable bridge work in one request."""
        response = await self._request(
            {
                "action": "reconcile",
                **({"cameraSessionIds": list(camera_session_ids)} if camera_session_ids else {}),
                "stateCursor": state_cursor,
                "homeAssistantVersion": home_assistant_version,
            }
        )
        commands = response.get("commands", [])
        requests = response.get("requests", [])
        candidates = response.get("candidates", [])
        if not isinstance(commands, list) or not isinstance(requests, list) or not isinstance(candidates, list):
            raise CoreBridgeError("CORE bridge returned invalid reconciliation work")
        leases = response.get("cameraLeases")
        if leases is not None and not isinstance(leases, list):
            raise CoreBridgeError("CORE bridge returned invalid camera leases")
        return {
            **({"cameraLeases": leases} if leases is not None else {}),
            **({"syncPaused": response["syncPaused"]} if "syncPaused" in response else {}),
            "visibleEntityIds": response.get("visibleEntityIds"),
            "refreshEntityIds": response.get("refreshEntityIds"),
            "previewEntityIds": response.get("previewEntityIds"),
            "commands": commands,
            "requests": requests,
            "candidates": candidates,
        }

    async def async_sync(
        self,
        entities: list[dict[str, Any]],
        state_cursor: int,
        full_snapshot: bool = False,
        snapshot_entity_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        return await self._request(
            {
                "action": "sync",
                "entities": entities,
                "stateCursor": state_cursor,
                "fullSnapshot": full_snapshot,
                "snapshotEntityIds": snapshot_entity_ids,
            }
        )

    async def async_pull_commands(self) -> list[dict[str, Any]]:
        response = await self._request({"action": "pull"})
        commands = response.get("commands", [])
        return commands if isinstance(commands, list) else []

    async def async_pull_camera_work(self) -> dict[str, list[dict[str, Any]]]:
        response = await self._request({"action": "camera-pull"})
        requests = response.get("requests", [])
        candidates = response.get("candidates", [])
        return {
            "requests": requests if isinstance(requests, list) else [],
            "candidates": candidates if isinstance(candidates, list) else [],
        }

    async def async_send_camera_signals(
        self, session_id: str, signals: list[dict[str, Any]]
    ) -> None:
        await self._request(
            {
                "action": "camera-signal",
                "cameraSessionId": session_id,
                "cameraSignals": signals,
            }
        )

    async def async_acknowledge_camera_candidates(self, candidate_ids: list[str]) -> None:
        if not candidate_ids:
            return
        await self._request(
            {
                "action": "camera-candidate-ack",
                "cameraCandidateIds": candidate_ids,
            }
        )

    async def async_acknowledge(
        self,
        command_id: str,
        success: bool,
        result: dict[str, Any] | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        await self._request(
            {
                "action": "ack",
                "commandId": command_id,
                "success": success,
                "result": result,
                "errorCode": error_code,
                "errorMessage": error_message,
            }
        )

    async def async_listen_for_command_wakeups(
        self,
        on_wakeup: Callable[[], Awaitable[None]],
        on_connected: Callable[[], Awaitable[None]],
        stop_event: asyncio.Event,
    ) -> None:
        """Wake on a public signal with an optional opaque command ID."""
        if not self.realtime_url or not self.realtime_key or not self.wake_topic:
            raise CoreBridgeError("CORE realtime wake-up configuration is incomplete")
        socket_url = f"{self.realtime_url}?apikey={self.realtime_key}&vsn=1.0.0"
        topic = f"realtime:{self.wake_topic}"
        async with self._session.ws_connect(socket_url, heartbeat=30, timeout=30) as socket:
            await socket.send_json(
                {
                    "topic": topic,
                    "event": "phx_join",
                    "payload": {
                        "config": {
                            "broadcast": {"ack": False, "self": False},
                            "presence": {"enabled": False},
                            "private": False,
                        }
                    },
                    "ref": "1",
                    "join_ref": "1",
                }
            )
            heartbeat_ref = 1
            join_confirmed = False
            while not stop_event.is_set():
                try:
                    message = await asyncio.wait_for(socket.receive(), timeout=25)
                except TimeoutError:
                    heartbeat_ref += 1
                    await socket.send_json(
                        {
                            "topic": "phoenix",
                            "event": "heartbeat",
                            "payload": {},
                            "ref": str(heartbeat_ref),
                            "join_ref": None,
                        }
                    )
                    continue
                if getattr(message, "type", None) in (8, 257, 258):
                    raise CoreBridgeError("CORE realtime connection closed")
                try:
                    payload = json.loads(message.data)
                except (TypeError, ValueError, json.JSONDecodeError):
                    continue
                if (
                    isinstance(payload, dict)
                    and payload.get("event") == "phx_reply"
                    and payload.get("ref") == "1"
                ):
                    reply = payload.get("payload")
                    if not isinstance(reply, dict) or reply.get("status") != "ok":
                        raise CoreBridgeError("CORE realtime channel join was rejected")
                    if not join_confirmed:
                        join_confirmed = True
                        await on_connected()
                    continue
                if (
                    isinstance(payload, dict)
                    and payload.get("topic") == topic
                    and payload.get("event") == "broadcast"
                    and isinstance(payload.get("payload"), dict)
                    and payload["payload"].get("event") == "command_ready"
                ):
                    await on_wakeup()
