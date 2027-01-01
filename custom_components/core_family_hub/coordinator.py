"""Lifecycle, state synchronization, and command execution for CORE."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timezone
import logging
from typing import Any

from homeassistant.const import EVENT_STATE_CHANGED, __version__ as HOME_ASSISTANT_VERSION
from homeassistant.components.camera.helper import get_camera_from_entity_id
from homeassistant.core import Event, HomeAssistant, State, callback
from homeassistant.helpers import area_registry as ar, device_registry as dr, entity_registry as er
from homeassistant.helpers.storage import Store
from webrtc_models import RTCIceCandidateInit

from .batching import selection_ids, state_batch_delay, take_pending_batch
from .bridge_client import (
    CoreBridgeAuthenticationError,
    CoreBridgeClient,
    CoreBridgeError,
    CoreBridgePayloadTooLargeError,
)
from .command_policy import UnsafeCommand, validate_command
from .const import (
    BRIDGE_RETRY_CAP_SECONDS,
    COMMAND_PULL_LIMIT,
    CAMERA_REQUEST_PULL_LIMIT,
    DISCONNECTED_RECOVERY_SECONDS,
    FULL_STATE_RECONCILIATION_SECONDS,
    MAX_STATE_BATCH,
    RECONCILIATION_SECONDS,
    STARTUP_RECONCILIATION_SECONDS,
    STATE_BATCH_SECONDS,
    STATE_RETRY_CAP_SECONDS,
    SUPPORTED_DOMAINS,
    TELEMETRY_BATCH_SECONDS,
    TELEMETRY_DOMAINS,
    TELEMETRY_RETRY_CAP_SECONDS,
)
from .entity_payload import inventory_payload, state_to_payload
from .entity_filter import entity_category_value, should_sync_entity

_LOGGER = logging.getLogger(__name__)
STORE_VERSION = 1


def _command_has_expired(command: dict[str, Any]) -> bool:
    """The queue supplies an absolute deadline for each individual action."""
    try:
        expiry = datetime.fromisoformat(str(command.get("expires_at")).replace("Z", "+00:00"))
        return expiry <= datetime.now(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return True


class CoreBridgeRuntime:
    """Maintain one outbound companion connection."""

    def __init__(self, hass: HomeAssistant, entry_id: str, client: CoreBridgeClient) -> None:
        self.hass = hass
        self.entry_id = entry_id
        self.client = client
        self._stop = asyncio.Event()
        self._bridge_wakeup = asyncio.Event()
        self._realtime_ready = asyncio.Event()
        self._state_wakeup = asyncio.Event()
        self._telemetry_wakeup = asyncio.Event()
        self._snapshot_wakeup = asyncio.Event()
        self._sync_lock = asyncio.Lock()
        self._sync_paused = False
        self._pause_generation = 0
        self._pending_states: dict[str, State] = {}
        self._pending_telemetry_states: dict[str, State] = {}
        self._visible_ids: frozenset[str] = frozenset()
        self._refresh_ids: set[str] = set()
        self._preview_wakeup = asyncio.Event()
        self._preview_ids: set[str] = set()
        self._selection_request = 0
        self._last_synced_payloads: dict[str, dict[str, Any]] = {}
        self._tasks: list[asyncio.Task[Any]] = []
        self._unsub_state: Callable[[], None] | None = None
        self._cursor = 0
        self._executed: dict[str, dict[str, Any]] = {}
        self._camera_sessions: dict[str, str] = {}
        self._camera_deadlines: dict[str, asyncio.TimerHandle] = {}
        self._camera_signal_locks: dict[str, asyncio.Lock] = {}
        self._store = Store(hass, STORE_VERSION, f"core_family_hub.{entry_id}")

    async def async_start(self) -> None:
        stored = await self._store.async_load() or {}
        self._cursor = int(stored.get("cursor", 0))
        self._executed = dict(stored.get("executed", {}))
        # A pre-0.2.9 bridge cannot distinguish inventory from state. Let HA
        # retry setup without posting anything if negotiation fails.
        selection = await self.client.async_selection()
        visible = selection_ids(selection.get("visibleEntityIds"))
        if selection.get("syncPaused") is True:
            self._pause_sync()
        elif visible is None or selection.get("syncPaused", False) is not False:
            raise CoreBridgeError("CORE did not return a valid entity selection")
        else:
            self._visible_ids = visible
        # Subscribe before the network snapshot so entities that finish loading
        # during startup cannot remain unavailable until their next manual state
        # change.
        self._unsub_state = self.hass.bus.async_listen(EVENT_STATE_CHANGED, self._state_changed)
        try:
            await self._async_full_sync()
        except Exception:
            self._unsub_state()
            self._unsub_state = None
            raise
        self._tasks = [
            self.hass.async_create_task(
                self._state_worker(
                    self._pending_states,
                    self._state_wakeup,
                    STATE_BATCH_SECONDS,
                    STATE_RETRY_CAP_SECONDS,
                )
            ),
            self.hass.async_create_task(
                self._state_worker(
                    self._pending_telemetry_states,
                    self._telemetry_wakeup,
                    TELEMETRY_BATCH_SECONDS,
                    TELEMETRY_RETRY_CAP_SECONDS,
                )
            ),
            self.hass.async_create_task(self._bridge_work_worker()),
            self.hass.async_create_task(self._preview_worker()),
            self.hass.async_create_task(self._realtime_worker()),
            self.hass.async_create_task(self._startup_reconciliation_worker()),
        ]
        self._bridge_wakeup.set()

    async def async_stop(self) -> None:
        self._stop.set()
        self._bridge_wakeup.set()
        self._state_wakeup.set()
        self._telemetry_wakeup.set()
        if self._unsub_state:
            self._unsub_state()
            self._unsub_state = None
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        for session_id in tuple(self._camera_sessions):
            self._close_camera(session_id)
        await self._save_store()

    def _close_camera(self, session_id: str) -> None:
        deadline = self._camera_deadlines.pop(session_id, None)
        if deadline:
            deadline.cancel()
        self._camera_signal_locks.pop(session_id, None)
        entity_id = self._camera_sessions.pop(session_id, None)
        if entity_id:
            try:
                get_camera_from_entity_id(self.hass, entity_id).close_webrtc_session(session_id)
            except Exception as err:  # Providers can disappear during shutdown.
                _LOGGER.warning("Could not close CORE camera session %s: %s", session_id, err)

    def _set_camera_deadline(self, session_id: str, expires_at: Any) -> bool:
        try:
            expiry = datetime.fromisoformat(str(expires_at).replace("Z", "+00:00"))
            remaining = (expiry - datetime.now(timezone.utc)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            remaining = 0
        if remaining <= 0:
            self._close_camera(session_id)
            return False
        previous = self._camera_deadlines.pop(session_id, None)
        if previous:
            previous.cancel()
        self._camera_deadlines[session_id] = asyncio.get_running_loop().call_later(
            remaining, self._close_camera, session_id
        )
        return True

    def _connector_revoked(self) -> None:
        _LOGGER.error("CORE connector was revoked; re-pair the integration")
        self._stop.set()
        self._bridge_wakeup.set()
        self._state_wakeup.set()
        self._telemetry_wakeup.set()
        self._preview_wakeup.set()
        self._snapshot_wakeup.set()
        for session_id in tuple(self._camera_sessions):
            self._close_camera(session_id)
        if self._unsub_state:
            self._unsub_state()
            self._unsub_state = None

    def _registries(self) -> tuple[Any, Any, Any]:
        return er.async_get(self.hass), dr.async_get(self.hass), ar.async_get(self.hass)

    def _payload_for_state(self, state: State) -> dict[str, Any] | None:
        entity_registry, device_registry, area_registry = self._registries()
        entity_entry = entity_registry.async_get(state.entity_id)
        if not should_sync_entity(state, entity_entry):
            return None
        device_entry = device_registry.async_get(entity_entry.device_id) if entity_entry and entity_entry.device_id else None
        area_id = (entity_entry.area_id if entity_entry else None) or (device_entry.area_id if device_entry else None)
        area_entry = area_registry.async_get_area(area_id) if area_id else None
        return state_to_payload(
            state,
            registry_entity_id=entity_entry.id if entity_entry else None,
            registry_device_id=entity_entry.device_id if entity_entry else None,
            area_id=area_id,
            area_name=area_entry.name if area_entry else None,
            entity_category=entity_category_value(entity_entry),
        )

    def _sync_payload(self, state: State) -> dict[str, Any] | None:
        payload = self._payload_for_state(state)
        if payload is None:
            return None
        return self._respect_selection({**payload, "syncMode": "visible"})

    def _respect_selection(self, payload: dict[str, Any]) -> dict[str, Any]:
        if payload.get("syncMode") == "visible" and (
            payload["entityId"] not in self._visible_ids or payload.get("entityCategory") == "diagnostic"
        ):
            return inventory_payload(payload)
        return payload

    def _pause_sync(self) -> None:
        """Discard stale readings while keeping the authenticated wake channel alive."""
        if self._sync_paused:
            return
        self._sync_paused = True
        self._pause_generation += 1
        self._selection_request += 1
        self._visible_ids = frozenset()
        self._pending_states.clear()
        self._pending_telemetry_states.clear()
        self._refresh_ids.clear()
        self._preview_ids.clear()
        self._last_synced_payloads.clear()
        self._state_wakeup.clear()
        self._telemetry_wakeup.clear()
        self._preview_wakeup.clear()
        self._snapshot_wakeup.clear()

    async def _post_states(self, payloads: list[dict[str, Any]], **options: Any) -> dict[str, Any] | None:
        """A pause invalidates all in-flight batches, including split snapshots."""
        if self._sync_paused or self._stop.is_set():
            return None
        generation = self._pause_generation
        try:
            result = await self.client.async_sync(payloads, self._cursor, **options)
        except CoreBridgeAuthenticationError:
            raise
        except CoreBridgeError:
            if generation != self._pause_generation:
                return None
            raise
        if generation != self._pause_generation:
            return None
        if result.get("syncPaused") is True:
            self._pause_sync()
            # Recheck once in case a resume wake arrived ahead of this reply.
            self._bridge_wakeup.set()
            return None
        return result

    async def _sync_batch(
        self, payloads: list[dict[str, Any]], snapshot_ids: list[str] | None = None,
    ) -> dict[str, Any] | None:
        """Split only explicit size failures. Never send an incomplete inventory."""
        # An owner can hide a device while an earlier chunk is in flight.
        # Check every dispatch, including retries after a size rejection.
        payloads = [self._respect_selection(payload) for payload in payloads]
        # A lost response or a failed later chunk does not mean the server
        # rolled back. Do not suppress a change back to the old value, or the
        # return of an entity the server may already have retired. The caller
        # restores these entries only after the whole upload succeeds.
        for payload in payloads:
            self._last_synced_payloads.pop(payload["entityId"], None)
        if snapshot_ids is not None:
            for missing_id in self._last_synced_payloads.keys() - set(snapshot_ids):
                del self._last_synced_payloads[missing_id]
        try:
            return await self._post_states(
                payloads,
                full_snapshot=snapshot_ids is not None,
                snapshot_entity_ids=snapshot_ids,
            )
        except CoreBridgePayloadTooLargeError:
            if snapshot_ids is not None and payloads:
                # A large inventory and the last batch may fit separately.
                # Never trim IDs to make the deletion check fit.
                if await self._sync_batch(payloads) is None:
                    return None
                return await self._sync_batch([], snapshot_ids)
            if len(payloads) <= 1:
                raise
            middle = len(payloads) // 2
            if await self._sync_batch(payloads[:middle]) is None:
                return None
            return await self._sync_batch(payloads[middle:])

    async def _async_full_sync(self) -> None:
        async with self._sync_lock:
            if self._sync_paused or self._stop.is_set():
                return
            payloads = [
                payload
                for state in self.hass.states.async_all()
                if state.domain in SUPPORTED_DOMAINS
                if (payload := self._sync_payload(state)) is not None
            ]
            changed_payloads = [
                payload
                for payload in payloads
                if self._last_synced_payloads.get(payload["entityId"]) != payload
            ]
            self._cursor += 1
            snapshot_entity_ids = [payload["entityId"] for payload in payloads]
            for offset in range(0, len(changed_payloads) or 1, MAX_STATE_BATCH):
                chunk = changed_payloads[offset : offset + MAX_STATE_BATCH]
                if offset + MAX_STATE_BATCH < len(changed_payloads):
                    if await self._sync_batch(chunk) is None:
                        return
                    continue
                self._selection_request += 1
                request = self._selection_request
                result = await self._sync_batch(chunk, snapshot_entity_ids)
                if result is None:
                    return
                self._apply_selection(request, result)
            self._last_synced_payloads = {
                payload["entityId"]: self._respect_selection(payload) for payload in payloads
            }
            await self._save_store()

    async def _startup_reconciliation_worker(self) -> None:
        """Refresh after startup, daily and immediately on resume, off the command path."""
        delay = STARTUP_RECONCILIATION_SECONDS
        failures = 0
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._snapshot_wakeup.wait(), delay)
            except TimeoutError:
                pass
            # A missed daily refresh can wait. A failed resume leaves even
            # quiet, visible devices without a fresh reading until we retry.
            resuming = self._snapshot_wakeup.is_set() or failures > 0
            self._snapshot_wakeup.clear()
            delay = FULL_STATE_RECONCILIATION_SECONDS
            try:
                await self._async_full_sync()
                failures = 0
            except CoreBridgeAuthenticationError:
                self._connector_revoked()
                return
            except CoreBridgeError as err:
                _LOGGER.warning("Could not reconcile CORE entity state: %s", err)
                if resuming:
                    failures += 1
                    delay = state_batch_delay(STARTUP_RECONCILIATION_SECONDS, failures, BRIDGE_RETRY_CAP_SECONDS)

    @callback
    def _state_changed(self, event: Event) -> None:
        if self._sync_paused:
            return
        state = event.data.get("new_state")
        if state is None or state.domain not in SUPPORTED_DOMAINS:
            return
        payload = self._sync_payload(state)
        if payload is None:
            return
        # A change during an upload can revert to the previous cached value.
        # Let the worker compare it with the newly acknowledged state.
        if not self._sync_lock.locked() and self._last_synced_payloads.get(state.entity_id) == payload:
            return
        self._queue_state(state)

    def _apply_selection(self, request: int, result: dict[str, Any]) -> None:
        # A late snapshot must not undo a newer Settings wake-up.
        if request != self._selection_request:
            return
        if result.get("syncPaused") is True:
            self._pause_sync()
            return
        selected = selection_ids(result.get("visibleEntityIds"))
        if selected is None:
            # Never broaden access or discard a valid selection on bad data.
            return
        if self._sync_paused:
            if result.get("syncPaused") is False:
                self._visible_ids = selected
                self._sync_paused = False
                self._snapshot_wakeup.set()
            return
        previous = self._visible_ids
        self._visible_ids = selected
        for entity_id in previous - selected:
            self._pending_states.pop(entity_id, None)
            self._pending_telemetry_states.pop(entity_id, None)
            self._refresh_ids.discard(entity_id)
            if cached := self._last_synced_payloads.get(entity_id):
                self._last_synced_payloads[entity_id] = inventory_payload(cached)

        # The server also marks a rapid hide/show even when the selected IDs
        # look identical. Fetch the value now, including for quiet sensors.
        refresh = selection_ids(result.get("refreshEntityIds")) or frozenset()
        for entity_id in (selected - previous) | (refresh & selected):
            self._refresh_ids.add(entity_id)
            if (state := self.hass.states.get(entity_id)) is not None:
                self._queue_state(state)

    def _queue_state(self, state: State, *, retry: bool = False) -> None:
        if state.entity_id not in self._visible_ids or (
            state.domain in TELEMETRY_DOMAINS and state.entity_id not in self._refresh_ids
        ):
            pending_states, wakeup = self._pending_telemetry_states, self._telemetry_wakeup
            other = self._pending_states
        else:
            pending_states, wakeup = self._pending_states, self._state_wakeup
            other = self._pending_telemetry_states
        if retry:
            # Keep a newer event even if its device class or priority changed.
            if state.entity_id in other:
                return
            pending_states.setdefault(state.entity_id, state)
        else:
            other.pop(state.entity_id, None)
            pending_states[state.entity_id] = state
        wakeup.set()

    async def _state_worker(
        self,
        pending_states: dict[str, State],
        wakeup: asyncio.Event,
        batch_seconds: float,
        retry_cap: float,
    ) -> None:
        failures = 0
        while not self._stop.is_set():
            await wakeup.wait()
            if self._stop.is_set():
                return
            # Each queue backs off independently. New events still coalesce,
            # but cannot bypass the delay or block commands and camera work.
            try:
                await asyncio.wait_for(self._stop.wait(), state_batch_delay(batch_seconds, failures, retry_cap))
                return
            except TimeoutError:
                pass
            try:
                async with self._sync_lock:
                    if self._stop.is_set():
                        return
                    wakeup.clear()
                    queued_states = take_pending_batch(pending_states, MAX_STATE_BATCH)
                    if pending_states:
                        wakeup.set()
                    # Resolve the latest values *after* any concurrent snapshot
                    # or upload has acknowledged its batch.
                    states = [
                        current
                        for queued in queued_states
                        if (current := self.hass.states.get(queued.entity_id)) is not None
                    ]
                    payloads = [
                        payload
                        for state in states
                        if (payload := self._sync_payload(state)) is not None
                        if state.entity_id in self._refresh_ids
                        or self._last_synced_payloads.get(state.entity_id) != payload
                    ]
                    if not payloads:
                        failures = 0
                        continue
                    refreshing = self._refresh_ids.intersection(p["entityId"] for p in payloads)
                    self._refresh_ids.difference_update(refreshing)
                    self._cursor += 1
                    try:
                        result = await self._sync_batch(payloads)
                    except CoreBridgeError:
                        self._refresh_ids.update(refreshing & self._visible_ids)
                        raise
                    failures = 0
                    if result is None:
                        continue
                    for payload in payloads:
                        entity_id = payload["entityId"]
                        self._last_synced_payloads[entity_id] = self._respect_selection(payload)
                    await self._save_store()
            except CoreBridgeAuthenticationError:
                self._connector_revoked()
                return
            except CoreBridgeError as err:
                _LOGGER.warning("Could not synchronize CORE entity state: %s", err)
                failures += 1
                for state in states:
                    self._queue_state(state, retry=True)

    async def _preview_worker(self) -> None:
        """Answer explicit owner requests once, independently of the state queues."""
        while not self._stop.is_set():
            await self._preview_wakeup.wait()
            self._preview_wakeup.clear()
            while self._preview_ids and not self._sync_paused and not self._stop.is_set():
                entity_id = self._preview_ids.pop()
                if entity_id in self._visible_ids:
                    continue
                state = self.hass.states.get(entity_id)
                payload = self._payload_for_state(state) if state is not None else None
                if payload is None or payload.get("entityCategory") is not None:
                    continue
                try:
                    # Do not replace the metadata cache or subscribe to events.
                    # An expired request is also rejected by the database.
                    await self._post_states([{**payload, "syncMode": "preview"}])
                except CoreBridgeAuthenticationError:
                    self._connector_revoked()
                    return
                except CoreBridgeError as err:
                    _LOGGER.warning("Could not refresh CORE entity preview: %s", err)

    async def _bridge_work_worker(self) -> None:
        """Claim queued work after a Realtime wake-up or bounded reconciliation."""
        retry_seconds = 30
        while not self._stop.is_set():
            try:
                reconcile_seconds = (
                    RECONCILIATION_SECONDS
                    if self._realtime_ready.is_set() and not self._camera_sessions
                    else DISCONNECTED_RECOVERY_SECONDS
                )
                await asyncio.wait_for(self._bridge_wakeup.wait(), reconcile_seconds)
            except TimeoutError:
                pass
            self._bridge_wakeup.clear()
            try:
                while not self._stop.is_set():
                    session_ids = tuple(self._camera_sessions)
                    self._selection_request += 1
                    request = self._selection_request
                    work = await self.client.async_reconcile(self._cursor, HOME_ASSISTANT_VERSION, session_ids)
                    if self._stop.is_set():
                        return
                    if request != self._selection_request:
                        # A concurrent snapshot may have superseded this reply.
                        # Pick up any outstanding refresh/preview on the next
                        # iteration, after delivering already claimed commands.
                        self._bridge_wakeup.set()
                    else:
                        self._apply_selection(request, work)
                        previews = selection_ids(work.get("previewEntityIds"))
                        if not self._sync_paused and previews is not None:
                            self._preview_ids = set(previews - self._visible_ids)
                            if self._preview_ids:
                                self._preview_wakeup.set()
                    if "cameraLeases" in work:
                        leases = {row["id"]: row.get("expiresAt") for row in work["cameraLeases"]}
                        for session_id in session_ids:
                            if session_id in self._camera_sessions:
                                self._set_camera_deadline(session_id, leases.get(session_id))
                    commands = work["commands"]
                    camera_requests = work["requests"]
                    camera_candidates = work["candidates"]
                    for command in commands:
                        if self._stop.is_set():
                            return
                        await self._execute_command(command)
                    for camera_request in camera_requests:
                        if self._stop.is_set():
                            return
                        await self._execute_camera_request(camera_request)
                    await self._execute_camera_candidates(camera_candidates)
                    if (
                        len(commands) < COMMAND_PULL_LIMIT
                        and len(camera_requests) < CAMERA_REQUEST_PULL_LIMIT
                        and len(camera_candidates) < 25
                    ):
                        break
                retry_seconds = 30
                continue
            except CoreBridgeAuthenticationError:
                self._connector_revoked()
                return
            except CoreBridgeError as err:
                _LOGGER.warning("Could not reconcile CORE bridge work: %s", err)
            except Exception as err:  # Provider integrations expose integration-specific failures.
                _LOGGER.exception("Unexpected CORE bridge worker failure: %s", err)
            try:
                await asyncio.wait_for(self._stop.wait(), retry_seconds)
            except TimeoutError:
                self._bridge_wakeup.set()
            retry_seconds = min(retry_seconds * 2, BRIDGE_RETRY_CAP_SECONDS)

    async def _send_camera_signal(self, session_id: str, message: dict[str, Any]) -> None:
        lock = self._camera_signal_locks.setdefault(session_id, asyncio.Lock())
        async with lock:
            try:
                await self.client.async_send_camera_signals(session_id, [message])
            except CoreBridgeAuthenticationError:
                self._connector_revoked()
            except CoreBridgeError as err:
                _LOGGER.warning("Could not forward CORE camera signal %s: %s", session_id, err)

    async def _execute_camera_request(self, raw_request: dict[str, Any]) -> None:
        session_id = str(raw_request.get("id") or "")
        entity_id = str(raw_request.get("entityId") or "")
        action = str(raw_request.get("action") or "")
        try:
            if not session_id or not entity_id.startswith("camera.") or action not in {"offer", "close"}:
                raise ValueError("Camera session request is invalid")
            camera = get_camera_from_entity_id(self.hass, entity_id)
            if action == "close":
                self._close_camera(session_id)
                await self.client.async_send_camera_signals(
                    session_id,
                    [{"type": "error", "code": "session_closed", "message": "Camera session closed"}],
                )
                return

            offer = str(raw_request.get("offer") or "")
            if not offer.startswith("v=0"):
                raise ValueError("Camera WebRTC offer is invalid")
            state = self.hass.states.get(entity_id)
            if state is None or state.state == "unavailable":
                raise ValueError("Camera is unavailable in Home Assistant")
            if session_id in self._camera_sessions:
                return
            if len(self._camera_sessions) >= 12:
                raise ValueError("Household camera session limit reached")
            self._camera_sessions[session_id] = entity_id
            if not self._set_camera_deadline(session_id, raw_request.get("expiresAt")):
                raise ValueError("Camera session expired")

            @callback
            def send_message(message: Any) -> None:
                if session_id not in self._camera_sessions:
                    return
                self.hass.async_create_task(
                    self._send_camera_signal(session_id, message.as_dict()),
                    f"CORE camera signal {session_id}",
                )

            await camera.async_handle_async_webrtc_offer(offer, session_id, send_message)
            if session_id not in self._camera_sessions:
                camera.close_webrtc_session(session_id)
        except CoreBridgeAuthenticationError:
            self._connector_revoked()
        except Exception as err:  # Camera providers expose integration-specific errors.
            self._close_camera(session_id)
            message = str(err)[:500] or "Home Assistant could not start this camera"
            _LOGGER.warning("CORE camera session %s failed: %s", session_id, message)
            if session_id:
                try:
                    await self.client.async_send_camera_signals(
                        session_id,
                        [{"type": "error", "code": "webrtc_failed", "message": message}],
                    )
                except CoreBridgeAuthenticationError:
                    self._connector_revoked()
                except CoreBridgeError as acknowledge_error:
                    _LOGGER.warning("Could not report CORE camera failure %s: %s", session_id, acknowledge_error)

    async def _execute_camera_candidates(self, raw_candidates: list[dict[str, Any]]) -> None:
        acknowledged: list[str] = []
        for raw_candidate in raw_candidates:
            candidate_id = str(raw_candidate.get("id") or "")
            session_id = str(raw_candidate.get("sessionId") or "")
            entity_id = self._camera_sessions.get(session_id)
            try:
                if not candidate_id or not session_id or not entity_id:
                    raise ValueError("Camera candidate session is unavailable")
                candidate = RTCIceCandidateInit.from_dict(raw_candidate.get("candidate") or {})
                camera = get_camera_from_entity_id(self.hass, entity_id)
                await camera.async_on_webrtc_candidate(session_id, candidate)
            except Exception as err:
                _LOGGER.warning("CORE camera candidate %s failed: %s", candidate_id, err)
                if session_id:
                    await self._send_camera_signal(
                        session_id,
                        {"type": "error", "code": "candidate_failed", "message": str(err)[:500]},
                    )
            finally:
                if candidate_id:
                    acknowledged.append(candidate_id)
        if acknowledged:
            await self.client.async_acknowledge_camera_candidates(acknowledged)

    async def _execute_command(self, raw_command: dict[str, Any]) -> None:
        command_id = str(raw_command.get("id") or "")
        record = self._executed.get(command_id)
        # A previous service in the claimed batch may have taken the remainder
        # of this command's lease. Preserve a cached result for ACK retries.
        if record is None and _command_has_expired(raw_command):
            record = {
                "success": False,
                "errorCode": "command_expired",
                "errorMessage": "Command expired before execution",
            }
            self._executed[command_id] = record
            self._trim_executed()
        if record is None:
            try:
                command = validate_command(raw_command)
                await self.hass.services.async_call(
                    command.domain, command.service, command.service_data, blocking=True
                )
            except UnsafeCommand as err:
                record = {"success": False, "errorCode": "unsafe_command", "errorMessage": str(err)}
            except Exception as err:  # Home Assistant service exceptions vary by integration.
                _LOGGER.warning("CORE command %s failed: %s", command_id, err)
                record = {"success": False, "errorCode": "service_failed", "errorMessage": str(err)[:500]}
            else:
                observed = self.hass.states.get(command.service_data["entity_id"])
                record = {"success": True, "result": {
                    "serviceAcknowledged": True, "observedState": observed.state if observed else None,
                }}
            self._executed[command_id] = record
            self._trim_executed()
        # Redelivery after a failed save or ACK must reuse the execution result.
        await self._save_store()
        await self.client.async_acknowledge(
            command_id, record["success"], record.get("result"), record.get("errorCode"), record.get("errorMessage")
        )

    def _trim_executed(self) -> None:
        while len(self._executed) > 500:
            self._executed.pop(next(iter(self._executed)))

    async def _realtime_worker(self) -> None:
        delay = 1
        while not self._stop.is_set():
            self._realtime_ready.clear()
            try:
                await self.client.async_listen_for_command_wakeups(
                    self._wake_commands,
                    self._mark_realtime_ready,
                    self._stop,
                )
                delay = 1
            except (CoreBridgeError, OSError) as err:
                if self._stop.is_set():
                    return
                _LOGGER.debug("CORE realtime wake-up disconnected: %s", err)
                # Switch from hourly to fallback reconciliation once. Failed
                # socket retries are not requests for additional bridge work.
                if self._realtime_ready.is_set():
                    self._realtime_ready.clear()
                    self._bridge_wakeup.set()
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)

    async def _wake_commands(self) -> None:
        self._bridge_wakeup.set()

    async def _mark_realtime_ready(self) -> None:
        self._realtime_ready.set()
        self._bridge_wakeup.set()

    async def _save_store(self) -> None:
        await self._store.async_save({"cursor": self._cursor, "executed": self._executed})
