"""PBX state management with per-line FSM and event enrichment."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Optional

from . import phone_number as pn
from .models import CallDirection, CallEvent, CallEventType, DeviceInfo

_LOGGER = logging.getLogger(__name__)


class LineStatus(str, Enum):
    IDLE = "idle"
    RING = "ring"
    CALL = "call"
    TALKING = "talking"
    FINISHED = "finished"
    MISSED = "missed"
    NOT_REACHED = "notReached"


TERMINAL_STATES = {LineStatus.FINISHED, LineStatus.MISSED, LineStatus.NOT_REACHED}


# --- Config dataclasses (replacing Pydantic models from addon) ---


@dataclass
class TrunkConfig:
    id: str
    type: str = "sip"
    label: str = ""


@dataclass
class MsnConfig:
    number: str
    label: str = ""


@dataclass
class DeviceConfig:
    id: str
    extension: str
    name: str
    type: str = "voip"


@dataclass
class PbxConfig:
    trunks: list[TrunkConfig] = field(default_factory=list)
    msns: list[MsnConfig] = field(default_factory=list)
    devices: list[DeviceConfig] = field(default_factory=list)


@dataclass
class LineState:
    line_id: int
    status: LineStatus = LineStatus.IDLE
    connection_id: str | None = None
    caller_number: str | None = None
    called_number: str | None = None
    direction: CallDirection | None = None
    trunk_id: str | None = None
    caller_device: DeviceInfo | None = None
    called_device: DeviceInfo | None = None
    is_internal: bool = False
    last_changed: datetime | None = None

    def to_dict(self) -> dict:
        return {
            "line_id": self.line_id,
            "status": self.status.value,
            "connection_id": self.connection_id,
            "caller_number": self.caller_number,
            "called_number": self.called_number,
            "direction": self.direction.value if self.direction else None,
            "trunk_id": self.trunk_id,
            "caller_device": _device_to_dict(self.caller_device),
            "called_device": _device_to_dict(self.called_device),
            "is_internal": self.is_internal,
            "last_changed": self.last_changed.isoformat() if self.last_changed else None,
        }


def _device_to_dict(d: DeviceInfo | None) -> dict | None:
    if not d:
        return None
    return {"id": d.id, "extension": d.extension, "name": d.name, "type": d.type}


class LineFSM:
    """Finite state machine for a single PBX line."""

    VALID_TRANSITIONS: dict[LineStatus, dict[CallEventType, LineStatus]] = {
        LineStatus.IDLE: {
            CallEventType.RING: LineStatus.RING,
            CallEventType.CALL: LineStatus.CALL,
        },
        LineStatus.RING: {
            CallEventType.CONNECT: LineStatus.TALKING,
            CallEventType.DISCONNECT: LineStatus.MISSED,
        },
        LineStatus.CALL: {
            CallEventType.CONNECT: LineStatus.TALKING,
            CallEventType.DISCONNECT: LineStatus.NOT_REACHED,
        },
        LineStatus.TALKING: {
            CallEventType.DISCONNECT: LineStatus.FINISHED,
        },
        LineStatus.FINISHED: {},
        LineStatus.MISSED: {},
        LineStatus.NOT_REACHED: {},
    }

    def __init__(self, line_id: int) -> None:
        self.line_id = line_id
        self._status = LineStatus.IDLE

    @property
    def status(self) -> LineStatus:
        return self._status

    def transition(self, event_type: CallEventType) -> LineStatus:
        valid = self.VALID_TRANSITIONS.get(self._status, {})
        new_status = valid.get(event_type)

        if new_status is None:
            _LOGGER.warning(
                "Line %d: invalid transition %s + %s -> reset to idle",
                self.line_id, self._status.value, event_type.value,
            )
            self._status = LineStatus.IDLE
            valid = self.VALID_TRANSITIONS.get(LineStatus.IDLE, {})
            new_status = valid.get(event_type)
            if new_status is None:
                return self._status

        self._status = new_status
        return self._status

    def reset(self) -> None:
        self._status = LineStatus.IDLE


class PbxStateManager:
    """Manages PBX infrastructure state: line FSMs, event enrichment, live status."""

    def __init__(
        self,
        config: PbxConfig,
        country_code: str = "49",
        local_area_code: str = "",
    ) -> None:
        self._config = config
        self._country_code = country_code
        self._local_area_code = local_area_code

        self._devices_by_id: dict[str, DeviceConfig] = {d.id: d for d in config.devices}
        self._devices_by_ext: dict[str, DeviceConfig] = {d.extension: d for d in config.devices}

        self._msn_e164_set: set[str] = set()
        self._msn_e164_map: dict[str, str] = {}
        for msn in config.msns:
            e164 = self._msn_to_e164(msn.number)
            self._msn_e164_set.add(e164)
            self._msn_e164_map[msn.number] = e164

        self._fsms: dict[int, LineFSM] = {}
        self._states: dict[int, LineState] = {}
        for i in range(max(len(config.trunks), 1)):
            self._fsms[i] = LineFSM(i)
            self._states[i] = LineState(line_id=i)

        self._reset_tasks: dict[int, asyncio.Task] = {}

    def _msn_to_e164(self, msn: str) -> str:
        if self._local_area_code:
            national = f"0{self._local_area_code}{msn}"
        else:
            national = msn
        return pn.normalize(national, self._country_code, self._local_area_code)

    def _lookup_device_by_id(self, device_id: str | None) -> DeviceInfo | None:
        if not device_id:
            return None
        d = self._devices_by_id.get(device_id)
        if not d:
            return None
        return DeviceInfo(id=d.id, extension=d.extension, name=d.name, type=d.type)

    def _is_internal(self, caller: str | None, called: str | None) -> bool:
        if not caller or not called:
            return False
        return caller in self._msn_e164_set and called in self._msn_e164_set

    def _try_resolve_msn(self, value: str) -> str | None:
        if value in self._msn_e164_map:
            return self._msn_e164_map[value]
        normalized = pn.normalize(value, self._country_code, self._local_area_code)
        if normalized in self._msn_e164_set:
            return normalized
        return None

    def enrich_event(self, event: CallEvent) -> CallEvent:
        """Enrich a CallEvent with PBX information."""
        if event.connection_id is not None:
            try:
                event.line_id = int(event.connection_id)
            except (ValueError, TypeError):
                pass

        device = self._lookup_device_by_id(event.extension)

        if event.event_type == CallEventType.RING:
            event.caller_number = event.caller_number or event.number
            if event.extension and not device:
                called_e164 = self._try_resolve_msn(event.extension)
                if called_e164:
                    event.called_number = called_e164

        elif event.event_type == CallEventType.CALL:
            event.called_number = event.called_number or event.number
            if event.extension:
                caller_e164 = self._try_resolve_msn(event.extension)
                if caller_e164:
                    event.caller_number = caller_e164
            if device:
                event.caller_device = device

        elif event.event_type == CallEventType.CONNECT:
            if device:
                line_id = event.line_id
                existing = self._states.get(line_id) if line_id is not None else None
                direction = existing.direction if existing and existing.direction else event.direction
                if direction == CallDirection.INBOUND:
                    event.called_device = device
                else:
                    event.caller_device = device

        return event

    def update_state(self, event: CallEvent) -> None:
        """Update the FSM state for the line affected by this event."""
        line_id = event.line_id
        if line_id is None:
            return

        fsm = self._fsms.get(line_id)
        state = self._states.get(line_id)
        if not fsm or not state:
            return

        self._cancel_reset(line_id)
        new_status = fsm.transition(event.event_type)

        if new_status == LineStatus.IDLE:
            self._clear_line_state(line_id)
            return

        if new_status in (LineStatus.RING, LineStatus.CALL):
            state.status = new_status
            state.connection_id = event.connection_id
            state.caller_number = event.caller_number
            state.called_number = event.called_number
            state.direction = event.direction
            state.trunk_id = event.trunk_id
            state.caller_device = event.caller_device
            state.called_device = event.called_device
            state.is_internal = self._is_internal(event.caller_number, event.called_number)
            state.last_changed = event.timestamp
        elif new_status == LineStatus.TALKING:
            state.status = new_status
            state.last_changed = event.timestamp
            if event.caller_device:
                state.caller_device = event.caller_device
            if event.called_device:
                state.called_device = event.called_device
        else:
            state.status = new_status
            state.last_changed = event.timestamp

        if new_status in TERMINAL_STATES:
            self._schedule_reset(line_id)

    def _clear_line_state(self, line_id: int) -> None:
        self._states[line_id] = LineState(line_id=line_id)
        self._fsms[line_id].reset()

    def _schedule_reset(self, line_id: int) -> None:
        self._cancel_reset(line_id)

        async def _reset():
            await asyncio.sleep(1.0)
            self._clear_line_state(line_id)
            self._reset_tasks.pop(line_id, None)

        try:
            loop = asyncio.get_running_loop()
            self._reset_tasks[line_id] = loop.create_task(_reset())
        except RuntimeError:
            pass

    def _cancel_reset(self, line_id: int) -> None:
        task = self._reset_tasks.pop(line_id, None)
        if task and not task.done():
            task.cancel()

    # --- Public query methods ---

    def get_device(self, device_id: str) -> DeviceConfig | None:
        return self._devices_by_id.get(device_id)

    def get_line_states(self) -> list[LineState]:
        return list(self._states.values())

    def get_status(self) -> dict:
        busy_trunks: set[str] = set()
        for state in self._states.values():
            if state.status != LineStatus.IDLE and state.trunk_id:
                busy_trunks.add(state.trunk_id)

        return {
            "lines": [s.to_dict() for s in self._states.values()],
            "trunks": [
                {"id": t.id, "type": t.type, "label": t.label, "busy": t.id in busy_trunks}
                for t in self._config.trunks
            ],
            "msns": [
                {"number": m.number, "e164": self._msn_e164_map.get(m.number, ""), "label": m.label}
                for m in self._config.msns
            ],
            "devices": [
                {"id": d.id, "extension": d.extension, "name": d.name, "type": d.type}
                for d in self._config.devices
            ],
        }
