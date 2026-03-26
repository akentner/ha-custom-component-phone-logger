"""Fritz!Box Callmonitor TCP listener for Home Assistant."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import Callable, Coroutine, Optional
from zoneinfo import ZoneInfo

from .models import CallDirection, CallEvent, CallEventType

_LOGGER = logging.getLogger(__name__)

ANONYMOUS = "anonymous"

EVENT_MAP = {
    "RING": CallEventType.RING,
    "CALL": CallEventType.CALL,
    "CONNECT": CallEventType.CONNECT,
    "DISCONNECT": CallEventType.DISCONNECT,
}


class FritzCallmonitor:
    """Connects to Fritz!Box Callmonitor via TCP and parses call events."""

    def __init__(
        self,
        host: str,
        port: int = 1012,
        reconnect_delay: int = 10,
        timezone: str = "Europe/Berlin",
    ) -> None:
        self.host = host
        self.port = port
        self._tz = ZoneInfo(timezone)
        self._callback: Optional[Callable[[CallEvent], Coroutine]] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._running = False
        self._reconnect_delay = reconnect_delay

    async def start(self, callback: Callable[[CallEvent], Coroutine]) -> None:
        self._callback = callback
        self._running = True
        await self._run_loop()

    async def stop(self) -> None:
        self._running = False
        if self._writer:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass

    async def _run_loop(self) -> None:
        while self._running:
            try:
                await self._connect_and_listen()
            except asyncio.CancelledError:
                break
            except Exception:
                _LOGGER.exception("Fritz Callmonitor connection error")

            if self._running:
                _LOGGER.info(
                    "Reconnecting to Fritz Callmonitor in %ds...", self._reconnect_delay
                )
                await asyncio.sleep(self._reconnect_delay)

    async def _connect_and_listen(self) -> None:
        _LOGGER.info("Connecting to Fritz!Box Callmonitor at %s:%d", self.host, self.port)
        reader, self._writer = await asyncio.open_connection(self.host, self.port)
        _LOGGER.info("Connected to Fritz!Box Callmonitor")

        while self._running:
            line = await reader.readline()
            if not line:
                _LOGGER.warning("Fritz!Box Callmonitor connection closed")
                break
            decoded = line.decode("utf-8", errors="replace").strip()
            if decoded:
                await self._process_line(decoded)

    async def _process_line(self, line: str) -> None:
        _LOGGER.debug("Fritz raw: %s", line)
        try:
            event = self._parse_line(line, tz=self._tz)
            if event and self._callback:
                event.raw_input = line
                await self._callback(event)
        except Exception:
            _LOGGER.exception("Failed to parse Fritz Callmonitor line: %s", line)

    @staticmethod
    def _parse_line(line: str, tz: ZoneInfo | None = None) -> CallEvent | None:
        parts = line.split(";")
        if len(parts) < 4:
            return None

        timestamp_str = parts[0].strip()
        event_name = parts[1].strip().upper()
        connection_id = parts[2].strip()

        event_type = EVENT_MAP.get(event_name)
        if not event_type:
            return None

        try:
            local_tz = tz or UTC
            naive_dt = datetime.strptime(timestamp_str, "%d.%m.%y %H:%M:%S")
            timestamp = naive_dt.replace(tzinfo=local_tz).astimezone(UTC)
        except ValueError:
            timestamp = datetime.now(UTC)

        number = ""
        direction = CallDirection.INBOUND
        extension = None
        trunk_id = None
        caller_number = None
        called_number = None

        if event_type == CallEventType.RING:
            caller_number = parts[3].strip() if len(parts) > 3 else ""
            called_number = parts[4].strip() if len(parts) > 4 else None
            trunk_id = parts[5].strip() if len(parts) > 5 else None
            number = caller_number if caller_number else ANONYMOUS
            extension = called_number
            direction = CallDirection.INBOUND

        elif event_type == CallEventType.CALL:
            extension = parts[3].strip() if len(parts) > 3 else None
            caller_number = parts[4].strip() if len(parts) > 4 else None
            called_number = parts[5].strip() if len(parts) > 5 else ""
            trunk_id = parts[6].strip() if len(parts) > 6 else None
            number = called_number if called_number else ANONYMOUS
            direction = CallDirection.OUTBOUND

        elif event_type == CallEventType.CONNECT:
            extension = parts[3].strip() if len(parts) > 3 else None
            number = parts[4].strip() if len(parts) > 4 else ""

        elif event_type == CallEventType.DISCONNECT:
            number = ""

        return CallEvent(
            number=number,
            direction=direction,
            event_type=event_type,
            timestamp=timestamp,
            source="fritz_callmonitor",
            connection_id=connection_id,
            extension=extension,
            raw_number=caller_number if event_type == CallEventType.RING else number,
            caller_number=caller_number or (ANONYMOUS if event_type == CallEventType.RING else None),
            called_number=called_number or None,
            trunk_id=trunk_id,
        )
