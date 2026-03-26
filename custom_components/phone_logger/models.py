"""Core data models for Phone Logger."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Optional


class CallDirection(str, Enum):
    INBOUND = "inbound"
    OUTBOUND = "outbound"


class CallEventType(str, Enum):
    RING = "ring"
    CALL = "call"
    CONNECT = "connect"
    DISCONNECT = "disconnect"


@dataclass
class DeviceInfo:
    id: str
    extension: str
    name: str
    type: str


@dataclass
class CallEvent:
    number: str
    direction: CallDirection
    event_type: CallEventType
    timestamp: datetime = field(default_factory=lambda: datetime.now(UTC))
    source: str = "unknown"
    connection_id: Optional[str] = None
    extension: Optional[str] = None
    raw_number: Optional[str] = None
    caller_number: Optional[str] = None
    called_number: Optional[str] = None
    raw_input: Optional[str] = None
    line_id: Optional[int] = None
    trunk_id: Optional[str] = None
    caller_device: Optional[DeviceInfo] = None
    called_device: Optional[DeviceInfo] = None
