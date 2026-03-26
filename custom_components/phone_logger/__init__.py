"""Phone Logger integration for Home Assistant."""

from __future__ import annotations

import logging

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import Event, HomeAssistant
from homeassistant.helpers.typing import ConfigType

from .const import (
    ATTR_CALLMONITOR_TASK,
    ATTR_DB,
    ATTR_PBX,
    CONF_COUNTRY_CODE,
    CONF_FRITZ_HOST,
    CONF_FRITZ_PORT,
    CONF_LOCAL_AREA_CODE,
    DEFAULT_COUNTRY_CODE,
    DEFAULT_FRITZ_PORT,
    DOMAIN,
)
from .db import Database
from .fritz_callmonitor import FritzCallmonitor
from .models import CallDirection, CallEvent, CallEventType
from .pbx import PbxConfig, PbxStateManager
from .phone_number import normalize
from .resolvers import ResolverChain
from .ws_api import async_setup as ws_api_async_setup

_LOGGER = logging.getLogger(__name__)


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Set up Phone Logger from YAML (registers WS commands globally)."""
    hass.data.setdefault(DOMAIN, {})
    ws_api_async_setup(hass)
    return True


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up Phone Logger from a config entry."""
    hass.data.setdefault(DOMAIN, {})

    fritz_host = entry.data[CONF_FRITZ_HOST]
    fritz_port = entry.data.get(CONF_FRITZ_PORT, DEFAULT_FRITZ_PORT)
    country_code = entry.data.get(CONF_COUNTRY_CODE, DEFAULT_COUNTRY_CODE)
    local_area_code = entry.data.get(CONF_LOCAL_AREA_CODE, "")

    # Database
    db_path = hass.config.path("phone_logger.db")
    db = Database(db_path)
    await db.connect()

    # PBX state manager (empty config for now — can be extended via options flow)
    pbx = PbxStateManager(
        config=PbxConfig(),
        country_code=country_code,
        local_area_code=local_area_code,
    )

    # Resolver chain (contacts → tellows → dasTelefonbuch)
    resolver = ResolverChain(db=db, country_code=country_code)
    await resolver.start()

    # Fritz Callmonitor
    callmonitor = FritzCallmonitor(host=fritz_host, port=fritz_port)

    async def on_call_event(event: CallEvent) -> None:
        """Handle incoming call events from Fritz Callmonitor."""
        # Normalize phone numbers
        if event.caller_number:
            event.caller_number = normalize(event.caller_number, country_code, local_area_code)
        if event.called_number:
            event.called_number = normalize(event.called_number, country_code, local_area_code)
        event.number = normalize(event.number, country_code, local_area_code)

        # Enrich with PBX info (device lookup, MSN resolution, internal detection)
        event = pbx.enrich_event(event)

        # Update PBX line state FSM
        pbx.update_state(event)

        # Resolve caller name (on RING/CALL events only to avoid redundant lookups)
        resolved_name = None
        if event.event_type in (CallEventType.RING, CallEventType.CALL) and event.number != "anonymous":
            result = await resolver.resolve(event.number)
            if result:
                resolved_name = result.name

        # Log the event
        await db.log_call(event.number, event.direction.value, event.event_type.value, event.source)

        # Manage aggregated call records
        await _handle_call_aggregation(db, event)

        # Fire HA event for automations
        hass.bus.async_fire(
            f"{DOMAIN}_call",
            {
                "number": event.number,
                "direction": event.direction.value,
                "event_type": event.event_type.value,
                "caller_number": event.caller_number,
                "called_number": event.called_number,
                "connection_id": event.connection_id,
                "trunk_id": event.trunk_id,
                "resolved_name": resolved_name,
            },
        )

    # Start callmonitor as background task
    task = entry.async_create_background_task(
        hass, callmonitor.start(on_call_event), f"{DOMAIN}_callmonitor"
    )

    # Store references for cleanup and WS API access
    hass.data[DOMAIN][entry.entry_id] = {
        ATTR_DB: db,
        ATTR_PBX: pbx,
        ATTR_CALLMONITOR_TASK: task,
    }

    # Cleanup on HA stop
    async def _async_stop(event: Event) -> None:
        await callmonitor.stop()
        await resolver.stop()
        await db.close()

    entry.async_on_unload(
        hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, _async_stop)
    )

    _LOGGER.info("Phone Logger started (Fritz!Box: %s:%d)", fritz_host, fritz_port)
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    data = hass.data[DOMAIN].pop(entry.entry_id, {})

    task = data.get(ATTR_CALLMONITOR_TASK)
    if task:
        task.cancel()

    db = data.get(ATTR_DB)
    if db:
        await db.close()

    _LOGGER.info("Phone Logger unloaded")
    return True


async def _handle_call_aggregation(db: Database, event: CallEvent) -> None:
    """Create or update aggregated call records based on event type."""
    conn_id = int(event.connection_id) if event.connection_id else 0

    if event.event_type in (CallEventType.RING, CallEventType.CALL):
        # New call — create record
        status = "ringing" if event.event_type == CallEventType.RING else "dialing"
        caller = event.caller_number or event.number
        called = event.called_number or ""

        await db.upsert_call(
            call_id=db.new_call_id(),
            connection_id=conn_id,
            caller_number=caller,
            called_number=called,
            direction=event.direction.value,
            status=status,
            caller_device_id=event.caller_device.id if event.caller_device else None,
            called_device_id=event.called_device.id if event.called_device else None,
            msn=event.called_number if event.direction == CallDirection.INBOUND else event.caller_number,
            trunk_id=event.trunk_id,
            line_id=event.line_id,
            started_at=event.timestamp.isoformat(),
        )

    elif event.event_type == CallEventType.CONNECT:
        existing = await db.get_call_by_connection_id(conn_id)
        if existing:
            await db.upsert_call(
                call_id=existing["id"],
                connection_id=conn_id,
                caller_number=existing["caller_number"],
                called_number=existing["called_number"],
                direction=existing["direction"],
                status="answered",
                connected_at=event.timestamp.isoformat(),
            )

    elif event.event_type == CallEventType.DISCONNECT:
        existing = await db.get_call_by_connection_id(conn_id)
        if existing:
            started = existing.get("started_at", "")
            connected = existing.get("connected_at")
            status = "answered" if connected else (
                "missed" if existing["direction"] == "inbound" else "notReached"
            )
            duration = 0
            if connected:
                from datetime import datetime, UTC
                try:
                    t_conn = datetime.fromisoformat(connected).replace(tzinfo=UTC)
                    duration = int((event.timestamp - t_conn).total_seconds())
                except (ValueError, TypeError):
                    pass

            await db.upsert_call(
                call_id=existing["id"],
                connection_id=conn_id,
                caller_number=existing["caller_number"],
                called_number=existing["called_number"],
                direction=existing["direction"],
                status=status,
                finished_at=event.timestamp.isoformat(),
                duration_seconds=duration,
            )
