"""WebSocket API for Phone Logger."""

from __future__ import annotations

import logging

import voluptuous as vol

from homeassistant.components import websocket_api
from homeassistant.core import HomeAssistant

from .const import ATTR_DB, ATTR_PBX, DOMAIN

_LOGGER = logging.getLogger(__name__)


def async_setup(hass: HomeAssistant) -> None:
    """Register Phone Logger WebSocket commands."""
    websocket_api.async_register_command(hass, ws_get_calls)
    websocket_api.async_register_command(hass, ws_get_pbx_status)


def _get_db(hass: HomeAssistant):
    """Get database instance from hass.data."""
    data = hass.data.get(DOMAIN)
    if not data:
        return None
    # Get first entry's data
    for entry_data in data.values():
        if isinstance(entry_data, dict) and ATTR_DB in entry_data:
            return entry_data[ATTR_DB]
    return None


def _get_pbx(hass: HomeAssistant):
    """Get PBX state manager from hass.data."""
    data = hass.data.get(DOMAIN)
    if not data:
        return None
    for entry_data in data.values():
        if isinstance(entry_data, dict) and ATTR_PBX in entry_data:
            return entry_data[ATTR_PBX]
    return None


@websocket_api.websocket_command(
    {
        vol.Required("type"): "phone_logger/calls",
        vol.Optional("cursor"): str,
        vol.Optional("limit", default=20): int,
        vol.Optional("direction"): str,
        vol.Optional("status"): str,
        vol.Optional("line_id"): int,
        vol.Optional("msn"): [str],
    }
)
@websocket_api.async_response
async def ws_get_calls(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict,
) -> None:
    """Get paginated call history."""
    db = _get_db(hass)
    if not db:
        connection.send_error(msg["id"], "not_ready", "Phone Logger not initialized")
        return

    try:
        calls, next_cursor = await db.get_calls(
            cursor=msg.get("cursor"),
            limit=msg.get("limit", 20),
            direction=msg.get("direction"),
            status=msg.get("status"),
            line_id=msg.get("line_id"),
            msn=msg.get("msn"),
        )

        # Enrich with device info from PBX config
        pbx = _get_pbx(hass)
        if pbx:
            for call in calls:
                _enrich_call_with_devices(call, pbx)

        connection.send_result(
            msg["id"],
            {
                "items": calls,
                "next_cursor": next_cursor,
                "limit": msg.get("limit", 20),
            },
        )
    except Exception:
        _LOGGER.exception("Error fetching calls")
        connection.send_error(msg["id"], "db_error", "Failed to fetch calls")


@websocket_api.websocket_command(
    {
        vol.Required("type"): "phone_logger/pbx/status",
    }
)
@websocket_api.async_response
async def ws_get_pbx_status(
    hass: HomeAssistant,
    connection: websocket_api.ActiveConnection,
    msg: dict,
) -> None:
    """Get current PBX status (lines, trunks, devices)."""
    pbx = _get_pbx(hass)
    if not pbx:
        connection.send_error(msg["id"], "not_ready", "Phone Logger PBX not initialized")
        return

    try:
        connection.send_result(msg["id"], pbx.get_status())
    except Exception:
        _LOGGER.exception("Error fetching PBX status")
        connection.send_error(msg["id"], "pbx_error", "Failed to fetch PBX status")


def _enrich_call_with_devices(call: dict, pbx) -> None:
    """Add device info to a call dict from PBX config."""
    caller_device_id = call.get("caller_device_id")
    called_device_id = call.get("called_device_id")

    if caller_device_id:
        device = pbx.get_device(caller_device_id)
        if device:
            call["caller_device"] = {
                "id": device.id,
                "extension": device.extension,
                "name": device.name,
                "type": device.type,
            }
    if called_device_id:
        device = pbx.get_device(called_device_id)
        if device:
            call["called_device"] = {
                "id": device.id,
                "extension": device.extension,
                "name": device.name,
                "type": device.type,
            }
