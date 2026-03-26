"""Config flow for Phone Logger."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import voluptuous as vol

from homeassistant import config_entries
from homeassistant.core import callback

from .const import (
    CONF_COUNTRY_CODE,
    CONF_FRITZ_HOST,
    CONF_FRITZ_PORT,
    CONF_LOCAL_AREA_CODE,
    DEFAULT_COUNTRY_CODE,
    DEFAULT_FRITZ_HOST,
    DEFAULT_FRITZ_PORT,
    DOMAIN,
)

_LOGGER = logging.getLogger(__name__)


class PhoneLoggerConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    """Handle a config flow for Phone Logger."""

    VERSION = 1

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        """Handle the initial step."""
        errors: dict[str, str] = {}

        if user_input is not None:
            # Test connection to Fritz!Box
            host = user_input[CONF_FRITZ_HOST]
            port = user_input[CONF_FRITZ_PORT]

            try:
                _, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port), timeout=5
                )
                writer.close()
                await writer.wait_closed()
            except (OSError, asyncio.TimeoutError):
                errors["base"] = "cannot_connect"
            else:
                await self.async_set_unique_id(f"{host}:{port}")
                self._abort_if_unique_id_configured()

                return self.async_create_entry(
                    title=f"Fritz!Box ({host})",
                    data=user_input,
                )

        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_FRITZ_HOST, default=DEFAULT_FRITZ_HOST): str,
                    vol.Required(CONF_FRITZ_PORT, default=DEFAULT_FRITZ_PORT): int,
                    vol.Required(CONF_COUNTRY_CODE, default=DEFAULT_COUNTRY_CODE): str,
                    vol.Optional(CONF_LOCAL_AREA_CODE, default=""): str,
                }
            ),
            errors=errors,
        )

    @staticmethod
    @callback
    def async_get_options_flow(
        config_entry: config_entries.ConfigEntry,
    ) -> config_entries.OptionsFlow:
        return PhoneLoggerOptionsFlow(config_entry)


class PhoneLoggerOptionsFlow(config_entries.OptionsFlow):
    """Handle options for Phone Logger."""

    def __init__(self, config_entry: config_entries.ConfigEntry) -> None:
        self.config_entry = config_entry

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        if user_input is not None:
            return self.async_create_entry(title="", data=user_input)

        return self.async_show_form(
            step_id="init",
            data_schema=vol.Schema(
                {
                    vol.Required(
                        CONF_COUNTRY_CODE,
                        default=self.config_entry.data.get(CONF_COUNTRY_CODE, DEFAULT_COUNTRY_CODE),
                    ): str,
                    vol.Optional(
                        CONF_LOCAL_AREA_CODE,
                        default=self.config_entry.data.get(CONF_LOCAL_AREA_CODE, ""),
                    ): str,
                }
            ),
        )
