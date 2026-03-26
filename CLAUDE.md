# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

A Home Assistant custom integration that logs phone calls from a Fritz!Box via its Callmonitor TCP interface (port 1012). Ported from the phone-logger addon to a native HA integration to solve ingress authentication issues on mobile/Nabu Casa.

## Architecture

- **`__init__.py`** — Integration setup: DB init, Fritz Callmonitor background task, call event handler, call aggregation logic
- **`config_flow.py`** — Setup wizard: Fritz!Box host/port, country code, area code. Tests TCP connection.
- **`ws_api.py`** — WebSocket commands (`phone_logger/calls`, `phone_logger/pbx/status`) replacing the addon's REST API. This is how the Lovelace card fetches data — no ingress needed.
- **`fritz_callmonitor.py`** — Persistent TCP connection to Fritz!Box port 1012 with auto-reconnect. Parses RING/CALL/CONNECT/DISCONNECT events.
- **`db.py`** — Async SQLite (aiosqlite) with call log, aggregated calls, contacts, cache tables. Stored at `config/phone_logger.db`.
- **`models.py`** — Dataclasses for CallEvent, DeviceInfo, enums (CallDirection, CallEventType)
- **`phone_number.py`** — E.164 normalization for German phone numbers
- **`const.py`** — Domain, config keys, defaults

## Key Conventions

- Commit messages and documentation in English.
- No Pydantic dependency — uses plain dataclasses (HA convention).
- WebSocket commands use `phone_logger/` prefix.
- Database is single-file SQLite in HA config dir.
