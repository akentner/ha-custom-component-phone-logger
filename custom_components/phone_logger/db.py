"""SQLite database for Phone Logger."""

from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Optional

import aiosqlite

_LOGGER = logging.getLogger(__name__)

SCHEMA = """\
CREATE TABLE IF NOT EXISTS contacts (
    number TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    number_type TEXT DEFAULT 'private',
    tags TEXT DEFAULT '[]',
    notes TEXT,
    spam_score INTEGER,
    source TEXT NOT NULL DEFAULT 'manual',
    last_seen TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cache (
    number TEXT NOT NULL,
    adapter TEXT NOT NULL,
    result_json TEXT NOT NULL,
    cached_at TEXT NOT NULL,
    ttl_days INTEGER NOT NULL DEFAULT 7,
    PRIMARY KEY (number, adapter)
);

CREATE TABLE IF NOT EXISTS call_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    number TEXT NOT NULL,
    direction TEXT NOT NULL,
    event_type TEXT NOT NULL,
    source TEXT,
    timestamp TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS calls (
    id TEXT PRIMARY KEY,
    connection_id INTEGER NOT NULL,
    caller_number TEXT NOT NULL,
    called_number TEXT NOT NULL,
    direction TEXT NOT NULL,
    status TEXT NOT NULL,
    caller_device_id TEXT,
    called_device_id TEXT,
    msn TEXT,
    trunk_id TEXT,
    line_id INTEGER,
    is_internal INTEGER DEFAULT 0,
    started_at TEXT NOT NULL,
    connected_at TEXT,
    finished_at TEXT,
    duration_seconds INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    raw_input TEXT,
    raw_event_json TEXT NOT NULL,
    timestamp TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_call_log_timestamp ON call_log(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_calls_started_at ON calls(started_at DESC);
CREATE INDEX IF NOT EXISTS idx_calls_direction ON calls(direction);
CREATE INDEX IF NOT EXISTS idx_calls_status ON calls(status);
CREATE INDEX IF NOT EXISTS idx_calls_line_id ON calls(line_id);
CREATE INDEX IF NOT EXISTS idx_raw_events_timestamp ON raw_events(timestamp DESC);
"""


def _uuid7() -> str:
    """Generate a UUIDv7 (time-sortable)."""
    return str(uuid.uuid7())


class Database:
    """Async SQLite database wrapper for Phone Logger."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._db: Optional[aiosqlite.Connection] = None

    async def connect(self) -> None:
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(self.db_path)
        self._db.row_factory = aiosqlite.Row
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA foreign_keys=ON")
        await self._db.executescript(SCHEMA)
        await self._db.commit()
        _LOGGER.info("Database connected: %s", self.db_path)

    async def close(self) -> None:
        if self._db:
            await self._db.close()
            self._db = None

    @property
    def db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("Database not connected")
        return self._db

    # --- Cache ---

    async def get_cached(self, number: str, adapter: str) -> dict | None:
        cursor = await self.db.execute(
            "SELECT * FROM cache WHERE number = ? AND adapter = ?", (number, adapter)
        )
        row = await cursor.fetchone()
        if not row:
            return None
        data = dict(row)
        cached_at = datetime.fromisoformat(data["cached_at"]).replace(tzinfo=UTC)
        if datetime.now(UTC) > cached_at + timedelta(days=data["ttl_days"]):
            await self.delete_cache_entry(number, adapter)
            return None
        return json.loads(data["result_json"])

    async def set_cached(self, number: str, adapter: str, result: dict, ttl_days: int = 7) -> None:
        await self.db.execute(
            "INSERT OR REPLACE INTO cache (number, adapter, result_json, cached_at, ttl_days) VALUES (?, ?, ?, ?, ?)",
            (number, adapter, json.dumps(result), datetime.now(UTC).isoformat(), ttl_days),
        )
        await self.db.commit()

    async def delete_cache_entry(self, number: str, adapter: str | None = None) -> bool:
        if adapter:
            cursor = await self.db.execute(
                "DELETE FROM cache WHERE number = ? AND adapter = ?", (number, adapter)
            )
        else:
            cursor = await self.db.execute("DELETE FROM cache WHERE number = ?", (number,))
        await self.db.commit()
        return cursor.rowcount > 0

    # --- Call Log ---

    async def log_call(
        self, number: str, direction: str, event_type: str, source: str | None = None
    ) -> int:
        cursor = await self.db.execute(
            "INSERT INTO call_log (number, direction, event_type, source, timestamp) VALUES (?, ?, ?, ?, ?)",
            (number, direction, event_type, source, datetime.now(UTC).isoformat()),
        )
        await self.db.commit()
        return cursor.lastrowid

    # --- Aggregated Calls ---

    async def upsert_call(
        self,
        call_id: str,
        connection_id: int,
        caller_number: str,
        called_number: str,
        direction: str,
        status: str,
        caller_device_id: str | None = None,
        called_device_id: str | None = None,
        msn: str | None = None,
        trunk_id: str | None = None,
        line_id: int | None = None,
        is_internal: bool = False,
        started_at: str | None = None,
        connected_at: str | None = None,
        finished_at: str | None = None,
        duration_seconds: int | None = None,
    ) -> dict:
        now = datetime.now(UTC).isoformat()
        cursor = await self.db.execute("SELECT id FROM calls WHERE id = ?", (call_id,))
        existing = await cursor.fetchone()

        if existing:
            await self.db.execute(
                """UPDATE calls SET
                   status=?, caller_device_id=?, called_device_id=?, msn=?,
                   trunk_id=?, line_id=?, is_internal=?, connected_at=?,
                   finished_at=?, duration_seconds=?, updated_at=?
                   WHERE id=?""",
                (status, caller_device_id, called_device_id, msn, trunk_id, line_id,
                 1 if is_internal else 0, connected_at, finished_at, duration_seconds, now, call_id),
            )
        else:
            await self.db.execute(
                """INSERT INTO calls (
                   id, connection_id, caller_number, called_number, direction, status,
                   caller_device_id, called_device_id, msn, trunk_id, line_id, is_internal,
                   started_at, connected_at, finished_at, duration_seconds,
                   created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (call_id, connection_id, caller_number, called_number, direction, status,
                 caller_device_id, called_device_id, msn, trunk_id, line_id,
                 1 if is_internal else 0, started_at or now, connected_at, finished_at,
                 duration_seconds, now, now),
            )

        await self.db.commit()
        return await self.get_call(call_id)

    async def get_call(self, call_id: str) -> dict | None:
        cursor = await self.db.execute(
            """SELECT c.*,
                      COALESCE(cc.name, c.caller_number) AS caller_display,
                      COALESCE(ca.name, c.called_number) AS called_display
               FROM calls c
               LEFT JOIN contacts cc ON cc.number = c.caller_number
               LEFT JOIN contacts ca ON ca.number = c.called_number
               WHERE c.id = ?""",
            (call_id,),
        )
        row = await cursor.fetchone()
        return self._row_to_call(row) if row else None

    async def get_calls(
        self,
        cursor: str | None = None,
        limit: int = 50,
        direction: str | None = None,
        status: str | None = None,
        line_id: int | None = None,
        msn: list[str] | None = None,
    ) -> tuple[list[dict], str | None]:
        where_clauses: list[str] = []
        params: list = []

        if direction:
            where_clauses.append("c.direction = ?")
            params.append(direction)
        if status:
            where_clauses.append("c.status = ?")
            params.append(status)
        if line_id is not None:
            where_clauses.append("c.line_id = ?")
            params.append(line_id)
        if msn:
            placeholders = ",".join("?" * len(msn))
            where_clauses.append(f"c.msn IN ({placeholders})")
            params.extend(msn)
        if cursor:
            where_clauses.append("c.id < ?")
            params.append(cursor)

        where = " WHERE " + " AND ".join(where_clauses) if where_clauses else ""
        params.append(limit)
        db_cursor = await self.db.execute(
            f"""SELECT c.*,
                       COALESCE(cc.name, c.caller_number) AS caller_display,
                       COALESCE(ca.name, c.called_number) AS called_display
                FROM calls c
                LEFT JOIN contacts cc ON cc.number = c.caller_number
                LEFT JOIN contacts ca ON ca.number = c.called_number
                {where} ORDER BY c.id DESC LIMIT ?""",
            params,
        )
        rows = await db_cursor.fetchall()
        result = [self._row_to_call(row) for row in rows]
        next_cursor = result[-1]["id"] if len(result) == limit else None
        return result, next_cursor

    async def get_call_by_connection_id(self, connection_id: int) -> dict | None:
        cursor = await self.db.execute(
            "SELECT * FROM calls WHERE connection_id = ? ORDER BY started_at DESC LIMIT 1",
            (connection_id,),
        )
        row = await cursor.fetchone()
        return self._row_to_call(row) if row else None

    async def get_display_name(self, number: str) -> str:
        cursor = await self.db.execute(
            "SELECT name FROM contacts WHERE number = ?", (number,)
        )
        row = await cursor.fetchone()
        if row and row["name"]:
            return row["name"]
        return number

    # --- Contacts ---

    async def get_contact(self, number: str) -> dict | None:
        cursor = await self.db.execute(
            "SELECT * FROM contacts WHERE number = ?", (number,)
        )
        row = await cursor.fetchone()
        return self._row_to_contact(row) if row else None

    # --- Helpers ---

    @staticmethod
    def _row_to_contact(row) -> dict:
        data = dict(row)
        data["tags"] = json.loads(data.get("tags") or "[]")
        return data

    @staticmethod
    def _row_to_call(row) -> dict:
        data = dict(row)
        data["is_internal"] = bool(data.get("is_internal", 0))
        return data

    @staticmethod
    def new_call_id() -> str:
        return _uuid7()
