"""Phone number resolver chain — contacts DB, tellows.de, dasTelefonbuch.de."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import quote

import aiohttp
from bs4 import BeautifulSoup

from . import phone_number as pn
from .db import Database

_LOGGER = logging.getLogger(__name__)

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)


@dataclass
class ResolveResult:
    number: str
    name: str | None = None
    tags: list[str] = field(default_factory=list)
    notes: str | None = None
    spam_score: int | None = None
    source: str = ""
    cached: bool = False

    def to_dict(self) -> dict:
        return {
            "number": self.number,
            "name": self.name,
            "tags": self.tags,
            "notes": self.notes,
            "spam_score": self.spam_score,
            "source": self.source,
            "cached": self.cached,
        }


class ResolverChain:
    """Chain-of-responsibility resolver. Returns first successful match."""

    def __init__(self, db: Database, country_code: str = "49") -> None:
        self._db = db
        self._country_code = country_code
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={"User-Agent": USER_AGENT},
            timeout=aiohttp.ClientTimeout(total=15),
        )

    async def stop(self) -> None:
        if self._session:
            await self._session.close()
            self._session = None

    async def resolve(self, number: str) -> ResolveResult | None:
        """Resolve a phone number through the chain: contacts → tellows → dasTelefonbuch."""
        if not number or number == "anonymous":
            return None

        # 1. Local contacts database
        result = await self._resolve_sqlite(number)
        if result:
            return result

        # 2. Tellows (spam scores)
        result = await self._resolve_tellows(number)
        if result:
            return result

        # 3. DasTelefonbuch (reverse lookup)
        result = await self._resolve_dastelefon(number)
        if result:
            return result

        return None

    # --- SQLite contacts ---

    async def _resolve_sqlite(self, number: str) -> ResolveResult | None:
        contact = await self._db.get_contact(number)
        if not contact:
            return None
        _LOGGER.debug("SQLite match for %s: %s", number, contact.get("name"))
        return ResolveResult(
            number=number,
            name=contact.get("name"),
            tags=contact.get("tags", []),
            notes=contact.get("notes"),
            spam_score=contact.get("spam_score"),
            source="sqlite",
        )

    # --- Tellows.de ---

    async def _resolve_tellows(self, number: str) -> ResolveResult | None:
        cached = await self._db.get_cached(number, "tellows")
        if cached:
            return ResolveResult(
                number=number,
                name=cached.get("name"),
                tags=cached.get("tags", []),
                spam_score=cached.get("spam_score"),
                source="tellows",
                cached=True,
            )

        if not self._session:
            return None

        url = f"https://www.tellows.de/num/{quote(number, safe='')}"
        try:
            async with self._session.get(url) as resp:
                if resp.status != 200:
                    return None
                html = await resp.text()
        except aiohttp.ClientError:
            _LOGGER.exception("Tellows request failed for %s", number)
            return None

        result = self._parse_tellows(number, html)
        if result:
            await self._db.set_cached(number, "tellows", result.to_dict(), 7)
        return result

    @staticmethod
    def _parse_tellows(number: str, html: str) -> ResolveResult | None:
        soup = BeautifulSoup(html, "html.parser")

        spam_score: int | None = None
        score_img = soup.select_one("#tellowsscore > div > a > img.scoreimage")
        if score_img:
            alt = str(score_img.get("alt", ""))
            if ": Score " in alt:
                try:
                    spam_score = int(alt.split(": Score ")[-1].strip())
                except (ValueError, TypeError):
                    pass

        name: str | None = None
        headline = soup.select_one("h1.phonepagetitle")
        if headline:
            raw = headline.get_text(strip=True)
            if " - " in raw:
                name = raw.split(" - ", 1)[1].strip()

        tags: list[str] = []
        caller_type = soup.select_one("span.callertype")
        if caller_type:
            t = caller_type.get_text(strip=True)
            if t:
                tags.append(t)

        ratings_el = soup.select_one("span.numratings")
        if ratings_el:
            try:
                if int(ratings_el.get_text(strip=True).split()[0]) == 0:
                    return None
            except (ValueError, IndexError):
                pass

        if not name and spam_score is None:
            return None

        return ResolveResult(
            number=number,
            name=name or f"Tellows Score: {spam_score}",
            tags=tags,
            spam_score=spam_score,
            source="tellows",
        )

    # --- DasTelefonbuch.de ---

    async def _resolve_dastelefon(self, number: str) -> ResolveResult | None:
        cached = await self._db.get_cached(number, "dastelefon")
        if cached:
            return ResolveResult(
                number=number,
                name=cached.get("name"),
                tags=cached.get("tags", []),
                notes=cached.get("notes"),
                source="dastelefon",
                cached=True,
            )

        if not self._session:
            return None

        national = pn.to_dialable(number, self._country_code)
        url = f"https://www.dastelefonbuch.de/R%C3%BCckw%C3%A4rtssuche/{national}"
        try:
            async with self._session.get(url) as resp:
                if resp.status != 200:
                    return None
                html = await resp.text()
        except aiohttp.ClientError:
            _LOGGER.exception("DasTelefonbuch request failed for %s", number)
            return None

        result = self._parse_dastelefon(number, html)
        if result:
            await self._db.set_cached(number, "dastelefon", result.to_dict(), 30)
        return result

    @staticmethod
    def _parse_dastelefon(number: str, html: str) -> ResolveResult | None:
        soup = BeautifulSoup(html, "html.parser")

        name: str | None = None
        for selector in ("div.vcard div.name a", "div.entry__title"):
            tag = soup.select_one(selector)
            if tag:
                name = tag.get_text(strip=True)
                break

        if not name:
            return None

        notes: str | None = None
        for selector in ("div.vcard address", "div.entry__address"):
            tag = soup.select_one(selector)
            if tag:
                notes = tag.get_text(strip=True)
                break

        tags: list[str] = []
        for selector in ("div.vcard div.category", "span.entry__category"):
            tag = soup.select_one(selector)
            if tag:
                t = tag.get_text(strip=True)
                if t:
                    tags.append(t)
                break

        return ResolveResult(
            number=number,
            name=name,
            tags=tags,
            notes=notes,
            source="dastelefon",
        )
