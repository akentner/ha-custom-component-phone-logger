"""Phone number normalization to E.164 format."""

import logging
import re

_LOGGER = logging.getLogger(__name__)


def normalize(
    number: str,
    country_code: str = "49",
    local_area_code: str = "",
) -> str:
    """Normalize a phone number to E.164 format (+CCXXXXXXXXX)."""
    if not number:
        return number

    if number == "anonymous":
        return number

    cleaned = re.sub(r"[\s\-\./\(\)]", "", number.strip())
    if not cleaned:
        return ""

    if cleaned.startswith("+"):
        return "+" + re.sub(r"\D", "", cleaned[1:])

    if cleaned.startswith("00"):
        return "+" + re.sub(r"\D", "", cleaned[2:])

    if cleaned.startswith("0"):
        return "+" + country_code + re.sub(r"\D", "", cleaned[1:])

    digits = re.sub(r"\D", "", cleaned)
    if not digits:
        return number

    if local_area_code:
        return "+" + country_code + local_area_code + digits

    return digits


def to_dialable(e164: str, country_code: str = "49") -> str:
    """Convert E.164 to national dialable format (with leading 0)."""
    if e164.startswith("+" + country_code):
        return "0" + e164[1 + len(country_code) :]
    if e164.startswith("+"):
        return e164[1:]
    return e164
