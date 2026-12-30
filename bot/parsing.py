from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Card:
    pan: str
    mm: int
    yy: int
    cvv: str


def luhn(pan: str) -> bool:
    """Return True if *pan* passes the Luhn checksum."""
    digits = [int(c) for c in pan if c.isdigit()]
    if not digits:
        return False
    total = 0
    for pos_from_right, digit in enumerate(reversed(digits)):
        if pos_from_right % 2 == 1:  # double every second digit from the right
            doubled = digit * 2
            if doubled > 9:
                doubled -= 9
            total += doubled
        else:
            total += digit
    return total % 10 == 0


def normalise_pan(pan: str) -> str | None:
    """Strip non-digits from *pan*. Return the digit string if its length is
    13–19, otherwise ``None``."""
    digits = "".join(c for c in pan if c.isdigit())
    if not 13 <= len(digits) <= 19:
        return None
    return digits


def expiry_valid(mm: int, yy: int, now: date | None = None) -> bool:
    """Return True if the expiry month/year is not yet expired.

    Two-digit *yy* maps to 2000+.  The current month counts as valid.
    """
    if not 1 <= mm <= 12:
        return False
    if now is None:
        now = date.today()
    year = 2000 + yy
    if year < now.year:
        return False
    if year == now.year and mm < now.month:
        return False
    return True


def parse_line(raw: str) -> Card | None:
    """Parse a single card line ``PAN|MM|YY|CVV``.

    Accepts ``|``, ``:``, ``/``, space and tab as field separators, and
    ``MM/YY`` or ``MM/YYYY`` for the expiry.  Returns ``None`` for malformed
    lines, failed Luhn, bad PAN length, month outside 1–12, or missing /
    non-numeric CVV.
    """
    parts = [p for p in re.split(r"[|:/\s]+", raw.strip()) if p]
    if len(parts) != 4:
        return None

    pan_raw, mm_raw, yy_raw, cvv_raw = parts

    pan = normalise_pan(pan_raw)
    if pan is None:
        return None

    if not luhn(pan):
        return None

    try:
        mm = int(mm_raw)
    except ValueError:
        return None
    if not 1 <= mm <= 12:
        return None

    if len(yy_raw) == 2:
        yy = int(yy_raw)
    elif len(yy_raw) == 4:
        yy = int(yy_raw) % 100
    else:
        return None

    if not cvv_raw.isdigit():
        return None

    return Card(pan=pan, mm=mm, yy=yy, cvv=cvv_raw)


def extract_cards(text: str) -> list[str]:
    """Extract PANs from *text*.

    Uses a regex for 12–19 digit runs allowing space and dash separators,
    plus a line-based fallback for full ``PAN|MM|YY|CVV`` lines.  Order is
    preserved and duplicates are removed.
    """
    seen: set[str] = set()
    result: list[str] = []

    pattern = re.compile(r"\b\d(?:[\s-]?\d){11,18}\b")
    for match in pattern.finditer(text):
        pan = normalise_pan(match.group())
        if pan is not None and pan not in seen:
            seen.add(pan)
            result.append(pan)

    for line in text.splitlines():
        card = parse_line(line.strip())
        if card is not None and card.pan not in seen:
            seen.add(card.pan)
            result.append(card.pan)

    return result
