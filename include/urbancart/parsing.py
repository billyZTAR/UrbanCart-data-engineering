"""T3: parse the POS values. Every function raises ValueError for a value it can't accept."""
from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Tashkent")

_TZ_SUFFIX_RE = re.compile(r"(?:Z|[+-]\d{2}:?\d{2})$")
_LOCAL_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%d.%m.%Y %H:%M:%S",
)
_NUMBER_RE = re.compile(r"^-?\d+(?:[.,]\d+)?$")


def parse_sold_at(text: str) -> dt.datetime:
    """'2026-12-05 14:40:47', '05.12.2026 14:40:47' (Tashkent), '2026-12-05T09:40:47Z',
    '2026-12-05T14:40:47+05:00'  ->  timezone-aware datetime in Asia/Tashkent."""
    if not isinstance(text, str):
        raise ValueError(f"Invalid sold_at: {text!r}")
    s = text.strip()
    if not s:
        raise ValueError("Empty sold_at")

    if _TZ_SUFFIX_RE.search(s):
        try:
            parsed = dt.datetime.fromisoformat(s)
        except ValueError as exc:
            raise ValueError(f"Invalid sold_at: {text!r}") from exc
        if parsed.tzinfo is None:
            raise ValueError(f"Invalid sold_at: {text!r}")
        return parsed.astimezone(TZ)

    for fmt in _LOCAL_FORMATS:
        try:
            return dt.datetime.strptime(s, fmt).replace(tzinfo=TZ)
        except ValueError:
            continue

    raise ValueError(f"Invalid sold_at: {text!r}")


def business_date_of(ts: dt.datetime) -> dt.date:
    """The business day of a timestamp: it runs from 04:00 to 03:59:59 next day, Tashkent time."""
    local_ts = ts.astimezone(TZ) if ts.tzinfo is not None else ts.replace(tzinfo=TZ)
    return (local_ts - dt.timedelta(hours=4)).date()


def parse_decimal(text: str) -> Decimal:
    """'12500' -> 12500, '0,848' -> 0.848, '-2' -> -2. Anything else -> ValueError."""
    if not isinstance(text, str):
        raise ValueError(f"Invalid decimal: {text!r}")
    s = text.strip()
    if not _NUMBER_RE.fullmatch(s):
        raise ValueError(f"Invalid decimal: {text!r}")
    try:
        return Decimal(s.replace(",", "."))
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal: {text!r}") from exc


def parse_qty(text: str, unit: str) -> Decimal:
    """Not 0; a whole number when unit == 'pcs'. Negative = refund."""
    val = parse_decimal(text)
    if val == 0:
        raise ValueError("qty cannot be 0")
    if unit == "pcs":
        if val != val.to_integral_value():
            raise ValueError(f"Fractional qty not allowed for pcs: {text!r}")
    elif unit != "kg":
        raise ValueError(f"Unknown unit: {unit!r}")
    return val


def parse_price(text: str) -> Decimal:
    """Greater than 0."""
    val = parse_decimal(text)
    if val <= 0:
        raise ValueError(f"price must be > 0: {text!r}")
    return val


def parse_discount(text: str) -> Decimal:
    """'' -> 0, '0.15' / '0,15' / '15%' -> 0.15. Must be >= 0 and < 1."""
    if not isinstance(text, str):
        raise ValueError(f"Invalid discount: {text!r}")
    s = text.strip()
    if s == "":
        return Decimal("0")
    if s.endswith("%"):
        val = parse_decimal(s[:-1]) / Decimal("100")
    else:
        val = parse_decimal(s)
    if val < 0 or val >= 1:
        raise ValueError(f"discount out of range [0, 1): {text!r}")
    return val
