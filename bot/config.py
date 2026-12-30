from __future__ import annotations

import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


def _parse_admin_ids(value: str) -> set[int]:
    """Parse ADMIN_IDS from a comma/space separated string of integers."""
    if not value or not value.strip():
        return set()
    ids: set[int] = set()
    for piece in value.replace(",", " ").split():
        try:
            ids.add(int(piece))
        except ValueError as exc:
            raise ValueError(f"ADMIN_IDS must be integers, got {piece!r}") from exc
    return ids


def _parse_int(value: str | None, default: int) -> int:
    """Parse an env var to int, falling back to default when unset or blank."""
    if value is None or not value.strip():
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"expected integer, got {value!r}") from exc


@dataclass(frozen=True)
class Settings:
    """Frozen application settings, every field loaded from the environment."""

    BOT_TOKEN: str
    ADMIN_IDS: set[int]
    MAX_FILE_BYTES: int
    MAX_LINES: int
    WORKER_COUNT: int
    QUEUE_MAX: int
    CHECK_TTL_HOURS: int
    FREE_DAILY_JOBS: int
    PRO_DAILY_JOBS: int
    COOLDOWN_SECONDS: int
    DB_PATH: str
    CARDS_DB_PATH: str
    LOG_LEVEL: str


def load_settings() -> Settings:
    """Load settings from environment variables (via python-dotenv).

    Raises a clear ValueError if BOT_TOKEN is missing.
    """
    token = os.getenv("BOT_TOKEN", "").strip()
    if not token:
        raise ValueError(
            "BOT_TOKEN is required. Set it in .env or the environment."
        )
    return Settings(
        BOT_TOKEN=token,
        ADMIN_IDS=_parse_admin_ids(os.getenv("ADMIN_IDS", "")),
        MAX_FILE_BYTES=_parse_int(os.getenv("MAX_FILE_BYTES"), 5242880),
        MAX_LINES=_parse_int(os.getenv("MAX_LINES"), 100000),
        WORKER_COUNT=_parse_int(os.getenv("WORKER_COUNT"), 4),
        QUEUE_MAX=_parse_int(os.getenv("QUEUE_MAX"), 200),
        CHECK_TTL_HOURS=_parse_int(os.getenv("CHECK_TTL_HOURS"), 48),
        FREE_DAILY_JOBS=_parse_int(os.getenv("FREE_DAILY_JOBS"), 20),
        PRO_DAILY_JOBS=_parse_int(os.getenv("PRO_DAILY_JOBS"), 500),
        COOLDOWN_SECONDS=_parse_int(os.getenv("COOLDOWN_SECONDS"), 5),
        DB_PATH=os.getenv("DB_PATH", "data/bins.sqlite"),
        CARDS_DB_PATH=os.getenv("CARDS_DB_PATH", "data/cards.sqlite"),
        LOG_LEVEL=os.getenv("LOG_LEVEL", "INFO"),
    )


settings = load_settings()
