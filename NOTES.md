# Implementation Notes

## Part 1 — Foundation

Created the project skeleton and core configuration files:

- `bot/config.py` — frozen `Settings` dataclass loaded from env via `python-dotenv`. Module-level `settings` instance. Raises `ValueError` if `BOT_TOKEN` is missing.
- `bot/strings.py` — flat `STRINGS` dict with SCREAMING_SNAKE keys covering all commands and status/error messages.
- `bot/main.py` — configures logging and prints a single startup line.
- `bot/__main__.py` — entry point for `python -m bot`.
- `.env.example` — every config key with its default and a comment.
- `requirements.txt` — exact pins: aiogram, aiohttp, python-dotenv, pytest.
- Empty `__init__.py` files for all packages (`bot`, `bot/handlers`, `bot/middleware`, `tests`).
- `data/`, `sources/`, `tests/` directories ready for later parts.

## Glossary Rules (for later parts)

- 2D = no 3DS challenge observed. 3D = 3DS enrolled. UNKNOWN = could not be determined. MIXED = both on same BIN.
- 2D is never inferred from a missing record unless the source is flagged `complete_for_scheme`.
- Card line format: PAN|MM|YY|CVV.

## Stack Constraints

- Fully offline: no third-party card APIs, no scraping, no Redis, no Docker.
- sqlite3 for persistence (stdlib).
- All config via `os.environ` with defaults; no hardcoded secrets or IDs.
- Handler errors wrapped: generic user message + reference id; tracebacks logged.
- All user-facing text in `bot/strings.py`.

## GATE

```sh
BOT_TOKEN=test python -c "import bot.config, bot.strings"   # exit 0
BOT_TOKEN=test python -m bot                                 # startup line, exit 0
```

## Pending (later parts)

- `bot/db.py`, `bot/parsing.py`, `bot/classify.py`, `bot/files.py`, `bot/workers.py`, `bot/db_queries.py`
- All `bot/handlers/*.py` command handlers
- `bot/middleware/auth.py`
- Database schema for BIN lookups and card processing
- pytest test suite
