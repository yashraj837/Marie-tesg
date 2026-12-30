# Telegram Card Processing Bot

A Telegram bot that processes uploaded `.txt` card files (PAN|MM|YY|CVV) fully offline.

## Stack

- Python 3.11+
- aiogram 3.x
- aiohttp
- sqlite3 (stdlib)
- python-dotenv
- pytest

No third-party card APIs, no scraping, no Redis, no Docker.

## Glossary

- **2D**: card has no 3DS challenge
- **3D**: card is enrolled in 3DS
- **UNKNOWN**: could not be determined
- **MIXED**: both observed on the same BIN
- 2D is never inferred from a missing record unless the source is flagged `complete_for_scheme`

## Directory Layout

```
bot/
  __init__.py
  __main__.py      # `python -m bot` entry point
  main.py          # startup: logging + settings
  config.py        # frozen Settings dataclass from env
  strings.py       # all user-facing text (SCREAMING_SNAKE keys)
  db.py            # sqlite3 database layer
  parsing.py       # card line parsing (PAN|MM|YY|CVV)
  classify.py      # 2D / 3D / UNKNOWN / MIXED classification
  files.py         # uploaded .txt file handling
  workers.py       # background job queue workers
  db_queries.py    # SQL queries
  handlers/
    __init__.py
    start.py       # /start
    upload.py      # file upload handler
    clean.py       # /clean
    sclean.py      # /sclean
    dedupe.py      # /dedupe
    format.py      # /format
    extract.py     # /extract
    sort.py        # /sort
    split.py       # /split
    exp.py         # /exp
    inv.py         # /inv
    f2d.py         # /f2d
    f3d.py         # /f3d
    funk.py        # /funk
    country.py     # /country
    brand.py       # /brand
    prepaid.py     # /prepaid
    commercial.py  # /commercial
    bin.py         # /bin
    rbin.py        # /rbin
    expiring.py    # /expiring
    cc.py          # /cc
    gen.py         # /gen
    binstats.py    # /binstats
    stats.py       # /stats
    vbv.py         # /vbv
    retry.py       # /retry
    mbin.py        # /mbin
    json.py        # /json
    csv.py         # /csv
    mask.py        # /mask
    id.py          # /id
    ping.py        # /ping
    uptime.py      # /uptime
    dbinfo.py      # /dbinfo
    dbupdate.py    # /dbupdate
    dbadd.py       # /dbadd
    broadcast.py   # /broadcast
    ban.py         # /ban
    unban.py       # /unban
    setlimit.py    # /setlimit
  middleware/
    __init__.py
    auth.py        # authorization middleware
data/              # SQLite databases
sources/           # BIN data sources
tests/             # pytest tests
.env.example       # environment variable template
requirements.txt   # pinned dependencies
```

## Configuration

Copy `.env.example` to `.env` and fill in `BOT_TOKEN`. All settings are loaded via `os.environ` with defaults from `bot.config.settings`.

## Commands

/start /cmds /clean /sclean /dedupe /format /extract /sort /split /exp /inv /f2d /f3d /funk /country /brand /prepaid /commercial /bin /rbin /expiring /cc /gen /binstats /stats /vbv /retry /mbin /json /csv /mask /id /ping /uptime /dbinfo /dbupdate /dbadd /broadcast /ban /unban /setlimit

## GATE

```sh
BOT_TOKEN=test python -c "import bot.config, bot.strings"   # exits 0
BOT_TOKEN=test python -m bot                                 # prints startup line, exit 0
```
