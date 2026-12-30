from __future__ import annotations

import logging
import sys

from bot.config import settings

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    stream=sys.stdout,
)

LOG = logging.getLogger("bot")


def main() -> None:
    """Load settings, configure logging, print a startup line only."""
    LOG.info(
        "bot starting admin_ids=%s db_path=%s cards_db_path=%s",
        settings.ADMIN_IDS,
        settings.DB_PATH,
        settings.CARDS_DB_PATH,
    )


if __name__ == "__main__":
    main()
