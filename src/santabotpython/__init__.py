import logging
import os
import sqlite3
from pathlib import Path

from telegram.error import TelegramError
from telegram.ext import Application

from .bot import SantaBot
from .storage import Storage


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    token = os.environ.get("TOKEN", "").strip()
    if not token:
        raise SystemExit("Задай TOKEN в переменных окружения.")
    try:
        owner_id = int(os.environ.get("OWNER_ID", ""))
        if owner_id <= 0:
            raise ValueError
    except ValueError:
        raise SystemExit("OWNER_ID должен быть положительным числовым ID Telegram.") from None

    storage = Storage(Path(os.environ.get("DATABASE_PATH", "database.db")))
    try:
        storage.initialize()
    except (sqlite3.Error, ValueError) as exc:
        raise SystemExit(f"Ошибка запуска SQLite: {exc}") from None

    try:
        bot = SantaBot(storage, owner_id)
        application = Application.builder().token(token).post_stop(bot.stop_delivery).build()
        bot.add_handlers(application)
        application.run_polling(allowed_updates=["message", "callback_query"])
    except TelegramError as exc:
        raise SystemExit(f"Ошибка запуска Telegram: {type(exc).__name__}.") from None
