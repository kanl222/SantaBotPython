import asyncio
import logging
import sqlite3
from asyncio import sleep, to_thread
from contextlib import suppress
from datetime import timedelta

from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ChatType
from telegram.error import BadRequest, Forbidden, RetryAfter, TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from .draw import message_parts
from .storage import Registration, Storage

logger = logging.getLogger(__name__)

PRIVATE_CHAT = "Открой личный чат с ботом и отправь /start."
PROMPTS = {
    Registration.NAME: "Напиши, пожалуйста, своё ФИО.",
    Registration.LETTER: "Теперь напиши письмо Тайному Санте 🎅",
    Registration.COMPLETE: "🎁 Регистрация завершена! Жди жеребьёвку.",
}


class SantaBot:
    def __init__(self, storage: Storage, owner_id: int) -> None:
        self.storage = storage
        self.owner_id = owner_id
        self.draw_lock = asyncio.Lock()
        self.delivery_task: asyncio.Task[None] | None = None

    def add_handlers(self, application: Application) -> None:
        application.add_handler(CommandHandler("start", self.start, filters.UpdateType.MESSAGE))
        application.add_handler(CommandHandler("list", self.list_users, filters.UpdateType.MESSAGE))
        application.add_handler(CommandHandler("draw", self.draw, filters.UpdateType.MESSAGE))
        application.add_handler(CallbackQueryHandler(self.join, pattern=r"^join$"))
        application.add_handler(MessageHandler(
            filters.UpdateType.MESSAGE & filters.ChatType.PRIVATE & filters.TEXT & ~filters.COMMAND,
            self.register,
        ))
        application.add_error_handler(self.error)

    async def start(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await update.message.reply_text(
            "Привет! Это бот Тайного Санты 🎁\nНажми кнопку ниже, чтобы участвовать.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🎅 Участвую", callback_data="join")]]),
        )

    async def join(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        query = update.callback_query
        if update.effective_chat is None or update.effective_chat.type != ChatType.PRIVATE:
            await query.answer(PRIVATE_CHAT, show_alert=True)
            return
        state = await to_thread(self.storage.join, query.from_user.id)
        if state == Registration.COMPLETE:
            await query.answer("Ты уже зарегистрирован 🎄", show_alert=True)
            return
        await query.answer()
        await context.bot.send_message(query.from_user.id, PROMPTS[state])

    async def register(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if update.effective_user is None:
            return
        state = await to_thread(
            self.storage.register_text, update.effective_user.id, update.message.text, update.update_id
        )
        if state is not None:
            await update.message.reply_text(PROMPTS[state])

    async def owner_command(self, update: Update) -> bool:
        if update.effective_user is None or update.effective_user.id != self.owner_id:
            await update.message.reply_text("❌ У тебя нет прав для этой команды.")
            return False
        if update.effective_chat.type != ChatType.PRIVATE:
            await update.message.reply_text(PRIVATE_CHAT)
            return False
        return True

    async def list_users(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self.owner_command(update):
            return
        users = await to_thread(self.storage.users)
        text = "\n".join(f"{row['TelegramID']} - {row['FullName'] or ''}" for row in users)
        for part in message_parts(text or "Список участников пуст."):
            await update.message.reply_text(part)

    async def draw(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self.owner_command(update):
            return
        async with self.draw_lock:
            if self.delivery_task and not self.delivery_task.done():
                text = "Рассылка уже идёт. Я пришлю итог после завершения."
            elif not await to_thread(self.storage.prepare_draw):
                text = "Недостаточно участников."
            else:
                deliveries = await to_thread(self.storage.retryable_deliveries)
                if deliveries:
                    self.delivery_task = asyncio.create_task(
                        self.deliver(context.application, deliveries), name="santa-deliveries"
                    )
                    text = "🎄 Назначения сохранены. Рассылка запущена."
                else:
                    text = await self.delivery_summary()
        await update.message.reply_text(text)

    async def stop_delivery(self, application: Application) -> None:
        if self.delivery_task and not self.delivery_task.done():
            self.delivery_task.cancel()
            with suppress(asyncio.CancelledError):
                await self.delivery_task

    async def deliver(self, application: Application, deliveries: list[sqlite3.Row]) -> None:
        try:
            for delivery in deliveries:
                await self.send_delivery(application.bot, delivery)
            await application.bot.send_message(self.owner_id, await self.delivery_summary())
        except Exception as exc:
            await application.process_error(update=None, error=exc)

    async def send_delivery(self, bot: Bot, delivery: sqlite3.Row) -> None:
        key = (delivery["ParticipantId"], delivery["Part"])
        while await self.claim_delivery(*key):
            try:
                await bot.send_message(delivery["TelegramID"], delivery["Content"])
            except RetryAfter as exc:
                await self.record_delivery(*key, "failed")
                wait = exc.retry_after
                seconds = wait.total_seconds() if isinstance(wait, timedelta) else wait
                await sleep(max(1, seconds))
                continue
            except (BadRequest, Forbidden):
                await self.record_delivery(*key, "failed")
            except TelegramError as exc:
                # The request may have reached Telegram. Keep the saved status unknown.
                logger.warning("Статус доставки неизвестен (%s).", type(exc).__name__)
            else:
                await self.record_delivery(*key, "sent")
            return

    async def claim_delivery(self, participant: int, part: int) -> bool:
        claim = asyncio.create_task(to_thread(self.storage.claim_delivery, participant, part))
        try:
            return await asyncio.shield(claim)
        except asyncio.CancelledError:
            # Cancellation during the SQLite claim happened before any Telegram request.
            if await claim:
                await to_thread(self.storage.finish_delivery, participant, part, "pending")
            raise

    async def record_delivery(self, participant: int, part: int, status: str) -> None:
        # A known Telegram result must be committed even if the worker is stopping.
        write = asyncio.create_task(to_thread(self.storage.finish_delivery, participant, part, status))
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError:
            await write
            raise

    async def delivery_summary(self) -> str:
        counts = await to_thread(self.storage.delivery_counts)
        if counts["sent"] == sum(counts.values()):
            return f"🎄 Жеребьёвка завершена! Назначения получили: {counts['sent']}."
        text = (
            "🎄 Назначения сохранены.\n"
            f"Доставлено: {counts['sent']}\n"
            f"Не отправлено: {counts['failed'] + counts['pending']}\n"
            f"Статус неизвестен: {counts['unknown']}"
        )
        if counts["failed"] or counts["pending"]:
            text += "\nПовтори /draw для неотправленных назначений."
        if counts["unknown"]:
            text += "\nНазначения с неизвестным статусом автоматически не пересылаются."
        return text

    async def error(self, update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
        logger.error("Ошибка обработки Telegram: %s", type(context.error).__name__)
