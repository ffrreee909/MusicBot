import asyncio
import hashlib
import hmac
import logging
import os
from collections import OrderedDict
from time import monotonic, time

import psycopg


LOG = logging.getLogger("bot.stats")
SCHEMA = """
CREATE TABLE IF NOT EXISTS bot_users (
    bot_name text NOT NULL,
    user_key text NOT NULL,
    first_seen double precision NOT NULL,
    last_seen double precision NOT NULL,
    PRIMARY KEY (bot_name, user_key)
)
"""
UPSERT = """
INSERT INTO bot_users (bot_name, user_key, first_seen, last_seen)
VALUES (%s, %s, %s, %s)
ON CONFLICT (bot_name, user_key) DO UPDATE SET
    first_seen = LEAST(bot_users.first_seen, EXCLUDED.first_seen),
    last_seen = GREATEST(bot_users.last_seen, EXCLUDED.last_seen)
"""
MAX_PENDING = 4096
STATS_BUTTON = "📊 Статистика"
CONTROL_BUTTONS = {"▶️ Старт", "⏹ Стоп", STATS_BUTTON}


def is_stats_owner(user_id):
    owner_id = os.environ.get("STATS_OWNER_ID", "").strip()
    return bool(owner_id) and str(user_id) == owner_id


def owner_keyboard(chat_id, keyboard):
    from telegram import ReplyKeyboardMarkup, ReplyKeyboardRemove
    if is_stats_owner(chat_id):
        return ReplyKeyboardMarkup([*keyboard.keyboard, [STATS_BUTTON]],
                                   resize_keyboard=True, is_persistent=True)
    rows = [[button for button in row if button.text not in CONTROL_BUTTONS]
            for row in keyboard.keyboard]
    rows = [row for row in rows if row]
    if rows:
        return ReplyKeyboardMarkup(rows, resize_keyboard=True, is_persistent=True)
    return ReplyKeyboardRemove()


class UserStats:
    def __init__(self, name):
        self.name = name
        self.database_url = os.environ.get("STATS_DATABASE_URL", "").strip()
        self.owner_id = os.environ.get("STATS_OWNER_ID", "").strip()
        self.recent = OrderedDict()
        self.pending = {}
        self.report_times = OrderedDict()
        self.lock = asyncio.Lock()
        self.task = None
        self.next_retry = 0.0

    def observe(self, user_id, token):
        if not self.database_url:
            return
        key = hmac.new(token.encode(), str(user_id).encode(), hashlib.sha256).hexdigest()
        now = time()
        if now - self.recent.get(key, 0) >= 30:
            self.recent[key] = now
            self.recent.move_to_end(key)
            if len(self.recent) > MAX_PENDING:
                self.recent.popitem(last=False)
            if key in self.pending or len(self.pending) < MAX_PENDING:
                first, _ = self.pending.get(key, (now, now))
                self.pending[key] = (first, now)
            else:
                LOG.warning("Statistics buffer is full")
        if self.pending and monotonic() >= self.next_retry and (self.task is None or self.task.done()):
            self.task = asyncio.create_task(self.flush())

    async def connect(self):
        return await psycopg.AsyncConnection.connect(
            self.database_url, connect_timeout=5, options="-c statement_timeout=5000",
        )

    async def flush(self):
        async with self.lock:
            while self.pending:
                batch = dict(self.pending)
                try:
                    async with await self.connect() as connection:
                        await connection.execute(SCHEMA)
                        async with connection.cursor() as cursor:
                            await cursor.executemany(UPSERT, [
                                (self.name, key, first, last) for key, (first, last) in batch.items()
                            ])
                    for key, seen in batch.items():
                        if self.pending.get(key) == seen:
                            self.pending.pop(key, None)
                    self.next_retry = 0.0
                except (psycopg.Error, OSError) as error:
                    self.next_retry = monotonic() + 15
                    LOG.warning("Statistics storage temporarily unavailable (%s)", type(error).__name__)
                    return False
            return True

    async def report(self, user_id):
        if not self.owner_id:
            return f"Статистика ещё не настроена. Ваш Telegram ID: {user_id}."
        if str(user_id) != self.owner_id:
            return "Статистика доступна только владельцу."
        if not self.database_url:
            return "База статистики ещё не подключена."
        try:
            if not await self.flush():
                return "База статистики временно недоступна. Попробуйте позже."
            async with await self.connect() as connection:
                await connection.execute(SCHEMA)
                now = time()
                cursor = await connection.execute(
                    "SELECT COUNT(*), "
                    "COUNT(*) FILTER (WHERE last_seen >= %s), "
                    "COUNT(*) FILTER (WHERE last_seen >= %s), "
                    "COUNT(*) FILTER (WHERE last_seen >= %s) "
                    "FROM bot_users WHERE bot_name = %s",
                    (now - 86400, now - 7 * 86400, now - 30 * 86400, self.name),
                )
                total, day, week, month = await cursor.fetchone()
        except (psycopg.Error, OSError) as error:
            LOG.warning("Statistics query failed (%s)", type(error).__name__)
            return "База статистики временно недоступна. Попробуйте позже."
        return (f"📊 {self.name}\n"
                f"Всего уникальных пользователей: {total}\n"
                f"За 24 часа: {day}\nЗа 7 дней: {week}\nЗа 30 дней: {month}\n"
                "Учёт ведётся с момента подключения статистики.")

    def allow_report(self, user_id):
        now = monotonic()
        previous = self.report_times.get(user_id)
        if previous is not None and now - previous < 5:
            return False
        self.report_times[user_id] = now
        self.report_times.move_to_end(user_id)
        if len(self.report_times) > MAX_PENDING:
            self.report_times.popitem(last=False)
        return True

    def install_ptb(self, application):
        from telegram.ext import CommandHandler, MessageHandler, TypeHandler, filters
        from telegram import Update

        async def observe(update, context):
            user = update.effective_user
            chat = update.effective_chat
            message = update.effective_message
            text = (getattr(message, "text", None) or "").strip()
            command = text.split(maxsplit=1)[0].split("@", 1)[0] if text else ""
            if user and not user.is_bot and chat and chat.type == "private" and command != "/stats" and text != STATS_BUTTON:
                self.observe(user.id, context.bot.token)

        async def report(update, context):
            user = update.effective_user
            if user and not user.is_bot and self.allow_report(user.id):
                await update.effective_message.reply_text(await self.report(user.id))

        application.add_handler(TypeHandler(Update, observe), group=-1)
        application.add_handler(CommandHandler("stats", report, filters=filters.ChatType.PRIVATE), group=0)
        application.add_handler(MessageHandler(filters.ChatType.PRIVATE & filters.Text([STATS_BUTTON]), report), group=0)
