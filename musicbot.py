import asyncio
import html
import logging
import os
import re
import unicodedata
from pathlib import Path
from urllib.parse import quote
from tempfile import TemporaryDirectory

import aiohttp
from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, CommandStart
from aiogram.types import KeyboardButton, LinkPreviewOptions, Message, ReplyKeyboardMarkup, ReplyKeyboardRemove
from shazamio import Shazam

from rate_limit import RateLimit
from user_stats import STATS_BUTTON, UserStats, is_stats_owner

dp = Dispatcher()
logger = logging.getLogger(__name__)
sources = ("Apple Music", "Deezer")
no_preview = LinkPreviewOptions(is_disabled=True)
recognition_slots = asyncio.Semaphore(2)
START_BUTTON = "▶️ Старт"
STOP_BUTTON = "⏹ Стоп"
CONTROL_KEYBOARD = ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text=START_BUTTON), KeyboardButton(text=STOP_BUTTON)]], resize_keyboard=True, is_persistent=True)
paused = set()
direct_jobs = {}
control_limit = RateLimit(per_user=6, total=60)
stats = UserStats("MusicBot")


def control_keyboard(user_id):
    if is_stats_owner(user_id):
        return ReplyKeyboardMarkup(keyboard=[*CONTROL_KEYBOARD.keyboard, [KeyboardButton(text=STATS_BUTTON)]],
                                   resize_keyboard=True, is_persistent=True)
    return ReplyKeyboardRemove(remove_keyboard=True)


class LimitRequests(BaseMiddleware):
    def __init__(self):
        self.rate_limit = RateLimit(per_user=6, total=60)
        self.active_users = set()

    async def __call__(self, handler, event, data):
        sender = event.from_user
        user_id = sender.id if sender else event.chat.id
        if sender and sender.is_bot:
            return
        direct = event.chat.type == "private" and not event.business_connection_id
        text = event.text or ""
        command = text.split(maxsplit=1)[0].split("@", 1)[0] if text else ""
        if direct and sender and command != "/stats" and text != STATS_BUTTON:
            stats.observe(sender.id, data["bot"].token)
        if direct and (command == "/stats" or text == STATS_BUTTON):
            return await handler(event, data)
        if direct and (text in (START_BUTTON, STOP_BUTTON) or command in ("/start", "/stop")):
            return await handler(event, data)
        if not self.rate_limit.allow(user_id):
            return
        if direct and user_id in paused:
            await event.answer('Бот на паузе. Нажми «Старт».', reply_markup=control_keyboard(user_id))
            return
        if user_id in self.active_users or len(self.active_users) >= 8:
            return
        self.active_users.add(user_id)
        task = asyncio.current_task()
        if direct:
            direct_jobs[user_id] = task
        try:
            return await handler(event, data)
        finally:
            if direct_jobs.get(user_id) is task:
                direct_jobs.pop(user_id, None)
            self.active_users.discard(user_id)


limits = LimitRequests()
dp.message.middleware(limits)
dp.business_message.middleware(limits)


@dp.message(F.chat.type == "private", Command("stats"))
@dp.message(F.chat.type == "private", F.text == STATS_BUTTON)
async def show_stats(message: Message):
    if message.from_user and stats.allow_report(message.from_user.id):
        await message.answer(await stats.report(message.from_user.id))


@dp.message(CommandStart())
@dp.message(F.chat.type == "private", F.text == START_BUTTON)
async def start(message: Message):
    direct = message.chat.type == "private" and not message.business_connection_id
    if direct and message.from_user:
        paused.discard(message.from_user.id)
        if not control_limit.allow(message.from_user.id):
            return
        if message.text == START_BUTTON:
            await message.answer('Бот активен.', reply_markup=control_keyboard(message.chat.id))
            return
    await message.answer(
        "Отправь название песни, аудио, голосовое сообщение или видео. "
        "Для распознавания звуковой отпечаток отправляется в Shazam.",
        reply_markup=control_keyboard(message.chat.id) if direct else None,
    )


@dp.message(F.chat.type == "private", Command("stop"))
@dp.message(F.chat.type == "private", F.text == STOP_BUTTON)
async def stop(message: Message):
    if not message.from_user or message.business_connection_id:
        return
    user_id = message.from_user.id
    if not is_stats_owner(user_id):
        if control_limit.allow(user_id):
            await message.answer('Эта кнопка доступна владельцу.', reply_markup=control_keyboard(user_id))
        return
    paused.add(user_id)
    task = direct_jobs.get(user_id)
    if task is not None and not task.done():
        task.cancel()
    if not control_limit.allow(user_id):
        return
    await message.answer('Бот на паузе. Нажми «Старт», чтобы продолжить.', reply_markup=control_keyboard(user_id))


def normalize(text):
    text = unicodedata.normalize("NFKC", text).casefold()
    return " ".join(re.findall(r"[^\W_]+", text))


async def search(session, source, query, exact=False):
    try:
        if source == "Apple Music":
            url = "https://itunes.apple.com/search"
            params = {"term": query, "entity": "song", "limit": 10 if exact else 5}
        else:
            url = "https://api.deezer.com/search"
            params = {"q": query, "limit": 10 if exact else 5}
        async with session.get(url, params=params) as response:
            response.raise_for_status()
            data = await response.json(content_type=None)
        if "error" in data:
            raise ValueError("API error")

        rows = data.get("results", []) if source == "Apple Music" else data.get("data", [])
        links = []
        for track in rows:
            title = track.get("trackName") or track.get("title") or ""
            artist = track.get("artistName") or track.get("artist", {}).get("name", "")
            link = track.get("trackViewUrl") or track.get("link")
            if not link:
                continue
            if exact and normalize(query) not in {
                normalize(title), normalize(artist),
                normalize(f"{artist} {title}"), normalize(f"{title} {artist}"),
            }:
                continue
            label = html.escape(f"{artist} — {title}")
            entry = f'<a href="{html.escape(link, quote=True)}">{label}</a>'
            if entry not in links:
                links.append(entry)

        if links:
            return source + ":\n" + "\n".join(links[:3 if exact else 5])
        return "" if exact else source + ":\nНичего не найдено"
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        return "" if exact else source + ": источник временно недоступен"


async def search_sources(query, exact=False):
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=12), trust_env=True
    ) as session:
        results = await asyncio.gather(
            *(search(session, source, query, exact=exact) for source in sources)
        )
    return [result for result in results if result]


def search_links(query):
    encoded = quote(query, safe="")
    return (
        f'<a href="https://www.youtube.com/results?search_query={encoded}">Поиск YouTube</a>'
        f' | <a href="https://soundcloud.com/search?q={encoded}">SoundCloud</a>'
        f' | <a href="https://open.spotify.com/search/{encoded}">Spotify</a>'
    )


@dp.message(F.text)
async def music(message: Message):
    query = message.text.strip()[:200]
    if not query:
        return
    await message.answer("Ищу музыку...")
    await send_search_results(message, query)


async def send_search_results(message: Message, query: str, heading: str = ""):
    results = await search_sources(query)
    results.append(search_links(query))
    if heading:
        results.insert(0, f"<b>{html.escape(heading)}</b>")
    await message.answer(
        "\n\n".join(results), parse_mode="HTML", link_preview_options=no_preview
    )


def is_contact_message(message: Message) -> bool:
    sender = message.from_user
    return bool(
        message.business_connection_id
        and sender
        and not sender.is_bot
        and not message.sender_business_bot
        and sender.id == message.chat.id
    )


async def can_reply_to_contact(message: Message, bot: Bot) -> bool:
    connection = await bot.get_business_connection(message.business_connection_id)
    return bool(
        connection.is_enabled
        and connection.rights
        and connection.rights.can_reply
        and message.chat.id != connection.user.id
    )


@dp.business_message(F.text, F.chat.type == "private")
async def music_for_contact(message: Message, bot: Bot):
    query = message.text.strip()
    normalized = normalize(query)
    if (
        not is_contact_message(message)
        or not 1 <= len(query) <= 100
        or not 1 <= len(normalized.split()) <= 10
        or query.startswith("/")
        or "\n" in query
        or "@" in query
        or "://" in query
        or re.search(r"\d{6,}", query)
        or normalized in {
            "привет", "привет как дела", "как дела", "спасибо", "ок",
            "да", "нет", "hi", "hello", "ok", "thanks",
        }
    ):
        return

    try:
        if not await can_reply_to_contact(message, bot):
            return

        results = await search_sources(query, exact=True)
        if results:
            results.append(search_links(query))
            await bot.send_message(
                chat_id=message.chat.id,
                business_connection_id=message.business_connection_id,
                text="\n\n".join(results),
                parse_mode="HTML",
                link_preview_options=no_preview,
            )
    except TelegramAPIError as exc:
        logger.warning("Telegram rejected a secretary action (%s)", type(exc).__name__)


media_filter = F.audio | F.voice | F.video | F.video_note | F.document


@dp.business_message(media_filter, F.chat.type == "private")
async def recognize_contact_media(message: Message, bot: Bot):
    if not is_contact_message(message):
        return
    try:
        if await can_reply_to_contact(message, bot):
            await recognize_media(message, bot)
    except TelegramAPIError as exc:
        logger.warning("Telegram rejected a secretary action (%s)", type(exc).__name__)


@dp.message(media_filter)
async def recognize_media(message: Message, bot: Bot):
    media = message.audio or message.voice or message.video or message.video_note or message.document
    if message.document:
        mime = message.document.mime_type or ""
        suffix = Path(message.document.file_name or "").suffix.lower()
        if not mime.startswith(("audio/", "video/")) and suffix not in {
            ".mp3", ".wav", ".m4a", ".aac", ".ogg", ".opus", ".flac",
            ".mp4", ".mov", ".mkv", ".webm", ".avi", ".m4v",
        }:
            if not message.business_connection_id:
                await message.answer("Отправь аудио или видео.")
            return
    if media.file_size and media.file_size > 20_000_000:
        await message.answer("Файл слишком большой. Отправь фрагмент размером до 20 МБ.")
        return
    if recognition_slots.locked():
        if not message.business_connection_id:
            await message.answer("Распознавание сейчас занято. Попробуй чуть позже.")
        return
    async with recognition_slots:
        await message.answer("Распознаю музыку…")
        try:
            with TemporaryDirectory() as folder:
                source = Path(folder) / "upload"
                clip = Path(folder) / "clip.mp3"
                await bot.download(media, destination=source, timeout=45)
                if not await extract_audio(source, clip):
                    await message.answer("Не удалось извлечь звук. Попробуй другое видео или аудио.")
                    return
                track = await identify_track(clip)
        except FileNotFoundError:
            await message.answer("На сервере недоступен FFmpeg.")
            return
        except (aiohttp.ClientError, TelegramAPIError, TimeoutError, ValueError, RuntimeError) as exc:
            logger.warning("Music recognition failed (%s)", type(exc).__name__)
            await message.answer("Сервис распознавания сейчас недоступен. Попробуй позже.")
            return

    if not track:
        await message.answer("Песню не удалось распознать. Пришли другой фрагмент с отчётливой музыкой.")
        return
    name = f"{track['artist']} — {track['title']}"[:200]
    await send_search_results(message, name, heading=f"Распознано: {name}")


async def extract_audio(source: Path, clip: Path):
    process = await asyncio.create_subprocess_exec(
        "ffmpeg", "-nostdin", "-loglevel", "error", "-protocol_whitelist", "file",
        "-i", str(source),
        "-map", "0:a:0", "-t", "12", "-ac", "1", "-ar", "22050",
        "-b:a", "64k", str(clip),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        return await asyncio.wait_for(process.wait(), timeout=25) == 0 and clip.stat().st_size > 0
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()


async def identify_track(clip: Path):
    async with asyncio.timeout(30):
        async with Shazam() as shazam:
            result = await shazam.recognize(clip)

    if not isinstance(result, dict):
        raise ValueError("Invalid Shazam response")
    track = result.get("track")
    if track is None:
        if result.get("matches") == []:
            return None
        raise ValueError("Invalid Shazam response")
    if not isinstance(track, dict):
        raise ValueError("Invalid Shazam track")
    artist = track.get("subtitle")
    title = track.get("title")
    if not all(isinstance(value, str) and value.strip() for value in (artist, title)):
        raise ValueError("Invalid Shazam track metadata")
    return {"artist": artist.strip(), "title": title.strip()}


async def main():
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    if not token:
        raise SystemExit("Set TELEGRAM_BOT_TOKEN in Railway Variables.")
    async with Bot(token=token) as bot:
        me = await bot.get_me()
        print("Bot connected: @" + me.username, flush=True)
        if not me.can_connect_to_business:
            print("Enable Secretary Mode in @BotFather to connect this bot.", flush=True)
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        logger.error("Bot stopped: %s", type(exc).__name__)
        raise SystemExit(1) from None
