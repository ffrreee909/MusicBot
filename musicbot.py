import asyncio
import html
import hashlib
import hmac
import logging
import os
import re
import unicodedata
from pathlib import Path
from urllib.parse import quote, urlsplit
from tempfile import TemporaryDirectory
from time import monotonic

import aiohttp
import psycopg
from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, CommandStart
from aiogram.types import FSInputFile, KeyboardButton, LinkPreviewOptions, Message, ReplyKeyboardMarkup, ReplyKeyboardRemove
from shazamio import Shazam

from rate_limit import RateLimit
from user_stats import STATS_BUTTON, UserStats, is_stats_owner

dp = Dispatcher()
logger = logging.getLogger(__name__)
sources = ("Apple Music", "Deezer")
no_preview = LinkPreviewOptions(is_disabled=True)
recognition_slots = asyncio.Semaphore(2)
tiktok_metadata_lock = asyncio.Lock()
tiktok_next_request = 0.0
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
        "Отправь название песни, ссылку на TikTok, YouTube, Spotify или SoundCloud, аудио, голосовое сообщение или видео. "
        "Для распознавания звуковой отпечаток отправляется в Shazam. "
        "Чтобы сохранить полный аудиофайл в своей медиатеке, отправь его с подписью /saveaudio. "
        "Подпись /audio к видео извлечёт звук всего присланного видео.",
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


LIBRARY_SCHEMA = """
CREATE TABLE IF NOT EXISTS music_library (
    user_key text NOT NULL,
    artist_key text NOT NULL,
    title_key text NOT NULL,
    artist text NOT NULL,
    title text NOT NULL,
    file_id text NOT NULL,
    PRIMARY KEY (user_key, artist_key, title_key)
)
"""


def library_user_key(user_id, token):
    return hmac.new(token.encode(), str(user_id).encode(), hashlib.sha256).hexdigest()


async def save_library_track(user_id, token, artist, title, file_id):
    if not stats.database_url:
        return False
    key = library_user_key(user_id, token)
    try:
        async with await stats.connect() as connection:
            await connection.execute(LIBRARY_SCHEMA)
            await connection.execute(
                "INSERT INTO music_library (user_key, artist_key, title_key, artist, title, file_id) "
                "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (user_key, artist_key, title_key) "
                "DO UPDATE SET artist=EXCLUDED.artist, title=EXCLUDED.title, file_id=EXCLUDED.file_id",
                (key, normalize(artist), normalize(title), artist, title, file_id),
            )
        return True
    except (psycopg.Error, OSError) as error:
        logger.warning("Library storage unavailable (%s)", type(error).__name__)
        return False


async def find_library_tracks(user_id, token, query, artist=None, title=None):
    if not stats.database_url:
        return []
    key = library_user_key(user_id, token)
    expected = normalize(query)
    try:
        async with await stats.connect() as connection:
            await connection.execute(LIBRARY_SCHEMA)
            if artist and title:
                cursor = await connection.execute(
                    "SELECT artist,title,file_id FROM music_library WHERE user_key=%s AND artist_key=%s AND title_key=%s",
                    (key, normalize(artist), normalize(title)),
                )
            else:
                cursor = await connection.execute(
                    "SELECT artist,title,file_id FROM music_library WHERE user_key=%s AND "
                    "(artist_key=%s OR title_key=%s OR artist_key || ' ' || title_key=%s OR "
                    "title_key || ' ' || artist_key=%s) ORDER BY artist_key,title_key LIMIT 3",
                    (key, expected, expected, expected, expected),
                )
            return await cursor.fetchall()
    except (psycopg.Error, OSError) as error:
        logger.warning("Library lookup unavailable (%s)", type(error).__name__)
        return []


@dp.message(F.chat.type == "private", F.audio, F.caption.startswith("/saveaudio"))
async def save_audio(message: Message, bot: Bot):
    if not message.from_user or message.business_connection_id:
        return
    audio = message.audio
    caption = (message.caption or "").removeprefix("/saveaudio").strip()
    artist, title = audio.performer or "", audio.title or ""
    if " — " in caption:
        artist, title = caption.split(" — ", 1)
    artist, title = artist.strip()[:150], title.strip()[:150]
    if not artist or not title or not normalize(artist) or not normalize(title):
        await message.answer("Добавь подпись: /saveaudio Исполнитель — Название")
        return
    if await save_library_track(message.from_user.id, bot.token, artist, title, audio.file_id):
        await message.answer(f"Сохранено в твоей медиатеке: {artist} — {title}")
    else:
        await message.answer("Медиатека временно недоступна. Попробуй позже.")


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
        tracks = []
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
                if artist and title:
                    tracks.append((artist, title))

        if links:
            return source + ":\n" + "\n".join(links[:3 if exact else 5]), tracks
        return ("" if exact else source + ":\nНичего не найдено"), []
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        return ("" if exact else source + ": источник временно недоступен"), []


async def search_sources(query, exact=False):
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=12), trust_env=True
    ) as session:
        results = await asyncio.gather(
            *(search(session, source, query, exact=exact) for source in sources)
        )
    tracks = list(dict.fromkeys(track for _, rows in results for track in rows))
    return [result for result, _ in results if result], tracks


def soundcloud_track_url(value):
    if not isinstance(value, str):
        return None
    url = urlsplit(value)
    parts = url.path.strip("/").split("/")
    if (url.scheme != "https" or url.netloc != "soundcloud.com" or len(parts) != 2
            or parts[0] in {"search", "discover", "charts", "you", "stations"}
            or not all(re.fullmatch(r"[A-Za-z0-9_-]+", part) for part in parts)):
        return None
    return f"https://soundcloud.com/{parts[0]}/{parts[1]}"


def soundcloud_slug(value):
    ascii_text = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode()
    return "-".join(re.findall(r"[a-z0-9]+", ascii_text.lower()))


async def verify_soundcloud(session, url, query, artist, title):
    if not soundcloud_track_url(url):
        return None
    try:
        async with session.get("https://soundcloud.com/oembed", params={"format": "json", "url": url}) as response:
            if response.status != 200:
                return None
            data = await response.json(content_type=None)
        author = data.get("author_name") or ""
        display_title = data.get("title") or ""
        suffix = f" by {author}"
        if author and display_title.casefold().endswith(suffix.casefold()):
            display_title = display_title[:-len(suffix)]
        credited = normalize(f"{author} {display_title}")
        title_credit = normalize(display_title)
        if artist and title:
            exact = normalize(f"{artist} {title}")
            valid = credited == exact or title_credit == exact or (
                normalize(author) == normalize(artist) and title_credit == normalize(title)
            )
        else:
            expected = normalize(query)
            valid = expected in {credited, title_credit}
        return url if valid else None
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, AttributeError):
        return None


async def soundcloud_candidates(session, query):
    try:
        async with session.get("https://openwhyd.org/search", params={"context": "addTrack", "q": query}) as response:
            response.raise_for_status()
            rows = await response.json(content_type=None)
        if not isinstance(rows, list):
            return []
        links = []
        for row in rows:
            if not isinstance(row, dict) or normalize(row.get("name") or "") != normalize(query):
                continue
            identifier = row.get("eId") or ""
            if identifier.startswith("/sc/"):
                url = soundcloud_track_url("https://soundcloud.com/" + identifier[4:].split("#", 1)[0])
                if url and url not in links:
                    links.append(url)
        return links[:3]
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, AttributeError):
        return []


async def find_soundcloud(query, artist=None, title=None):
    if not (artist and title) and " — " in query:
        artist, title = query.split(" — ", 1)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=6), trust_env=True) as session:
        guessed = []
        if artist and title:
            artist_slug, title_slug = soundcloud_slug(artist), soundcloud_slug(title)
            if artist_slug and title_slug:
                for handle in dict.fromkeys((artist_slug.replace("-", ""), artist_slug)):
                    guessed.append(f"https://soundcloud.com/{handle}/{title_slug}")
        verified = await asyncio.gather(*(verify_soundcloud(session, url, query, artist, title) for url in guessed))
        if result := next((url for url in verified if url), None):
            return result
        candidates = await soundcloud_candidates(session, query)
        verified = await asyncio.gather(*(verify_soundcloud(session, url, query, artist, title) for url in candidates))
        return next((url for url in verified if url), None)


async def search_links(query, artist=None, title=None, tracks=()):
    encoded = quote(query, safe="")
    soundcloud = None
    if artist and title:
        soundcloud = await find_soundcloud(query, artist, title)
    else:
        expected = normalize(query)
        matches = [(artist, title) for artist, title in tracks if expected in {
            normalize(artist), normalize(title), normalize(f"{artist} {title}"),
            normalize(f"{title} {artist}"),
        }]
        candidates = (matches or list(tracks))[:3]
        links = await asyncio.gather(*(find_soundcloud(f"{artist} — {title}", artist, title)
                                       for artist, title in candidates))
        soundcloud = next((url for url in links if url), None)
        if soundcloud is None:
            soundcloud = await find_soundcloud(query)
    soundcloud_link = (f'<a href="{html.escape(soundcloud, quote=True)}">SoundCloud</a>'
                       if soundcloud else "SoundCloud: трек не подтверждён")
    return (
        f'<a href="https://www.youtube.com/results?search_query={encoded}">YouTube</a>'
        f' | <a href="https://open.spotify.com/search/{encoded}">Spotify</a>'
        f' | {soundcloud_link}'
    )


TIKTOK_HOSTS = {"tiktok.com", "www.tiktok.com", "m.tiktok.com", "vm.tiktok.com", "vt.tiktok.com"}


def tiktok_public_url(query):
    try:
        url = urlsplit(query)
    except ValueError:
        return None
    host = url.netloc.lower()
    if url.scheme not in {"http", "https"} or host not in TIKTOK_HOSTS:
        return None
    path = url.path
    if host in {"vm.tiktok.com", "vt.tiktok.com"}:
        valid = re.fullmatch(r"/[A-Za-z0-9_-]+/?", path)
    else:
        valid = re.fullmatch(r"/@[A-Za-z0-9_.-]+/(?:video|photo)/\d+/?|/t/[A-Za-z0-9_-]+/?", path)
    return f"https://{host}{path}" if valid else None


async def resolve_tiktok_track(url):
    global tiktok_next_request
    try:
        async with tiktok_metadata_lock:
            await asyncio.sleep(max(0.0, tiktok_next_request - monotonic()))
            tiktok_next_request = monotonic() + 1.1
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12), trust_env=True) as session:
            async with session.get("https://www.tikwm.com/api/", params={"url": url}) as response:
                response.raise_for_status()
                payload = await response.json(content_type=None)
        if payload.get("code") != 0:
            return None
        music = (payload.get("data") or {}).get("music_info") or {}
        title, artist = music.get("title"), music.get("author")
        if not isinstance(title, str) or not title.strip():
            return None
        title = title.strip()[:150]
        if normalize(title).startswith(("original sound", "original audio")) or normalize(title) in {"sound", "audio"}:
            return None
        artist = artist.strip()[:150] if isinstance(artist, str) else ""
        if music.get("original") or not artist:
            return {"title": title, "artist": artist, "original": True}
        return {"title": title, "artist": artist, "original": False}
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, AttributeError):
        return None


async def resolve_music_link(query):
    try:
        parsed = urlsplit(query)
    except ValueError:
        return None
    if parsed.scheme not in {"http", "https"}:
        return None
    endpoints = {
        "youtube.com": "https://www.youtube.com/oembed",
        "www.youtube.com": "https://www.youtube.com/oembed",
        "music.youtube.com": "https://www.youtube.com/oembed",
        "youtu.be": "https://www.youtube.com/oembed",
        "soundcloud.com": "https://soundcloud.com/oembed",
        "www.soundcloud.com": "https://soundcloud.com/oembed",
        "open.spotify.com": "https://open.spotify.com/oembed",
    }
    if not (endpoint := endpoints.get(parsed.netloc.lower())):
        return None
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8), trust_env=True) as session:
            async with session.get(endpoint, params={"url": query, "format": "json"}) as response:
                response.raise_for_status()
                details = await response.json(content_type=None)
        title = details.get("title")
        if isinstance(title, str) and title.strip():
            author = details.get("author_name") or ""
            if endpoint == "https://soundcloud.com/oembed" and author and title.endswith(f" by {author}"):
                title = title[:-len(f" by {author}")]
                if " - " not in title and " — " not in title:
                    title = f"{author} — {title}"
            return title.strip()[:200]
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, AttributeError):
        pass
    return None


@dp.message(F.text)
async def music(message: Message, bot: Bot):
    query = message.text.strip()
    if not query:
        return
    await message.answer("Ищу музыку...")
    if query.startswith(("https://", "http://")):
        link = query.split()[0][:2000]
        if tiktok_url := tiktok_public_url(link):
            track = await resolve_tiktok_track(tiktok_url)
            if not track:
                await message.answer("TikTok не указал название музыки или сервис временно недоступен. "
                                     "Пришли видео файлом, и я попробую распознать звук.")
                return
            title, artist = track["title"], track["artist"]
            if track["original"]:
                heading = f"Звук TikTok: {title}"
                if artist:
                    heading += f" (автор загрузки: {artist})"
                await send_search_results(message, title, heading=heading, bot=bot)
            else:
                name = f"{artist} — {title}"
                await send_search_results(message, name, heading=f"Трек в TikTok: {name}",
                                          artist=artist, title=title, bot=bot)
            return
        if not (resolved := await resolve_music_link(link)):
            await message.answer("Не удалось получить название по ссылке. Напиши исполнителя и название трека.")
            return
        query = resolved
    await send_search_results(message, query[:200], bot=bot)


async def send_search_results(message: Message, query: str, heading: str = "", *, artist=None, title=None, bot=None):
    if artist and title:
        (results, _), platform_links = await asyncio.gather(search_sources(query), search_links(query, artist, title))
    else:
        results, tracks = await search_sources(query)
        platform_links = await search_links(query, tracks=tracks)
        if not heading:
            expected = normalize(query)
            if match := next(((artist, title) for artist, title in tracks if expected in {
                normalize(title), normalize(f"{artist} {title}"), normalize(f"{title} {artist}"),
            }), None):
                heading = f"Найдено: {match[0]} — {match[1]}"
            elif match_artist := next((artist for artist, _ in tracks if normalize(artist) == expected), None):
                heading = f"Исполнитель: {match_artist}"
    results.append(platform_links)
    if heading:
        results.insert(0, f"<b>{html.escape(heading)}</b>")
    await message.answer(
        "\n\n".join(results), parse_mode="HTML", link_preview_options=no_preview
    )
    if bot and message.chat.type == "private" and message.from_user and not message.business_connection_id:
        saved = await find_library_tracks(message.from_user.id, bot.token, query, artist, title)
        for saved_artist, saved_title, file_id in saved:
            try:
                await message.answer_audio(file_id, title=saved_title, performer=saved_artist,
                                           caption="Полный аудиофайл из твоей медиатеки")
            except TelegramAPIError as error:
                logger.warning("Saved audio unavailable (%s)", type(error).__name__)
                await message.answer("Сохранённый аудиофайл временно недоступен. Отправь его заново с /saveaudio.")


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

        results, tracks = await search_sources(query, exact=True)
        if results:
            results.append(await search_links(query, tracks=tracks))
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


@dp.message(F.chat.type == "private", media_filter, F.caption == "/audio")
async def extract_full_uploaded_audio(message: Message, bot: Bot):
    if message.business_connection_id:
        return
    media = message.audio or message.voice or message.video or message.video_note or message.document
    if not media or (media.file_size and media.file_size > 20_000_000):
        await message.answer("Отправь видео или аудио размером до 20 МБ.")
        return
    if recognition_slots.locked():
        await message.answer("Обработка занята. Попробуй немного позже.")
        return
    async with recognition_slots:
        try:
            with TemporaryDirectory() as folder:
                source = Path(folder) / "upload"
                output = Path(folder) / "audio.mp3"
                await bot.download(media, destination=source, timeout=45)
                if not await extract_audio(source, output, full=True):
                    await message.answer("Не удалось извлечь звук из файла.")
                    return
                if output.stat().st_size > 49_000_000:
                    await message.answer("Аудиофайл больше допустимого размера Telegram.")
                    return
                await message.answer_audio(FSInputFile(output), title="Звук исходного файла",
                                           caption="Весь звук из отправленного тобой файла")
        except (FileNotFoundError, aiohttp.ClientError, TelegramAPIError, TimeoutError, ValueError, OSError) as error:
            logger.warning("Full audio extraction failed (%s)", type(error).__name__)
            await message.answer("Не удалось обработать файл. Попробуй позже.")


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
    await send_search_results(message, name, heading=f"Распознано: {name}", artist=track["artist"], title=track["title"], bot=bot)


async def extract_audio(source: Path, clip: Path, *, full=False):
    options = ["-ac", "2", "-b:a", "128k", "-fs", "50000000"] if full else [
        "-t", "12", "-ac", "1", "-ar", "22050", "-b:a", "64k",
    ]
    process = await asyncio.create_subprocess_exec(
        "ffmpeg", "-nostdin", "-loglevel", "error", "-protocol_whitelist", "file",
        "-i", str(source),
        "-map", "0:a:0", *options, str(clip),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        return await asyncio.wait_for(process.wait(), timeout=120 if full else 25) == 0 and clip.stat().st_size > 0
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
