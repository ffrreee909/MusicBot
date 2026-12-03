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
from aiogram import Bot, Dispatcher, F
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import CommandStart
from aiogram.types import LinkPreviewOptions, Message

dp = Dispatcher()
logger = logging.getLogger(__name__)
sources = ("Apple Music", "Deezer")
no_preview = LinkPreviewOptions(is_disabled=True)
recognition_slots = asyncio.Semaphore(2)


@dp.message(CommandStart())
async def start(message: Message):
    await message.answer(
        "Отправь название песни, аудио, голосовое сообщение или видео. "
        "Для распознавания фрагмент звука обрабатывается сервисом AudD."
    )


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


@dp.business_message(F.text, F.chat.type == "private")
async def music_for_contact(message: Message, bot: Bot):
    sender = message.from_user
    connection_id = message.business_connection_id
    query = message.text.strip()
    normalized = normalize(query)
    if (
        not connection_id
        or not sender
        or sender.is_bot
        or message.sender_business_bot
        or sender.id != message.chat.id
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
        connection = await bot.get_business_connection(connection_id)
        if (
            not connection.is_enabled
            or not connection.rights
            or not connection.rights.can_reply
            or sender.id == connection.user.id
        ):
            return

        results = await search_sources(query, exact=True)
        if results:
            results.append(search_links(query))
            await bot.send_message(
                chat_id=message.chat.id,
                business_connection_id=connection_id,
                text="\n\n".join(results),
                parse_mode="HTML",
                link_preview_options=no_preview,
            )
    except TelegramAPIError as exc:
        logger.warning("Telegram rejected a secretary action (%s)", type(exc).__name__)


@dp.message(F.audio | F.voice | F.video | F.video_note | F.document)
async def recognize_media(message: Message, bot: Bot):
    media = message.audio or message.voice or message.video or message.video_note or message.document
    if message.document:
        mime = message.document.mime_type or ""
        suffix = Path(message.document.file_name or "").suffix.lower()
        if not mime.startswith(("audio/", "video/")) and suffix not in {
            ".mp3", ".wav", ".m4a", ".aac", ".ogg", ".opus", ".flac",
            ".mp4", ".mov", ".mkv", ".webm", ".avi", ".m4v",
        }:
            await message.answer("Отправь аудио или видео.")
            return
    if media.file_size and media.file_size > 20_000_000:
        await message.answer("Файл слишком большой. Отправь фрагмент размером до 20 МБ.")
        return
    if not (api_token := os.getenv("AUDD_API_TOKEN", "").strip()):
        await message.answer("Распознавание пока не настроено. Нужен ключ AudD.")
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
                track = await identify_track(clip, api_token)
        except FileNotFoundError:
            await message.answer("На сервере недоступен FFmpeg.")
            return
        except (aiohttp.ClientError, TelegramAPIError, TimeoutError, ValueError, RuntimeError):
            await message.answer("Сервис распознавания сейчас недоступен. Попробуй позже.")
            return

    if not track:
        await message.answer("Песню не удалось распознать. Пришли другой фрагмент с отчётливой музыкой.")
        return
    name = f"{track['artist']} — {track['title']}"[:200]
    await send_search_results(message, name, heading=f"Распознано: {name}")


async def extract_audio(source: Path, clip: Path):
    process = await asyncio.create_subprocess_exec(
        "ffmpeg", "-nostdin", "-loglevel", "error", "-i", str(source),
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


async def identify_track(clip: Path, api_token: str):
    form = aiohttp.FormData()
    form.add_field("api_token", api_token)
    form.add_field("file", clip.read_bytes(), filename="clip.mp3", content_type="audio/mpeg")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=30), trust_env=True
    ) as session:
        async with session.post("https://api.audd.io/", data=form, allow_redirects=False) as response:
            response.raise_for_status()
            payload = await response.json()
    if not isinstance(payload, dict) or payload.get("status") != "success":
        raise RuntimeError("AudD returned an error")
    result = payload.get("result")
    if result is not None and (
        not isinstance(result, dict)
        or not all(isinstance(result.get(key), str) and result[key].strip() for key in ("artist", "title"))
    ):
        raise ValueError("Invalid track metadata")
    return result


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
