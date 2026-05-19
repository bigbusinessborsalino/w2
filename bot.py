import os
import glob
import asyncio
import logging
import sys
import io
import time
import aiohttp
import re
import urllib.parse
import xml.etree.ElementTree as ET
from PIL import Image
from pyrogram import Client, filters
from pyrogram.types import (
    Message, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery
)
from aiohttp import web
from pyrogram import idle
import downloader

# ── Configuration ─────────────────────────────────────────────────────────────
def get_env_list(var_name, default=[]):
    val = os.getenv(var_name)
    if val:
        return [int(x.strip()) for x in val.split(',') if x.strip().lstrip("-").isdigit()]
    return default

def get_env_int(var_name, default=None):
    val = os.getenv(var_name)
    if val and val.strip().lstrip("-").isdigit():
        return int(val)
    return default

API_ID      = get_env_int("API_ID")
API_HASH    = os.getenv("API_HASH")
BOT_TOKEN   = os.getenv("BOT_TOKEN")
PORT        = get_env_int("PORT", 8000)

ADMIN_IDS   = get_env_list("ADMIN_IDS")
DB_CHANNEL  = get_env_int("DB_CHANNEL")

_split_mb   = os.getenv("SPLIT_SIZE", "2000")
SPLIT_SIZE  = int(_split_mb) * 1024 * 1024 if _split_mb.isdigit() else 2000 * 1024 * 1024

MONGODB_URL   = os.getenv("MONGODB_URL", "")
POLL_INTERVAL = get_env_int("POLL_INTERVAL", 20)   # minutes between RSS polls (default 20)

AD_TEXT        = os.getenv("AD_TEXT", "")
AD_BUTTON_TEXT = os.getenv("AD_BUTTON_TEXT", "")
AD_BUTTON_URL  = os.getenv("AD_BUTTON_URL", "")

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# ── Pyrogram client ───────────────────────────────────────────────────────────
app = Client("anime_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN, in_memory=True)


def is_admin(message: Message) -> bool:
    if not ADMIN_IDS:
        return True
    return bool(message.from_user and message.from_user.id in ADMIN_IDS)


# ── Ad helper ─────────────────────────────────────────────────────────────────
async def _send_ad(chat_id: int):
    if not AD_TEXT:
        return
    keyboard = None
    if AD_BUTTON_TEXT and AD_BUTTON_URL:
        keyboard = InlineKeyboardMarkup(
            [[InlineKeyboardButton(AD_BUTTON_TEXT, url=AD_BUTTON_URL)]]
        )
    try:
        await app.send_message(chat_id, AD_TEXT, reply_markup=keyboard)
    except Exception as e:
        logger.warning("Ad send failed: %s", e)


# ── File splitter ─────────────────────────────────────────────────────────────
async def split_file(file_path: str, split_size: int = SPLIT_SIZE) -> list:
    file_size = os.path.getsize(file_path)
    if file_size <= split_size:
        return [file_path]

    base, ext = os.path.splitext(file_path)

    def _split_sync():
        parts = []
        pnum = 1
        with open(file_path, "rb") as src:
            while True:
                chunk = src.read(split_size)
                if not chunk:
                    break
                part_path = f"{base}.part{pnum:02d}{ext}"
                with open(part_path, "wb") as dst:
                    dst.write(chunk)
                parts.append(part_path)
                pnum += 1
        return parts

    parts = await asyncio.to_thread(_split_sync)
    logger.info("Split %s into %d parts", os.path.basename(file_path), len(parts))
    return parts


# ── Storage ───────────────────────────────────────────────────────────────────
# _all_users    : every user_id that has /start-ed the bot
# _subscriptions: user_id -> {"animes": {"one piece", "__all__"}, "quality": "1080"}
# _seen_episodes: set of ep_keys already processed (won't re-download)
# _episode_cache: ep_key -> [file_id, file_id, ...]  (one per part)
# _episode_meta : ep_key -> {"name": str, "episode": str, "quality": str}

_all_users:     set  = set()
_subscriptions: dict = {}
_seen_episodes: set  = set()
_episode_cache: dict = {}
_episode_meta:  dict = {}
_db_client = None


async def _init_db():
    global _db_client, _all_users, _subscriptions, _seen_episodes, _episode_cache, _episode_meta
    if not MONGODB_URL:
        logger.info("MONGODB_URL not set — all data is in-memory (lost on restart)")
        return
    try:
        from motor.motor_asyncio import AsyncIOMotorClient
        _db_client = AsyncIOMotorClient(MONGODB_URL, serverSelectionTimeoutMS=5000)
        db = _db_client["anime_bot"]
        async for doc in db["users"].find():
            _all_users.add(doc["user_id"])
        async for doc in db["subscriptions"].find():
            uid = doc["user_id"]
            _subscriptions[uid] = {
                "animes": set(doc.get("animes", [])),
                "quality": doc.get("quality", "1080"),
            }
        async for doc in db["seen_episodes"].find():
            _seen_episodes.add(doc["key"])
        async for doc in db["episode_cache"].find():
            _episode_cache[doc["key"]] = doc["file_ids"]
        async for doc in db["episode_meta"].find():
            _episode_meta[doc["key"]] = doc["meta"]
        logger.info(
            "MongoDB loaded: %d users, %d subs, %d seen, %d cached",
            len(_all_users), len(_subscriptions), len(_seen_episodes), len(_episode_cache),
        )
    except Exception as e:
        logger.warning("MongoDB init failed (running in-memory): %s", e)


async def _add_user(user_id: int):
    if user_id in _all_users:
        return
    _all_users.add(user_id)
    if not _db_client:
        return
    db = _db_client["anime_bot"]
    await db["users"].update_one({"user_id": user_id}, {"$set": {"user_id": user_id}}, upsert=True)


async def _save_subscription(user_id: int):
    if not _db_client:
        return
    sub = _subscriptions.get(user_id)
    db = _db_client["anime_bot"]
    if sub:
        await db["subscriptions"].update_one(
            {"user_id": user_id},
            {"$set": {"user_id": user_id, "animes": list(sub["animes"]), "quality": sub.get("quality", "1080")}},
            upsert=True,
        )
    else:
        await db["subscriptions"].delete_one({"user_id": user_id})


async def _mark_seen(key: str):
    _seen_episodes.add(key)
    if not _db_client:
        return
    db = _db_client["anime_bot"]
    await db["seen_episodes"].update_one({"key": key}, {"$set": {"key": key}}, upsert=True)


async def _cache_episode(key: str, file_ids: list, meta: dict):
    _episode_cache[key] = file_ids
    _episode_meta[key]  = meta
    if not _db_client:
        return
    db = _db_client["anime_bot"]
    await db["episode_cache"].update_one(
        {"key": key}, {"$set": {"key": key, "file_ids": file_ids}}, upsert=True
    )
    await db["episode_meta"].update_one(
        {"key": key}, {"$set": {"key": key, "meta": meta}}, upsert=True
    )


# ── Caption / image helpers ───────────────────────────────────────────────────
def _build_caption(title, genres, status):
    hashtag = "".join(x for x in title if x.isalnum())
    return f"**{title}**\n\n➜ **Genres:** {genres}\n➜ **Status:** {status}\n\n#{hashtag}"


_MAX_PHOTO_SIDE = 2560
_MAX_PHOTO_SUM  = 9500


def _resize_for_telegram(raw: bytes) -> io.BytesIO:
    img = Image.open(io.BytesIO(raw)).convert("RGB")
    w, h = img.size
    scale = 1.0
    if w > _MAX_PHOTO_SIDE or h > _MAX_PHOTO_SIDE:
        scale = min(_MAX_PHOTO_SIDE / w, _MAX_PHOTO_SIDE / h)
    if (w * scale) + (h * scale) > _MAX_PHOTO_SUM:
        scale = min(scale, _MAX_PHOTO_SUM / (w + h))
    if scale < 1.0:
        img = img.resize((max(1, int(w * scale)), max(1, int(h * scale))), Image.LANCZOS)
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=92)
    buf.seek(0)
    return buf


async def _download_image_bytes(session: aiohttp.ClientSession, url: str):
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                return _resize_for_telegram(await resp.read())
    except Exception as e:
        logger.warning("Image download failed: %s", e)
    return None


# ── Anime info (Jikan / AniList / Kitsu) ─────────────────────────────────────
def _best_title_score(query: str, candidate_titles: list) -> float:
    def _norm(s: str) -> str:
        return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()

    def _score(q: str, c: str) -> float:
        qn, cn = _norm(q), _norm(c)
        if not qn or not cn:
            return 0.0
        qt, ct = set(qn.split()), set(cn.split())
        if not qt:
            return 0.0
        score = len(qt & ct) / len(qt)
        if qn == cn:
            score += 1.0
        elif cn.startswith(qn):
            score += 0.5
        score -= 0.05 * max(0, len(ct - qt) - 2)
        return score

    return max((_score(query, t) for t in candidate_titles if t), default=0.0)


async def _get_from_jikan(session, anime_name):
    try:
        url = f"https://api.jikan.moe/v4/anime?q={anime_name}&limit=8"
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                results = (await resp.json()).get("data") or []
                if not results:
                    return None, None, 0.0
                def _titles(a):
                    t = [a.get("title_english"), a.get("title"), a.get("title_japanese")]
                    t += [s.get("title", "") for s in (a.get("titles") or [])]
                    t += a.get("title_synonyms") or []
                    return [x for x in t if x]
                best  = max(results, key=lambda a: _best_title_score(anime_name, _titles(a)))
                score = _best_title_score(anime_name, _titles(best))
                title = best.get("title_english") or best.get("title")
                genres = ", ".join(g["name"] for g in best.get("genres", []))
                status = best.get("status", "Unknown")
                image_url = best["images"]["jpg"]["large_image_url"]
                if title and image_url:
                    return _build_caption(title, genres, status), image_url, score
    except Exception as e:
        logger.warning("Jikan failed: %s", e)
    return None, None, 0.0


async def _get_from_anilist(session, anime_name):
    try:
        query = """
        query ($search: String) {
          Page(perPage: 5) {
            media(search: $search, type: ANIME) {
              title { english romaji native }
              genres status
              coverImage { extraLarge }
            }
          }
        }
        """
        async with session.post(
            "https://graphql.anilist.co",
            json={"query": query, "variables": {"search": anime_name}},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            if resp.status == 200:
                results = (((await resp.json()).get("data") or {}).get("Page") or {}).get("media") or []
                if not results:
                    return None, None, 0.0
                def _titles(m):
                    t = m.get("title") or {}
                    return [v for v in [t.get("english"), t.get("romaji"), t.get("native")] if v]
                best  = max(results, key=lambda m: _best_title_score(anime_name, _titles(m)))
                score = _best_title_score(anime_name, _titles(best))
                title = (best.get("title") or {}).get("english") or (best.get("title") or {}).get("romaji")
                genres = ", ".join(best.get("genres") or [])
                status = (best.get("status") or "Unknown").replace("_", " ").title()
                image_url = (best.get("coverImage") or {}).get("extraLarge")
                if title and image_url:
                    return _build_caption(title, genres, status), image_url, score
    except Exception as e:
        logger.warning("AniList failed: %s", e)
    return None, None, 0.0


async def _get_from_kitsu(session, anime_name):
    try:
        url = f"https://kitsu.io/api/edge/anime?filter[text]={urllib.parse.quote(anime_name)}&page[limit]=5"
        async with session.get(url, headers={"Accept": "application/vnd.api+json"},
                               timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                items = (await resp.json()).get("data") or []
                if not items:
                    return None, None, 0.0
                def _titles(item):
                    t = (item.get("attributes") or {}).get("titles") or {}
                    attrs = item.get("attributes") or {}
                    return [v for v in [t.get("en"), t.get("en_jp"), t.get("ja_jp"),
                                        attrs.get("canonicalTitle")] if v]
                best  = max(items, key=lambda i: _best_title_score(anime_name, _titles(i)))
                score = _best_title_score(anime_name, _titles(best))
                attrs = best.get("attributes") or {}
                t     = attrs.get("titles") or {}
                title = t.get("en") or t.get("en_jp") or attrs.get("canonicalTitle")
                status = (attrs.get("status") or "Unknown").replace("_", " ").title()
                image_url = (attrs.get("posterImage") or {}).get("large")
                if title and image_url:
                    return _build_caption(title, "", status), image_url, score
    except Exception as e:
        logger.warning("Kitsu failed: %s", e)
    return None, None, 0.0


async def get_anime_info(anime_name: str):
    async with aiohttp.ClientSession() as session:
        results = await asyncio.gather(
            _get_from_jikan(session, anime_name),
            _get_from_anilist(session, anime_name),
            _get_from_kitsu(session, anime_name),
            return_exceptions=True,
        )
    best_caption, best_image, best_score = None, None, -1.0
    for name, result in zip(["Jikan", "AniList", "Kitsu"], results):
        if isinstance(result, Exception):
            logger.warning("%s raised exception: %s", name, result)
            continue
        caption, image_url, score = result
        if caption and image_url and score > best_score:
            best_caption, best_image, best_score = caption, image_url, score
    return best_caption, best_image


# ── Download via SubsPlease ───────────────────────────────────────────────────
DOWNLOAD_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "downloads")
os.makedirs(DOWNLOAD_DIR, exist_ok=True)


def _name_to_slug(name: str) -> str:
    s = name.lower().strip()
    s = re.sub(r"[^\w\s-]", "", s)
    s = re.sub(r"\s+", "-", s)
    return re.sub(r"-+", "-", s).strip("-")


async def _get_magnet_link(page_slug: str, episode: str, resolution: str):
    try:
        proc = await asyncio.create_subprocess_exec(
            "subsplease-dl", "magnet",
            "--page", page_slug,
            "--episode", str(episode),
            "--quality", str(resolution),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await asyncio.wait_for(proc.communicate(), timeout=30.0)
        output = (out + err).decode(errors="replace").strip()
        collapsed = re.sub(r"\s+", "", output)
        m = re.search(r"(magnet:\?[^\s]+)", collapsed)
        if m:
            return m.group(1)
        logger.warning("subsplease-dl: no magnet in output")
    except Exception as e:
        logger.error("subsplease-dl magnet error: %s", e)
    return None


def _make_progress_bar(pct: float, width: int = 20) -> str:
    filled = int(width * pct / 100)
    return "[" + "█" * filled + "░" * (width - filled) + "]"


async def _download_via_subsplease(anime_name: str, episode: str, resolution: str, on_progress=None):
    safe_name = re.sub(r"[^\w]", "_", anime_name)
    slug      = _name_to_slug(anime_name)
    logger.info("subsplease-dl: slug '%s' for '%s'", slug, anime_name)

    magnet = await _get_magnet_link(slug, episode, resolution)
    if not magnet:
        return None

    ep_dir = os.path.join(DOWNLOAD_DIR, f"{safe_name}_ep{episode}_{resolution}p")
    os.makedirs(ep_dir, exist_ok=True)

    try:
        downloaded_file = await downloader.download_magnet(
            magnet, ep_dir, timeout=900, on_progress=on_progress
        )
    except asyncio.TimeoutError:
        logger.warning("libtorrent: download timed out")
        return None

    if not downloaded_file or not os.path.exists(downloaded_file):
        return None

    ext = os.path.splitext(downloaded_file)[1] or ".mkv"
    final_path = os.path.join(DOWNLOAD_DIR, f"Ep_{episode}_{safe_name}_{resolution}p{ext}")
    os.rename(downloaded_file, final_path)
    try:
        os.rmdir(ep_dir)
    except OSError:
        pass

    logger.info("Downloaded: %.1f MB → %s", os.path.getsize(final_path) / 1_048_576, final_path)
    return final_path


# ── SubsPlease RSS ────────────────────────────────────────────────────────────
def _norm_name(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", name.lower()).strip()


def _matches_subscription(rss_name: str, sub_name: str) -> bool:
    n1, n2 = _norm_name(rss_name), _norm_name(sub_name)
    return n2 in n1 or n1 in n2


def _parse_rss_title(title: str):
    """[SubsPlease] Anime Name - 123 (1080p) [HASH].mkv → (name, episode, quality)"""
    m = re.match(r"\[SubsPlease\]\s+(.+?)\s+-\s+(\d+(?:\.\d+)?)\s+\((\d+)p\)", title)
    if m:
        return m.group(1).strip(), m.group(2), m.group(3)
    return None, None, None


async def _fetch_rss(quality: str) -> list:
    url = f"https://subsplease.org/rss/?r={quality}"
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                text = await resp.text()
        root = ET.fromstring(text)
        return [
            {"title": item.findtext("title", ""), "link": item.findtext("link", "")}
            for item in root.findall(".//item")
        ]
    except Exception as e:
        logger.warning("RSS fetch failed (%sp): %s", quality, e)
        return []


# ── Auto-download engine ──────────────────────────────────────────────────────
async def _upload_to_db_channel(parts: list, anime_name: str, episode: str, quality: str) -> list:
    """Upload all parts to DB_CHANNEL and return list of file_ids."""
    file_ids = []
    num_parts = len(parts)
    for idx, part_path in enumerate(parts, start=1):
        lbl = f" | Part {idx}/{num_parts}" if num_parts > 1 else ""
        try:
            msg = await app.send_document(
                DB_CHANNEL,
                document=part_path,
                caption=f"[SubsPlease] {anime_name} — Ep {episode} ({quality}p){lbl}",
                force_document=True,
            )
            if msg and msg.document:
                file_ids.append(msg.document.file_id)
        except Exception as e:
            logger.warning("DB upload failed part %d: %s", idx, e)
    return file_ids


async def _notify_subscribers(anime_name: str, episode: str, quality: str, ep_key: str, image_url: str):
    """Send a notification card with an inline Download button to all relevant users."""
    button = InlineKeyboardMarkup([[
        InlineKeyboardButton(f"📥 Download Ep {episode}", callback_data=f"get_ep:{ep_key}")
    ]])
    notify_text = (
        f"🆕 **New Episode Alert!**\n\n"
        f"📺 **{anime_name}**\n"
        f"🎬 Episode **{episode}** ({quality}p)\n\n"
        f"Tap the button below to get the file instantly!"
    )

    # Who gets notified:
    # - If subscriptions exist → only matching subscribers
    # - If nobody has subscribed yet → all users who started the bot
    if _subscriptions:
        recipients = [
            uid for uid, sub in _subscriptions.items()
            if "__all__" in sub["animes"]
            or any(_matches_subscription(anime_name, a) for a in sub["animes"])
        ]
    else:
        recipients = list(_all_users)

    if not recipients:
        logger.info("No recipients for %s ep%s — nobody subscribed yet", anime_name, episode)
        return

    for uid in recipients:
        try:
            if image_url:
                async with aiohttp.ClientSession() as s:
                    img = await _download_image_bytes(s, image_url)
                if img:
                    await app.send_photo(uid, photo=img, caption=notify_text, reply_markup=button)
                    continue
            await app.send_message(uid, notify_text, reply_markup=button)
        except Exception as e:
            logger.warning("Notify failed for %d: %s", uid, e)

    logger.info("Notified %d users: %s ep%s %sp", len(recipients), anime_name, episode, quality)


async def _process_episode(anime_name: str, episode: str, quality: str, ep_key: str) -> bool:
    """
    Full pipeline for one new episode:
      1. Download via SubsPlease torrent
      2. Split if > SPLIT_SIZE
      3. Upload parts to DB_CHANNEL
      4. Save file_ids to MongoDB
      5. Notify subscribers with inline button
      6. Clean up disk

    Returns True on success, False if download failed (will retry next poll).
    """
    logger.info("Processing: %s ep%s %sp", anime_name, episode, quality)

    # Download
    final_path = await _download_via_subsplease(anime_name, episode, quality)
    if not final_path:
        logger.warning("Download failed for %s ep%s %sp — will retry in %d min", anime_name, episode, quality, POLL_INTERVAL)
        return False  # Don't mark as seen — retry next poll

    # Split
    parts = await split_file(final_path)
    num_parts = len(parts)
    if num_parts > 1 and os.path.exists(final_path) and final_path not in parts:
        os.remove(final_path)

    # Upload to DB_CHANNEL
    file_ids = []
    if DB_CHANNEL:
        file_ids = await _upload_to_db_channel(parts, anime_name, episode, quality)
    else:
        logger.warning("DB_CHANNEL not set — file will not be cached")

    # Cache in memory + MongoDB
    meta = {"name": anime_name, "episode": episode, "quality": quality}
    await _cache_episode(ep_key, file_ids, meta)

    # Fetch cover image for notification
    _, image_url = await get_anime_info(anime_name)

    # Notify subscribers with inline button
    await _notify_subscribers(anime_name, episode, quality, ep_key, image_url)

    # Clean up disk
    for p in parts:
        try:
            if os.path.exists(p):
                os.remove(p)
        except OSError:
            pass

    await _mark_seen(ep_key)
    logger.info("Done: %s ep%s %sp (%d parts cached)", anime_name, episode, quality, num_parts)
    return True


async def _poll_and_distribute():
    logger.info("Polling SubsPlease RSS (1080p + 720p)…")
    found_new = 0

    # Poll both qualities; only download what subscribers actually want
    wanted_qualities = {sub.get("quality", "1080") for sub in _subscriptions.values()} if _subscriptions else {"1080"}

    for quality in wanted_qualities:
        items = await _fetch_rss(quality)
        for item in items:
            anime_name, episode, _ = _parse_rss_title(item["title"])
            if not anime_name or not episode:
                continue

            ep_key = f"{_norm_name(anime_name)}|{episode}|{quality}"

            # Already processed (success or marked skip)
            if ep_key in _seen_episodes:
                continue

            # Check if at least one subscriber wants this anime
            if _subscriptions:
                wanted = any(
                    "__all__" in sub["animes"]
                    or any(_matches_subscription(anime_name, a) for a in sub["animes"])
                    for sub in _subscriptions.values()
                    if sub.get("quality", "1080") == quality
                )
                if not wanted:
                    await _mark_seen(ep_key)
                    continue

            success = await _process_episode(anime_name, episode, quality, ep_key)
            if success:
                found_new += 1

    logger.info("Poll done — %d new episode(s) processed", found_new)


async def _auto_download_loop():
    await asyncio.sleep(30)  # let bot start first
    logger.info("Auto-download poller started — checking every %d min", POLL_INTERVAL)
    while True:
        try:
            await _poll_and_distribute()
        except Exception as e:
            logger.error("Poller error: %s", e)
        await asyncio.sleep(POLL_INTERVAL * 60)


# ── Callback: user clicks "📥 Download Ep X" button ─────────────────────────
@app.on_callback_query(filters.regex(r"^get_ep:"))
async def get_ep_callback(client, query: CallbackQuery):
    ep_key  = query.data[7:]   # strip "get_ep:"
    file_ids = _episode_cache.get(ep_key)
    meta     = _episode_meta.get(ep_key, {})

    if not file_ids:
        await query.answer("⏳ Still processing — try again in a moment!", show_alert=True)
        return

    await query.answer("✅ Sending your file now…")
    await _send_ad(query.from_user.id)

    num_parts  = len(file_ids)
    anime_name = meta.get("name", "Anime")
    episode    = meta.get("episode", "?")
    quality    = meta.get("quality", "1080")

    for idx, fid in enumerate(file_ids, start=1):
        lbl     = f" | Part {idx}/{num_parts}" if num_parts > 1 else ""
        caption = f"**{anime_name}** — Ep **{episode}** ({quality}p){lbl} ✅"
        try:
            await app.send_document(query.from_user.id, document=fid, caption=caption)
        except Exception as e:
            logger.warning("File delivery failed for %d: %s", query.from_user.id, e)


# ── Web health check ──────────────────────────────────────────────────────────
async def web_server():
    server = web.Application()
    server.router.add_get("/", lambda r: web.Response(text="Bot is running!"))
    runner = web.AppRunner(server)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    logger.info("Web server started on port %s", PORT)


async def check_channels():
    if not DB_CHANNEL:
        logger.warning("DB_CHANNEL not set — files will not be cached")
        return
    try:
        chat = await app.get_chat(DB_CHANNEL)
        logger.info("DB_CHANNEL OK: %s", chat.title)
    except Exception as e:
        logger.warning("Cannot access DB_CHANNEL: %s", e)


# ── /start ────────────────────────────────────────────────────────────────────
@app.on_message(filters.command("start") & filters.private)
async def start(client, message: Message):
    await _add_user(message.from_user.id)
    await message.reply_text(
        "👋 **Welcome to Anime DL Bot!**\n\n"
        "I automatically download new anime episodes the moment they appear on SubsPlease "
        "and send you a notification with a download button.\n\n"
        "**Subscribe to get notified:**\n"
        "`/subscribe One Piece` — 1080p notifications\n"
        "`/subscribe Naruto -r 720` — 720p notifications\n"
        "`/subscribe all` — every anime on SubsPlease\n\n"
        "**Manage subscriptions:**\n"
        "`/mysubscriptions` — see your list\n"
        "`/unsubscribe One Piece` — remove one\n"
        "`/unsubscribe all` — remove all\n\n"
        "**Manual download:**\n"
        "`/anime One Piece -e 1162 -r 720`\n\n"
        "Powered by **SubsPlease** 🎌"
    )


# ── /anime (manual download) ──────────────────────────────────────────────────
@app.on_message(filters.command("anime") & filters.private)
async def anime_download(client, message: Message):
    user_id   = message.from_user.id
    user_name = message.from_user.first_name or "there"

    command_text = message.text.split(" ", 1)
    if len(command_text) < 2 or "-e" not in command_text[1] or "-r" not in command_text[1]:
        await message.reply_text(
            "Usage: `/anime <name> -e <episode> -r <resolution>`\n"
            "Example: `/anime One Piece -e 1162 -r 720`"
        )
        return

    args       = command_text[1]
    parts      = args.split("-e")
    anime_name = parts[0].strip()
    rest       = parts[1].split("-r")
    episode    = rest[0].strip()
    resolution = re.sub(r"\D", "", rest[1].strip())

    if not resolution:
        await message.reply_text("Please give a valid resolution: 360, 720, or 1080.")
        return

    ep_key = f"{_norm_name(anime_name)}|{episode}|{resolution}"

    # Check cache first
    if ep_key in _episode_cache:
        file_ids  = _episode_cache[ep_key]
        meta      = _episode_meta.get(ep_key, {})
        num_parts = len(file_ids)
        await message.reply_text(f"✅ Found in cache! Sending **{anime_name}** Ep **{episode}** ({resolution}p)…")
        await _send_ad(user_id)
        for idx, fid in enumerate(file_ids, start=1):
            lbl = f" | Part {idx}/{num_parts}" if num_parts > 1 else ""
            await app.send_document(user_id, document=fid,
                                    caption=f"**{anime_name}** — Ep **{episode}** ({resolution}p){lbl} ✅")
        return

    status_msg = await message.reply_text(f"🔍 Looking up **{anime_name}**…")

    # Anime info card
    caption, image_url = await get_anime_info(anime_name)
    if caption and image_url:
        try:
            async with aiohttp.ClientSession() as dl_session:
                img_bytes = await _download_image_bytes(dl_session, image_url)
            if img_bytes:
                await app.send_photo(user_id, photo=img_bytes, caption=caption)
            else:
                await app.send_photo(user_id, photo=image_url, caption=caption)
        except Exception as e:
            logger.warning("Info card send failed: %s", e)

    await status_msg.edit_text(
        f"📡 **{anime_name}** — Ep **{episode}** ({resolution}p)\nConnecting to peers…"
    )

    # Download with progress
    async def on_progress(stats: dict):
        try:
            phase = stats.get("phase", "downloading")
            pct   = stats.get("progress_pct", 0.0)
            dl_mb = stats.get("downloaded_mb", 0.0)
            tot   = stats.get("total_mb", 0.0)
            spd   = stats.get("down_kb", 0.0)
            seeds = stats.get("num_seeds", 0)
            leech = stats.get("num_leechers", 0)
            if phase == "metadata":
                text = f"📡 **{anime_name}** — Ep **{episode}** ({resolution}p)\nConnecting to peers…"
            elif phase == "done":
                text = f"✅ **{anime_name}** — Ep **{episode}** ({resolution}p)\nDownload complete! Uploading…"
            else:
                bar   = _make_progress_bar(pct)
                speed = f"{spd:,.0f} KB/s" if spd < 1024 else f"{spd / 1024:.1f} MB/s"
                text  = (
                    f"📥 **{anime_name}** — Ep **{episode}** ({resolution}p)\n"
                    f"{bar} **{pct:.1f}%**\n"
                    f"📦 {dl_mb:.1f} / {tot:.1f} MB\n"
                    f"⬇️ {speed}   🌱 {seeds} seeds · {leech} peers"
                )
            await status_msg.edit_text(text)
        except Exception:
            pass

    final_path = await _download_via_subsplease(anime_name, episode, resolution, on_progress=on_progress)

    if not final_path:
        await status_msg.edit_text(
            f"❌ Could not download **{anime_name}** Ep **{episode}** ({resolution}p).\n"
            f"The episode may not be on SubsPlease yet."
        )
        return

    # Split + upload
    file_size = os.path.getsize(final_path)
    if file_size > SPLIT_SIZE:
        await status_msg.edit_text(
            f"✂️ **{anime_name}** — Ep **{episode}** ({resolution}p)\n"
            f"File is {file_size / 1_048_576:.0f} MB — splitting into parts…"
        )

    split_parts = await split_file(final_path)
    num_parts   = len(split_parts)
    is_split    = num_parts > 1
    if is_split and os.path.exists(final_path) and final_path not in split_parts:
        os.remove(final_path)

    _last_up = [0.0]
    stored_msgs = []

    for idx, part_path in enumerate(split_parts, start=1):
        part_size  = os.path.getsize(part_path)
        part_label = f" | Part {idx}/{num_parts}" if is_split else ""
        await status_msg.edit_text(
            f"📤 **{anime_name}** — Ep **{episode}** ({resolution}p){part_label}\n"
            f"Uploading ({part_size / 1_048_576:.1f} MB)…"
        )
        _last_up[0] = 0.0

        async def upload_progress(current, total, _sm=status_msg, _a=anime_name, _ep=episode,
                                   _r=resolution, _pl=part_label, _last=_last_up):
            now = time.time()
            if now - _last[0] < 8 and current < total:
                return
            _last[0] = now
            pct = current * 100 / total
            bar = _make_progress_bar(pct)
            try:
                await _sm.edit_text(
                    f"📤 **{_a}** — Ep **{_ep}** ({_r}p){_pl}\n"
                    f"{bar} **{pct:.1f}%**\n"
                    f"📦 {current / 1_048_576:.1f} / {total / 1_048_576:.1f} MB\n"
                    f"⬆️ Uploading…"
                )
            except Exception:
                pass

        stored_id = None
        if DB_CHANNEL:
            try:
                msg = await app.send_document(
                    DB_CHANNEL, document=part_path,
                    caption=f"[SubsPlease] {anime_name} — Ep {episode} ({resolution}p){part_label}",
                    force_document=True, progress=upload_progress,
                )
                if msg and msg.document:
                    stored_id = msg.document.file_id
            except Exception as e:
                logger.warning("DB store failed part %d: %s", idx, e)
        stored_msgs.append((part_path, stored_id))

    # Cache
    cached_ids = [fid for _, fid in stored_msgs if fid]
    if cached_ids:
        await _cache_episode(ep_key, cached_ids,
                             {"name": anime_name, "episode": episode, "quality": resolution})

    await status_msg.delete()
    await _send_ad(user_id)

    for idx, (part_path, stored_id) in enumerate(stored_msgs, start=1):
        lbl     = f" | Part {idx}/{num_parts}" if is_split else ""
        caption = f"**{anime_name}** — Ep **{episode}** ({resolution}p){lbl} ✅"
        try:
            if stored_id:
                await app.send_document(user_id, document=stored_id, caption=caption)
            elif os.path.exists(part_path):
                await app.send_document(user_id, document=part_path, caption=caption, force_document=True)
        except Exception as e:
            await message.reply_text(f"❌ Failed to send part {idx}/{num_parts}: {e}")

    for p in split_parts:
        try:
            if os.path.exists(p):
                os.remove(p)
        except OSError:
            pass


# ── /subscribe ────────────────────────────────────────────────────────────────
@app.on_message(filters.command("subscribe") & filters.private)
async def subscribe_cmd(client, message: Message):
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await message.reply_text(
            "**How to subscribe:**\n\n"
            "`/subscribe One Piece` — 1080p auto-notifications\n"
            "`/subscribe Naruto -r 720` — 720p auto-notifications\n"
            "`/subscribe all` — every anime on SubsPlease\n\n"
            "Use `/unsubscribe <name>` or `/mysubscriptions` to manage."
        )
        return

    raw = args[1].strip()
    quality = "1080"
    if " -r " in raw:
        p = raw.split(" -r ", 1)
        raw     = p[0].strip()
        quality = re.sub(r"\D", "", p[1]) or "1080"

    user_id = message.from_user.id
    await _add_user(user_id)

    if user_id not in _subscriptions:
        _subscriptions[user_id] = {"animes": set(), "quality": quality}
    _subscriptions[user_id]["quality"] = quality

    if raw.lower() == "all":
        _subscriptions[user_id]["animes"] = {"__all__"}
        await _save_subscription(user_id)
        await message.reply_text(
            f"✅ Subscribed to **all anime** in **{quality}p**!\n"
            f"You'll get a notification with a download button every time a new episode drops."
        )
    else:
        _subscriptions[user_id]["animes"].discard("__all__")
        _subscriptions[user_id]["animes"].add(raw.lower())
        await _save_subscription(user_id)
        await message.reply_text(
            f"✅ Subscribed to **{raw}** in **{quality}p**!\n"
            f"You'll be notified automatically when new episodes release."
        )


# ── /unsubscribe ──────────────────────────────────────────────────────────────
@app.on_message(filters.command("unsubscribe") & filters.private)
async def unsubscribe_cmd(client, message: Message):
    args    = message.text.split(maxsplit=1)
    user_id = message.from_user.id

    if len(args) < 2 or args[1].strip().lower() == "all":
        _subscriptions.pop(user_id, None)
        await _save_subscription(user_id)
        await message.reply_text("✅ Unsubscribed from all anime.")
        return

    anime = args[1].strip().lower()
    if user_id in _subscriptions:
        _subscriptions[user_id]["animes"].discard(anime)
        if not _subscriptions[user_id]["animes"]:
            _subscriptions.pop(user_id, None)
        await _save_subscription(user_id)
    await message.reply_text(f"✅ Unsubscribed from **{args[1].strip()}**.")


# ── /mysubscriptions ──────────────────────────────────────────────────────────
@app.on_message(filters.command("mysubscriptions") & filters.private)
async def my_subscriptions(client, message: Message):
    user_id = message.from_user.id
    sub     = _subscriptions.get(user_id)
    if not sub or not sub.get("animes"):
        await message.reply_text(
            "You have no active subscriptions.\n\n"
            "Use `/subscribe <anime name>` to start getting automatic episode notifications."
        )
        return
    quality = sub.get("quality", "1080")
    animes  = sub["animes"]
    if "__all__" in animes:
        text = f"📋 **Your Subscriptions**\n\n🌐 All anime on SubsPlease ({quality}p)"
    else:
        lines = "\n".join(f"• {a.title()}" for a in sorted(animes))
        text  = f"📋 **Your Subscriptions** ({quality}p)\n\n{lines}\n\nUse `/unsubscribe <name>` to remove."
    await message.reply_text(text)


# ── Admin: /broadcast ─────────────────────────────────────────────────────────
@app.on_message(filters.command("broadcast") & filters.private)
async def broadcast(client, message: Message):
    if not is_admin(message):
        return
    text = message.text.split(" ", 1)
    if len(text) < 2:
        await message.reply_text("Usage: /broadcast <message>")
        return
    broadcast_text = text[1]
    sent, failed = 0, 0
    for uid in list(_all_users):
        try:
            await app.send_message(uid, broadcast_text)
            sent += 1
        except Exception:
            failed += 1
    await message.reply_text(f"📢 Broadcast done — {sent} sent, {failed} failed.")


# ── Startup ───────────────────────────────────────────────────────────────────
async def main():
    await app.start()
    await _init_db()
    await check_channels()
    await web_server()
    asyncio.create_task(_auto_download_loop())
    logger.info("Bot is fully running…")
    await idle()


if __name__ == "__main__":
    logger.info("Bot Starting…")
    loop = asyncio.get_event_loop()
    loop.run_until_complete(main())
