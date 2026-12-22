import asyncio
import base64
import html
import importlib.metadata
import inspect
import io
import json
import logging
import math
import os
import re
import secrets
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import aiohttp
import yt_dlp
from aiohttp import web
from PIL import Image
from pyrogram import Client, enums, filters, idle
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Message
from yt_dlp.utils import DownloadCancelled

try:
    from yt_dlp.version import __version__ as YTDLP_VERSION
except Exception:  # noqa: BLE001
    YTDLP_VERSION = "unknown"

# ───────────────────────── Configuration ─────────────────────────

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_ID_RAW = os.getenv("API_ID", "").strip()
API_HASH = os.getenv("API_HASH", "").strip()
PORT = int(os.getenv("PORT") or 7860)
MAX_CONCURRENT_JOBS = max(1, int(os.getenv("MAX_CONCURRENT_JOBS") or 2))
CONCURRENT_FRAGMENTS = max(1, int(os.getenv("CONCURRENT_FRAGMENTS") or 4))
UPLOAD_STREAMS = max(1, int(os.getenv("UPLOAD_STREAMS") or 4))
TMP_ROOT = Path(os.getenv("TMP_DIR") or "/tmp/ytdl")
COOKIES_PATH = Path(os.getenv("COOKIES_PATH") or str(TMP_ROOT / "cookies.txt"))
STATE_PATH = TMP_ROOT / "state.json"
# Max size of one Telegram file. Default ~1.9 GB (below Telegram's 2 GB limit).
# For testing the split feature on small videos, set MAX_PART_MB=150 in the environment.
MAX_PART_BYTES = int(max(20.0, min(float(os.getenv("MAX_PART_MB") or 1900), 1950.0)) * 1_000_000)
COOKIE_WARN_DAYS = 14
HISTORY_MAX = 8
MAX_LINKS = 3
INFO_TTL = 600
CACHE_MAX = 300

QUALITY_CHOICES = ("ask", "360", "480", "720", "1080", "1440", "2160", "mp3")
DEFAULT_QUALITY = (os.getenv("DEFAULT_QUALITY") or "ask").strip().lower()
if DEFAULT_QUALITY not in QUALITY_CHOICES:
    DEFAULT_QUALITY = "ask"


def _id_set(name: str) -> set[int]:
    return {int(x) for x in re.split(r"[\s,]+", os.getenv(name, "").strip()) if x.isdigit()}


def _chat_id(name: str) -> int | None:
    try:
        return int(os.getenv(name, "").strip())
    except ValueError:
        return None


DUMP_CHANNEL = _chat_id("DUMP_CHANNEL_ID")  # every finished video/MP3 is copied here automatically
LOG_CHANNEL = _chat_id("LOG_CHANNEL_ID")  # job results, errors and alerts are posted here
BGUTIL_HOME = Path(os.getenv("BGUTIL_HOME") or os.path.expanduser("~/bgutil-ytdlp-pot-provider/server"))
PO_CLIENTS = ["mweb", "tv", "web_safari"]  # clients that can use a PO token from the provider
PROXY_URL = os.getenv("PROXY_URL", "").strip()  # optional: http(s)/socks5 proxy for yt-dlp (helps when YouTube blocks the server IP)
DIAG_TEST_URL = "https://www.youtube.com/watch?v=jNQXAC9IWQ4"
USE_ARIA2 = os.getenv("USE_ARIA2", "").strip().lower() in ("1", "true", "yes")
ADMINS = _id_set("ADMIN_IDS")
PREMIUM_ENV = _id_set("PREMIUM_IDS")  # permanent premium users (extra ones can be added with /premium)
FREE_MAX_HEIGHT = int(os.getenv("FREE_MAX_HEIGHT") or 720)  # free users: up to this quality
TITLE_PREFIX = os.getenv("TITLE_PREFIX", "").strip()  # text placed before the title on every file
_sl = os.getenv("SUPPORT_LINK", "").strip()
SUPPORT_LINK = ("https://t.me/" + _sl.lstrip("@")) if _sl and not _sl.startswith("http") else _sl
BOT_USERNAME = ""
ALLOWED = _id_set("ALLOWED_USERS")  # optional: if set, only these (+ admins) can use the bot

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger(__name__)

if not BOT_TOKEN or not API_ID_RAW.isdigit() or not API_HASH:
    raise RuntimeError("Missing required env vars: BOT_TOKEN, API_ID, API_HASH")

API_ID = int(API_ID_RAW)
TMP_ROOT.mkdir(parents=True, exist_ok=True)

def load_cookies_env() -> bool:
    """Last-resort cookie source: base64 of cookies.txt in the COOKIES_B64 env variable."""
    b64 = os.getenv("COOKIES_B64", "").strip()
    if not b64 or COOKIES_PATH.exists():
        return False
    try:
        COOKIES_PATH.parent.mkdir(parents=True, exist_ok=True)
        COOKIES_PATH.write_bytes(base64.b64decode(b64))
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("Could not load COOKIES_B64: %s", exc)
        return False

YT_URL_RE = re.compile(
    r"https?://(?:www\.|m\.|music\.)?(?:youtube\.com/(?:watch\?[^\s]*v=|shorts/|live/|embed/)|youtu\.be/)[A-Za-z0-9_-]{6,}[^\s]*",
    re.I,
)
YT_ID_RE = re.compile(r"(?:v=|youtu\.be/|shorts/|live/|embed/)([A-Za-z0-9_-]{11})")
TARGET_HEIGHTS = (360, 480, 720, 1080, 1440, 2160)
QUALITY_STYLE = {
    360: ("📱", "360p"),
    480: ("📺", "480p"),
    720: ("🖥", "720p HD"),
    1080: ("⭐", "1080p FHD"),
    1440: ("🔷", "2K QHD"),
    2160: ("💎", "4K UHD"),
}
LOCK_TEXT = "🔒 Premium only. 1080p and above need Premium. Contact the admin to unlock."
DIV = "━━━━━━━━━━━━━━━━"

PENDING_JOBS: dict[str, dict] = {}
RUNNING: dict[str, dict] = {}
WAITING_COOKIES: set[int] = set()
CANCELLED: set[str] = set()
PREMIUM: set[int] = set()
LAST_ALERT: dict[str, float] = {}
FILE_CACHE: dict[str, list[dict]] = {}
HISTORY: dict[str, list[dict]] = {}
SETTINGS: dict[str, dict] = {}
INFO_CACHE: dict[str, tuple[float, dict]] = {}
STATS = {"started": time.time(), "jobs": 0, "ok": 0, "failed": 0, "cancelled": 0, "bytes": 0, "cache_hits": 0}
JOB_SEMAPHORE: asyncio.Semaphore | None = None

try:
    _loop = asyncio.get_event_loop()
except RuntimeError:
    _loop = asyncio.new_event_loop()
    asyncio.set_event_loop(_loop)

_client_kwargs: dict = {}
if "max_concurrent_transmissions" in inspect.signature(Client.__init__).parameters:
    _client_kwargs["max_concurrent_transmissions"] = UPLOAD_STREAMS

app = Client(
    "yt4k_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
    **_client_kwargs,
)


class JobCancelled(DownloadCancelled):
    msg = "Cancelled by user"


class StorageLow(Exception):
    pass


@dataclass
class MsgRef:
    chat_id: int
    message_id: int
    is_photo: bool = False


def ref_of(msg: Message) -> MsgRef:
    return MsgRef(msg.chat.id, msg.id, bool(getattr(msg, "photo", None)))


# ───────────────────────── Helpers ─────────────────────────


def is_admin(user_id: int | None) -> bool:
    return bool(user_id and user_id in ADMINS)


def is_allowed(user_id: int | None) -> bool:
    if not ALLOWED:
        return True
    return bool(user_id and (user_id in ALLOWED or user_id in ADMINS))


def is_premium(user_id: int | None) -> bool:
    return bool(user_id and (is_admin(user_id) or user_id in PREMIUM or user_id in PREMIUM_ENV))


def max_height_for(user_id: int | None) -> int:
    return 10**6 if is_premium(user_id) else FREE_MAX_HEIGHT


def plan_label(user_id: int | None) -> str:
    if is_premium(user_id):
        return "💎 <b>Premium</b>  ·  360p → 4K + MP3"
    return f"🆓 <b>Free</b>  ·  360p → {FREE_MAX_HEIGHT}p + MP3"


def esc(text: str) -> str:
    return html.escape(text or "")


def format_bytes(num: int | float | None) -> str:
    if not num or num <= 0:
        return "N/A"
    val = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024 or unit == "TB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024
    return "N/A"


def format_duration(seconds: int | float | None) -> str:
    if not seconds:
        return "0:00"
    total = max(0, int(seconds))
    hrs, rem = divmod(total, 3600)
    mins, secs = divmod(rem, 60)
    if hrs:
        return f"{hrs}:{mins:02d}:{secs:02d}"
    return f"{mins}:{secs:02d}"


def format_uptime(seconds: float) -> str:
    total = int(seconds)
    d, rem = divmod(total, 86400)
    h, rem = divmod(rem, 3600)
    m, _ = divmod(rem, 60)
    return (f"{d}d " if d else "") + f"{h}h {m}m"


def compact_num(n: int | None) -> str:
    if not n:
        return "—"
    for div, suf in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if n >= div:
            return f"{n / div:.1f}".rstrip("0").rstrip(".") + suf
    return str(int(n))


def format_upload_date(raw: str | None) -> str:
    try:
        return datetime.strptime(raw or "", "%Y%m%d").strftime("%d %b %Y")
    except Exception:
        return "—"


def progress_bar(pct: float, width: int = 12) -> str:
    filled = max(0, min(width, int(round((pct / 100.0) * width))))
    return "▰" * filled + "▱" * (width - filled)


def disk_free() -> int:
    try:
        return shutil.disk_usage(TMP_ROOT).free
    except Exception:
        return 10**12


def cookies_ok() -> bool:
    return COOKIES_PATH.exists() and COOKIES_PATH.stat().st_size > 20


def cookies_age_days() -> float | None:
    if not cookies_ok():
        return None
    return (time.time() - COOKIES_PATH.stat().st_mtime) / 86400


def parse_video_id(url: str) -> str:
    m = YT_ID_RE.search(url or "")
    return m.group(1) if m else ""


def short_side(f: dict) -> int:
    w = f.get("width") or 0
    h = f.get("height") or 0
    return min(w, h) if (w and h) else (h or 0)


def bucket_for(side: int) -> int | None:
    """Map a stream's short side to a standard quality bucket (handles Shorts/portrait + odd ratios)."""
    if side < 200:
        return None
    for t in TARGET_HEIGHTS:
        if side <= t * 1.1:
            return t
    return None


def quality_label(h: int) -> str:
    return QUALITY_STYLE.get(h, ("🎞", f"{h}p"))[1]


def mode_label(mode: str) -> str:
    return "MP3 192k" if mode == "mp3" else quality_label(int(mode))


# ───────────────────────── Errors & alerts ─────────────────────────

NO_RETRY_MARKERS = (
    "private video", "members-only", "members only", "join this channel", "has been removed",
    "video unavailable", "this video is unavailable", "live event will begin", "premieres in",
    "confirm your age", "not made this video available", "blocked it in your country",
)


def friendly_error(err: str) -> tuple[str, bool]:
    """Return (human message, needs_fresh_cookies)."""
    e = (err or "").lower()
    rules = [
        (("private video",), "🔒 This video is private.", False),
        (("members-only", "members only", "join this channel"), "💎 Members-only video — it can't be downloaded.", False),
        (("confirm your age", "age-restricted", "age restricted"), "🔞 Age-restricted video. Cookies from an age-verified account are needed.", True),
        (("confirm you", "not a bot", "cookies are no longer valid", "sign in"), "🍪 YouTube asked for verification. Cookies need a refresh.", True),
        (("not made this video available", "blocked it in your country"), "🌍 This video is blocked in the server's region.", False),
        (("video unavailable", "this video is unavailable", "has been removed", "no longer available", "does not exist", "account associated"), "🚫 This video is unavailable or has been removed.", False),
        (("premieres in", "live event will begin", "will begin in"), "⏳ This is an upcoming premiere/live. Try again after it starts.", False),
        (("live stream",), "📡 Live streams aren't supported. Try after the stream ends.", False),
        (("requested format", "no downloadable formats"), "🎞 YouTube returned no downloadable formats (blocked server IP, stale cookies or missing JS runtime). Admin: run /diag.", True),
        (("no space left",), "💽 Server storage is full. Try a lower quality.", False),
        (("timed out", "timeout", "temporary failure", "connection reset", "connection aborted"), "📡 Network hiccup. Please try again in a moment.", False),
    ]
    for keys, msg, needs in rules:
        if any(k in e for k in keys):
            return msg, needs
    return "⚠️ Something went wrong while processing this video.", False


async def alert_admins(text: str, key: str, cooldown: int = 1800):
    now = time.time()
    if now - LAST_ALERT.get(key, 0) < cooldown:
        return
    LAST_ALERT[key] = now
    await log_event(text)
    for uid in ADMINS:
        try:
            await app.send_message(uid, text, parse_mode=enums.ParseMode.HTML)
        except Exception as exc:  # noqa: BLE001
            log.warning("Admin alert to %s failed: %s", uid, exc)


def cookie_alert_text(err: str = "") -> str:
    head = (
        "YouTube is blocking requests. The cookies file is <b>missing</b> (server restarted)."
        if not cookies_ok()
        else "YouTube is blocking requests, even after trying with and without cookies."
    )
    tail = f"\n\n<code>{esc(err[:180])}</code>" if err else ""
    return (
        "🍪 <b>YouTube blocked a request</b>\n"
        f"{head}\n\n"
        "1️⃣ Run /diag to see exactly what fails\n"
        "2️⃣ If cookies are the problem: incognito login, open <code>youtube.com/robots.txt</code>, export cookies.txt, close the window, then /setcookies\n"
        "3️⃣ If /diag says the IP is blocked: set a PROXY_URL or move the bot to another host"
        f"{tail}"
    )


# ───────────────────────── State (cache / history / settings) ─────────────────────────


def state_load():
    try:
        if STATE_PATH.exists():
            data = json.loads(STATE_PATH.read_text())
            FILE_CACHE.update(data.get("cache", {}))
            HISTORY.update(data.get("history", {}))
            SETTINGS.update(data.get("settings", {}))
            PREMIUM.update(int(x) for x in data.get("premium", []))
    except Exception as exc:  # noqa: BLE001
        log.warning("State load failed: %s", exc)


def state_save():
    try:
        STATE_PATH.write_text(json.dumps({
            "cache": FILE_CACHE, "history": HISTORY, "settings": SETTINGS, "premium": sorted(PREMIUM),
        }))
    except Exception as exc:  # noqa: BLE001
        log.warning("State save failed: %s", exc)


def cache_key(vid: str, mode: str) -> str:
    return f"{vid}|{mode}"


def cache_put(vid: str, mode: str, items: list[dict]):
    key = cache_key(vid, mode)
    FILE_CACHE.pop(key, None)
    FILE_CACHE[key] = items
    while len(FILE_CACHE) > CACHE_MAX:
        FILE_CACHE.pop(next(iter(FILE_CACHE)), None)


def history_add(uid: int, job: dict, mode: str):
    if not job.get("vid"):
        return
    items = [h for h in HISTORY.get(str(uid), []) if not (h["vid"] == job["vid"] and h["mode"] == mode)]
    items.insert(0, {"vid": job["vid"], "mode": mode, "title": job["title"][:60], "label": mode_label(mode)})
    HISTORY[str(uid)] = items[:HISTORY_MAX]


def user_quality(uid: int) -> str:
    return (SETTINGS.get(str(uid)) or {}).get("quality") or DEFAULT_QUALITY


def pick_auto_mode(pref: str, heights: list[int]) -> str | None:
    if pref == "mp3":
        return "mp3"
    if pref.isdigit():
        p = int(pref)
        lower = [h for h in heights if h <= p]
        return str(max(lower)) if lower else str(min(heights))
    return None


def cleanup_tmp():
    for p in TMP_ROOT.glob("job_*"):
        shutil.rmtree(p, ignore_errors=True)
    for pat in ("card_*.jpg", "cover_*.jpg"):
        for p in TMP_ROOT.glob(pat):
            p.unlink(missing_ok=True)


# ───────────────────────── Media helpers ─────────────────────────


def pot_ready() -> bool:
    """True when the PO-token provider script (installed in the Docker image) is present."""
    return (BGUTIL_HOME / "src" / "generate_once.ts").exists() or (BGUTIL_HOME / "build" / "generate_once.js").exists()


def attempt_profiles() -> list[dict]:
    """Ways to talk to YouTube, tried in order until one works."""
    po = pot_ready()
    profs: list[dict] = []
    if cookies_ok():
        if po:
            profs.append({"cookies": True, "clients": PO_CLIENTS})
        profs.append({"cookies": True, "clients": None})
        if not po:
            profs.append({"cookies": True, "clients": ["web_safari", "mweb"]})
    if po:
        profs.append({"cookies": False, "clients": PO_CLIENTS})
    profs.append({"cookies": False, "clients": None})
    profs.append({"cookies": False, "clients": ["android_vr", "tv"]})
    return profs


def profile_name(p: dict) -> str:
    return ("cookies" if p.get("cookies") else "no cookies") + " + " + ("/".join(p["clients"]) if p.get("clients") else "default clients")


def base_ydl_opts(profile: dict | None = None) -> dict:
    profile = profile or {"cookies": True, "clients": None}
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "geo_bypass": True,
        "nocheckcertificate": True,
        "socket_timeout": 30,
        "retries": 5,
        "fragment_retries": 5,
        "concurrent_fragment_downloads": CONCURRENT_FRAGMENTS,
        "http_chunk_size": 10 * 1024 * 1024,
    }
    ea: dict = {}
    if profile.get("clients"):
        ea["youtube"] = {"player_client": list(profile["clients"])}
    if pot_ready():
        ea["youtubepot-bgutilscript"] = {"server_home": [str(BGUTIL_HOME)]}
    if ea:
        opts["extractor_args"] = ea
    if profile.get("cookies", True) and cookies_ok():
        opts["cookiefile"] = str(COOKIES_PATH)
    if PROXY_URL:
        opts["proxy"] = PROXY_URL
    return opts


def prune_pending_jobs():
    cutoff = time.time() - 3600
    stale = [k for k, v in PENDING_JOBS.items() if v.get("created_at", 0) < cutoff]
    for k in stale:
        PENDING_JOBS.pop(k, None)


def estimate_size_for_bucket(formats: list[dict], bucket: int) -> int | None:
    best_video = 0
    best_audio = 0
    for f in formats:
        vcodec = f.get("vcodec") or "none"
        acodec = f.get("acodec") or "none"
        fsize = f.get("filesize") or f.get("filesize_approx") or 0
        if vcodec != "none" and bucket_for(short_side(f)) == bucket:
            best_video = max(best_video, fsize)
        elif acodec != "none" and vcodec == "none":
            best_audio = max(best_audio, fsize)
    total = best_video + best_audio
    return int(total) if total > 0 else None


def _extract_once(url: str, profile: dict | None = None, logger=None, strict: bool = False) -> dict:
    opts = base_ydl_opts(profile)
    if logger is not None:
        opts["logger"] = logger
    opts["format"] = "bv*+ba/b"
    if not strict:
        opts["ignore_no_formats_error"] = True
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
    if info.get("is_live"):
        raise RuntimeError("live stream")
    formats = info.get("formats") or []
    video_fmts = [f for f in formats if (f.get("vcodec") or "none") != "none"]
    if not any((f.get("vcodec") or "none") != "none" or (f.get("acodec") or "none") != "none" for f in formats):
        kinds = ", ".join(sorted({str(f.get("ext")) for f in formats})[:4]) or "nothing"
        raise RuntimeError(f"No downloadable formats returned by YouTube (only: {kinds})")

    heights = sorted({b for b in (bucket_for(short_side(f)) for f in video_fmts) if b})
    if not heights:
        heights = [720]
    size_map = {h: estimate_size_for_bucket(formats, h) for h in heights}
    portrait = (
        sum(1 for f in video_fmts if (f.get("width") or 0) < (f.get("height") or 0)) > len(video_fmts) / 2
        if video_fmts else False
    )
    return {
        "id": info.get("id") or "",
        "title": info.get("title") or "YouTube Video",
        "uploader": info.get("uploader") or info.get("channel") or "YouTube",
        "duration": int(info.get("duration") or 0),
        "thumbnail": info.get("thumbnail"),
        "views": info.get("view_count"),
        "upload_date": info.get("upload_date"),
        "heights": heights,
        "size_map": size_map,
        "portrait": portrait,
    }


def extract_video_info(url: str) -> dict:
    last: Exception | None = None
    for prof in attempt_profiles():
        try:
            info = _extract_once(url, prof)
            info["profile"] = prof
            if last is not None:
                log.info("Info OK after fallback: %s", profile_name(prof))
            return info
        except Exception as exc:  # noqa: BLE001
            low = str(exc).lower()
            if any(k in low for k in NO_RETRY_MARKERS) or "live stream" in low:
                raise
            last = exc
            log.warning("Info failed (%s): %s", profile_name(prof), str(exc)[:160])
    raise last  # type: ignore[misc]


def fetch_preview(url: str, vid: str, dest: str) -> dict | None:
    """Very fast title/channel/thumbnail via YouTube oEmbed, so a card can show up in ~1s."""
    try:
        req = urllib.request.Request(
            "https://www.youtube.com/oembed?format=json&url=" + urllib.parse.quote(url, safe=""),
            headers={"User-Agent": "Mozilla/5.0"},
        )
        with urllib.request.urlopen(req, timeout=6) as resp:
            meta = json.loads(resp.read().decode("utf-8"))
    except Exception:  # noqa: BLE001
        return None
    img = _fetch_image(thumb_candidates(vid, meta.get("thumbnail_url")), Path(dest), 1280, 90)
    return {"title": meta.get("title"), "author": meta.get("author_name"), "img": img}


def preview_caption(pv: dict) -> str:
    return (
        f"🎬 <b>{esc((pv.get('title') or 'YouTube Video')[:180])}</b>\n\n"
        f"👤 <b>{esc(pv.get('author') or 'YouTube')}</b>\n"
        "━━━━━━━━━━━━━━━━\n"
        "⏳ <b>Loading qualities…</b>\n<i>Almost ready</i>"
    )


def warmup_ytdlp():
    """Run one throwaway extraction at boot so the first real link isn't slow (JS solver + caches get warm)."""
    t0 = time.time()
    try:
        _extract_once(DIAG_TEST_URL, None)
        log.info("yt-dlp warm-up done in %.1fs", time.time() - t0)
    except Exception as exc:  # noqa: BLE001
        log.info("yt-dlp warm-up skipped: %s", str(exc)[:120])


async def get_info(url: str) -> dict:
    key = parse_video_id(url) or url
    hit = INFO_CACHE.get(key)
    if hit and time.time() - hit[0] < INFO_TTL:
        return hit[1]
    info = await asyncio.to_thread(extract_video_info, url)
    INFO_CACHE[key] = (time.time(), info)
    while len(INFO_CACHE) > 60:
        INFO_CACHE.pop(next(iter(INFO_CACHE)), None)
    return info


def _fetch_image(urls: list, dest: Path, max_side: int, quality: int) -> str | None:
    for u in urls:
        if not u:
            continue
        try:
            req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = resp.read()
            with Image.open(io.BytesIO(data)) as img:
                img = img.convert("RGB")
                if img.width < 300 and u != urls[-1]:
                    continue
                img.thumbnail((max_side, max_side), Image.Resampling.LANCZOS)
                img.save(dest, "JPEG", quality=quality, optimize=True, subsampling=0)
            return str(dest)
        except Exception:  # noqa: BLE001
            continue
    return None


def thumb_candidates(vid: str, info_thumb: str | None) -> list:
    return [
        f"https://i.ytimg.com/vi/{vid}/maxresdefault.jpg" if vid else None,
        info_thumb,
        f"https://i.ytimg.com/vi/{vid}/mqdefault.jpg" if vid else None,
    ]


def build_card_image(vid: str, info_thumb: str | None, dest: Path) -> str | None:
    return _fetch_image(thumb_candidates(vid, info_thumb), dest, 1280, 90)


def build_cover(vid: str, info_thumb: str | None, dest: Path) -> str | None:
    """Full-size HD cover shown on the video before it is played (Telegram `cover`)."""
    return _fetch_image(thumb_candidates(vid, info_thumb), dest, 1280, 92)


def download_thumbnail(vid: str, info_thumb: str | None, dest_dir: Path) -> str | None:
    # Telegram's classic thumb is capped at 320px / 200 KB, so keep it sharp inside that limit
    return _fetch_image(thumb_candidates(vid, info_thumb), dest_dir / "thumb.jpg", 320, 95)


def probe_duration(file_path: Path) -> float:
    try:
        out = subprocess.check_output(
            [
                "ffprobe", "-v", "error", "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1", str(file_path),
            ],
            stderr=subprocess.DEVNULL,
            timeout=30,
        )
        return max(0.0, float(out.decode().strip()))
    except Exception:
        return 0.0


def probe_dims(file_path: Path) -> tuple[int, int]:
    try:
        out = subprocess.check_output(
            [
                "ffprobe", "-v", "error", "-select_streams", "v:0",
                "-show_entries", "stream=width,height", "-of", "csv=p=0", str(file_path),
            ],
            stderr=subprocess.DEVNULL,
            timeout=30,
        )
        w, h = out.decode().strip().split(",")[:2]
        return int(w), int(h)
    except Exception:
        return 0, 0


def split_video_playable(file_path: Path, out_dir: Path, max_bytes: int = MAX_PART_BYTES) -> list[Path]:
    """Split a large video into playable MP4 parts under max_bytes using stream copy (no re-encode)."""
    total_size = file_path.stat().st_size
    if total_size <= max_bytes:
        return [file_path]

    duration = probe_duration(file_path)
    if duration <= 0:
        raise RuntimeError("Could not read video duration for splitting.")

    num_parts = max(2, math.ceil(total_size / (max_bytes * 0.92)))
    seg_time = max(10, int(math.floor(duration / num_parts)))
    pattern = str(out_dir / "part_%03d.mp4")

    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(file_path),
        "-c", "copy",
        "-map", "0:v:0",
        "-map", "0:a?",
        "-f", "segment",
        "-segment_time", str(seg_time),
        "-reset_timestamps", "1",
        "-movflags", "+faststart",
        pattern,
    ]
    subprocess.run(cmd, check=True, timeout=1800)

    parts = sorted(out_dir.glob("part_*.mp4"))
    if not parts:
        raise RuntimeError("ffmpeg split produced no output parts.")
    final_parts: list[Path] = []
    for p in parts:
        if p.stat().st_size > max_bytes:
            sub_dir = out_dir / f"sub_{p.stem}"
            sub_dir.mkdir(exist_ok=True)
            final_parts.extend(split_video_playable(p, sub_dir, max_bytes))
            p.unlink(missing_ok=True)
        else:
            final_parts.append(p)
    return final_parts


# ───────────────────────── Bot API (colored buttons + HD cover) ─────────────────────────
# Pyrogram 2.0.106 can't set button colors or video covers, so those calls go through the HTTP Bot API.
# style: "success" = green, "danger" = red. No Telegram Premium needed.

_http: aiohttp.ClientSession | None = None


async def bot_api(method: str, data: dict | None = None, files: dict | None = None) -> dict:
    global _http
    if _http is None or _http.closed:
        _http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120))
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    if files:
        form = aiohttp.FormData()
        for k, v in (data or {}).items():
            form.add_field(k, v if isinstance(v, str) else json.dumps(v))
        for name, spec in files.items():
            if isinstance(spec, tuple):
                path, fname, ctype = spec
            else:
                path, fname, ctype = spec, f"{name}.jpg", "image/jpeg"
            form.add_field(name, Path(path).read_bytes(), filename=fname, content_type=ctype)
        async with _http.post(url, data=form) as r:
            return await r.json()
    async with _http.post(url, json=data or {}) as r:
        return await r.json()


def btn(text: str, cb: str, style: str | None = None) -> dict:
    b = {"text": text, "callback_data": cb}
    if style:
        b["style"] = style
    return b


def url_btn(text: str, url: str) -> dict:
    return {"text": text, "url": url}


def to_pyro_markup(markup: dict) -> InlineKeyboardMarkup:
    """Plain (uncolored) fallback if the Bot API call ever fails."""
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(b["text"], url=b["url"]) if "url" in b
            else InlineKeyboardButton(b["text"], callback_data=b["callback_data"])
            for b in row
        ]
        for row in markup["inline_keyboard"]
    ])


async def styled_edit(ref: MsgRef, text: str, markup: dict) -> bool:
    payload = {
        "chat_id": ref.chat_id,
        "message_id": ref.message_id,
        "parse_mode": "HTML",
        "reply_markup": markup,
        ("caption" if ref.is_photo else "text"): text,
    }
    method = "editMessageCaption" if ref.is_photo else "editMessageText"
    res = await bot_api(method, payload)
    if res.get("ok"):
        return True
    if "not modified" in (res.get("description") or "").lower():
        return True
    if res.get("error_code") == 429:
        await asyncio.sleep(int((res.get("parameters") or {}).get("retry_after", 3)))
        return bool((await bot_api(method, payload)).get("ok"))
    log.warning("Styled edit failed: %s", res.get("description"))
    return False


async def safe_edit(msg, text: str, reply_markup=None):
    ref = msg if isinstance(msg, MsgRef) else ref_of(msg)
    if isinstance(reply_markup, dict):
        try:
            if await styled_edit(ref, text, reply_markup):
                return
        except Exception as exc:  # noqa: BLE001
            log.warning("Styled edit error: %s", exc)
        reply_markup = to_pyro_markup(reply_markup)

    async def _do():
        if ref.is_photo:
            await app.edit_message_caption(
                ref.chat_id, ref.message_id, text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup
            )
        else:
            await app.edit_message_text(
                ref.chat_id, ref.message_id, text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup
            )

    try:
        await _do()
    except MessageNotModified:
        pass
    except FloodWait as e:
        await asyncio.sleep(e.value)
        try:
            await _do()
        except Exception:  # noqa: BLE001
            pass
    except Exception:  # noqa: BLE001
        pass


async def delete_ref(ref: MsgRef):
    try:
        await app.delete_messages(ref.chat_id, ref.message_id)
    except Exception:  # noqa: BLE001
        pass


async def apply_cover(chat_id: int, message_id: int, fid: str, caption: str, cover_path: str, w: int, h: int, dur: int) -> bool:
    """Swap in the HD cover on an already-sent video (same file, no re-upload)."""
    media = {
        "type": "video",
        "media": fid,
        "cover": "attach://cover",
        "caption": caption,
        "parse_mode": "HTML",
        "supports_streaming": True,
    }
    if w and h:
        media.update(width=w, height=h)
    if dur:
        media["duration"] = dur
    res = await bot_api(
        "editMessageMedia",
        {"chat_id": chat_id, "message_id": message_id, "media": media},
        files={"cover": cover_path},
    )
    if not res.get("ok"):
        log.warning("Cover apply failed: %s", res.get("description"))
    return bool(res.get("ok"))


async def bot_send_video(chat_id: int, fid: str, caption: str, cover_path: str) -> bool:
    res = await bot_api(
        "sendVideo",
        {"chat_id": chat_id, "video": fid, "caption": caption, "parse_mode": "HTML", "supports_streaming": True, "cover": "attach://cover"},
        files={"cover": cover_path},
    )
    if not res.get("ok"):
        log.warning("Bot API sendVideo failed: %s", res.get("description"))
    return bool(res.get("ok"))


async def log_event(text: str):
    """Post a line to the log channel (via Bot API, so it works for private channels too)."""
    if not LOG_CHANNEL:
        return
    try:
        res = await bot_api(
            "sendMessage",
            {"chat_id": LOG_CHANNEL, "text": text[:4000], "parse_mode": "HTML", "disable_web_page_preview": True},
        )
        if not res.get("ok"):
            log.warning("Log channel post failed: %s", res.get("description"))
    except Exception as exc:  # noqa: BLE001
        log.warning("Log channel error: %s", exc)


async def dump_copy(from_chat: int, message_id: int):
    """Copy a message we just sent into the dump channel (no 'forwarded from' tag)."""
    if not DUMP_CHANNEL:
        return
    try:
        res = await bot_api(
            "copyMessage", {"chat_id": DUMP_CHANNEL, "from_chat_id": from_chat, "message_id": message_id}
        )
        if not res.get("ok"):
            log.warning("Dump copy failed: %s", res.get("description"))
    except Exception as exc:  # noqa: BLE001
        log.warning("Dump copy error: %s", exc)


async def backup_cookies() -> bool:
    """Save cookies.txt into the (private!) log channel and pin it, so it survives server restarts."""
    if not LOG_CHANNEL or not cookies_ok():
        return False
    try:
        res = await bot_api(
            "sendDocument",
            {"chat_id": LOG_CHANNEL, "caption": "🍪 #cookies backup (keep this channel private)", "disable_notification": True},
            files={"document": (str(COOKIES_PATH), "cookies.txt", "text/plain")},
        )
        if not res.get("ok"):
            log.warning("Cookies backup failed: %s", res.get("description"))
            return False
        pin = await bot_api(
            "pinChatMessage",
            {"chat_id": LOG_CHANNEL, "message_id": res["result"]["message_id"], "disable_notification": True},
        )
        if not pin.get("ok"):
            log.warning("Could not pin the cookies backup (give the bot 'Edit messages' admin right): %s", pin.get("description"))
            return False
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("Cookies backup error: %s", exc)
        return False


async def restore_cookies_from_pin() -> bool:
    """On startup: if a newer cookies backup is pinned in the log channel, download it."""
    if not LOG_CHANNEL:
        return False
    try:
        res = await bot_api("getChat", {"chat_id": LOG_CHANNEL})
        pm = (res.get("result") or {}).get("pinned_message") or {}
        doc = pm.get("document")
        if not doc or "#cookies" not in (pm.get("caption") or ""):
            return False
        if cookies_ok() and COOKIES_PATH.stat().st_mtime >= pm.get("date", 0):
            return False
        f = await bot_api("getFile", {"file_id": doc["file_id"]})
        fp = (f.get("result") or {}).get("file_path")
        if not fp:
            return False
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as sess:
            async with sess.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{fp}") as r:
                data = await r.read()
        if b"youtube.com" not in data and b"google.com" not in data:
            return False
        COOKIES_PATH.parent.mkdir(parents=True, exist_ok=True)
        COOKIES_PATH.write_bytes(data)
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("Cookies restore error: %s", exc)
        return False


async def check_channels(bot_id: int) -> list[str]:
    lines = []
    for name, cid in (("Dump channel", DUMP_CHANNEL), ("Log channel", LOG_CHANNEL)):
        if not cid:
            lines.append(f"{name}: off")
            continue
        try:
            res = await bot_api("getChat", {"chat_id": cid})
            if not res.get("ok"):
                lines.append(f"{name}: ❌ {res.get('description')}")
                continue
            mem = (await bot_api("getChatMember", {"chat_id": cid, "user_id": bot_id})).get("result") or {}
            ok = mem.get("status") == "creator" or (
                mem.get("status") == "administrator" and mem.get("can_post_messages", True)
            )
            lines.append(f"{name}: " + ("✅ connected" if ok else "⚠️ add the bot as admin with 'Post messages'"))
        except Exception as exc:  # noqa: BLE001
            lines.append(f"{name}: ❌ {exc}")
    return lines


async def with_retry(factory, tries: int = 2):
    for i in range(tries):
        try:
            return await factory()
        except FloodWait as e:
            if i == tries - 1:
                raise
            await asyncio.sleep(e.value + 1)
        except Exception:  # noqa: BLE001
            if i == tries - 1:
                raise
            await asyncio.sleep(3)


# ───────────────────────── UI builders ─────────────────────────


def make_quality_keyboard(token: str, heights: list[int], size_map: dict, duration: int, uid: int) -> dict:
    cap = max_height_for(uid)
    rows, row, locked_any = [], [], False
    for h in heights:
        emoji, tag = QUALITY_STYLE.get(h, ("🎞", f"{h}p"))
        sz = size_map.get(h)
        size_txt = f" · {format_bytes(sz)}" if sz else ""
        if h <= cap:
            row.append(btn(f"{emoji} {tag}{size_txt}", f"dl|{token}|{h}", "success"))  # 🟢 green
        else:
            locked_any = True
            row.append(btn(f"🔒 {tag} · Premium", f"lock|{token}|{h}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    mp3_size = int(duration * 192_000 / 8) if duration else 0
    rows.append([
        btn("🎧 MP3 · " + (f"~{format_bytes(mp3_size)}" if mp3_size else "192k"), f"dl|{token}|mp3", "success"),  # 🟢 green
        btn("✖ Cancel", f"cancel|{token}", "danger"),  # 🔴 red
    ])
    if locked_any and SUPPORT_LINK:
        rows.append([url_btn("💬 Contact Admin to Unlock", SUPPORT_LINK)])
    return {"inline_keyboard": rows}


def settings_markup(uid: int) -> dict:
    cur = user_quality(uid)
    cap = max_height_for(uid)
    opts = [("ask", "❓ Ask every time")]
    for h in TARGET_HEIGHTS:
        emoji, tag = QUALITY_STYLE[h]
        opts.append((str(h), f"{emoji} {tag}"))
    opts.append(("mp3", "🎧 MP3"))
    rows, row = [], []
    for val, label in opts:
        if val.isdigit() and int(val) > cap:
            row.append(btn(f"🔒 {label.split(' ', 1)[1]}", f"lock|{val}"))
        else:
            selected = val == cur
            row.append(btn(("✅ " if selected else "") + label, f"set|{val}", "success" if selected else None))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    if not is_premium(uid) and SUPPORT_LINK:
        rows.append([url_btn("💬 Contact Admin to Unlock", SUPPORT_LINK)])
    return {"inline_keyboard": rows}


def settings_text(uid: int) -> str:
    cur = user_quality(uid)
    if cur.isdigit() and int(cur) > max_height_for(uid):
        cur = str(max_height_for(uid))
    names = {"ask": "Ask every time", "mp3": "MP3 192k"}
    shown = names.get(cur) or quality_label(int(cur))
    return (
        "⚙️ <b>Settings</b>\n"
        f"{DIV}\n"
        f"🏷 Plan: {plan_label(uid)}\n\n"
        "🎯 <b>Default quality</b>\n"
        "Pick one and links download automatically, no tapping needed.\n"
        "If a video doesn't have it, the closest lower quality is used.\n\n"
        f"Current: <b>{shown}</b>"
    )


def card_caption(info: dict, footer: str | None = None, uid: int | None = None) -> str:
    title = esc(info["title"][:180])
    tail = footer or "📥 <b>Select quality</b>\n<i>Sizes shown are estimates.</i>"
    note = ""
    if uid is not None and not is_premium(uid) and any(h > FREE_MAX_HEIGHT for h in info["heights"]):
        note = f"\n\n🆓 <i>Free plan: up to {FREE_MAX_HEIGHT}p</i>  ·  💎 <i>higher qualities need Premium</i>"
    return (
        f"🎬 <b>{title}</b>\n\n"
        f"👤 <b>{esc(info['uploader'])}</b>\n"
        f"⏱ <b>{format_duration(info['duration'])}</b>   ·   👁 <b>{compact_num(info.get('views'))}</b>   ·   📅 <b>{format_upload_date(info.get('upload_date'))}</b>\n"
        f"{DIV}\n"
        f"{tail}{note}"
    )


def final_caption(job: dict, label: str, size: int, duration: int, part: int = 1, total: int = 1, audio: bool = False) -> str:
    head = "🎵" if audio else "🎬"
    prefix = f"{esc(TITLE_PREFIX)} " if TITLE_PREFIX else ""
    meta = (
        f"{'🎧' if audio else '📺'} <b>{label}</b>   ·   💾 <b>{format_bytes(size)}</b>   ·   ⏱ <b>{format_duration(duration)}</b>"
    )
    if total > 1:
        meta += f"\n🧩 <b>Part {part}/{total}</b>"
    lines = [
        f"{head} <b>{prefix}{esc(job['title'][:160])}</b>",
        f"👤 {esc(job['uploader'])}",
        DIV,
        meta,
    ]
    if BOT_USERNAME:
        lines += [DIV, f"📥 Downloaded by @{BOT_USERNAME}"]
    return "\n".join(lines)


def make_upload_progress(ref: MsgRef, label: str, icon: str = "⬆️"):
    st = {"t0": time.time(), "last": 0.0}

    async def cb(cur, tot):
        now = time.time()
        if now - st["last"] < 4.0 and cur != tot:
            return
        st["last"] = now
        pct = (cur / tot * 100.0) if tot else 0.0
        elapsed = max(0.001, now - st["t0"])
        spd = cur / elapsed
        eta = ((tot - cur) / spd) if spd > 0 and tot else 0
        await safe_edit(
            ref,
            f"{icon} <b>Uploading {label}</b>  ·  {pct:.1f}%\n"
            f"<code>{progress_bar(pct)}</code>\n"
            f"📦 {format_bytes(cur)} / {format_bytes(tot)}\n"
            f"🚀 {format_bytes(spd)}/s   ·   ⏳ ETA {format_duration(eta)}",
        )

    return cb


# ───────────────────────── Download ─────────────────────────


def video_format(h: int, portrait: bool) -> str:
    dim = "width" if portrait else "height"
    cap = int(h * 1.1)
    return f"bv*[{dim}<={cap}]+ba/b[{dim}<={cap}]/bv*+ba/b"


def _download_once(url: str, mode: str, out_dir: Path, state: dict, cancel: threading.Event, portrait: bool, profile: dict | None = None) -> Path:
    def hook(d):
        if cancel.is_set():
            raise JobCancelled()
        if d.get("status") == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            downloaded = d.get("downloaded_bytes") or 0
            info_d = d.get("info_dict") or {}
            vc = (info_d.get("vcodec") or "none") != "none"
            ac = (info_d.get("acodec") or "none") != "none"
            kind = "video" if (vc and not ac) else ("audio" if (ac and not vc) else "media")
            state.update({
                "phase": "downloading",
                "kind": kind,
                "pct": (downloaded / total * 100.0) if total else 0.0,
                "downloaded": downloaded,
                "total": total,
                "speed": d.get("speed") or 0,
                "eta": d.get("eta") or 0,
            })
        elif d.get("status") == "finished":
            state.update({"phase": "merging", "pct": 100.0})

    opts = base_ydl_opts(profile)
    opts["outtmpl"] = str(out_dir / "%(title).70s.%(ext)s")
    opts["progress_hooks"] = [hook]

    if mode == "mp3":
        opts["format"] = "ba/b"
        opts["postprocessors"] = [
            {"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"},
        ]
    else:
        opts["format"] = video_format(int(mode), portrait)
        # Prefer H.264/AAC when available so Telegram plays it everywhere
        opts["format_sort"] = ["res", "vcodec:h264", "acodec:aac"]
        opts["merge_output_format"] = "mp4"

    if USE_ARIA2 and shutil.which("aria2c"):
        opts["external_downloader"] = {"default": "aria2c"}
        opts["external_downloader_args"] = {"aria2c": ["-x16", "-s16", "-k1M", "--file-allocation=none"]}

    with yt_dlp.YoutubeDL(opts) as ydl:
        ydl.download([url])

    files = [
        p for p in out_dir.iterdir()
        if p.is_file() and p.name not in ("thumb_raw", "thumb.jpg", "cover.jpg") and not p.name.endswith((".part", ".ytdl"))
    ]
    if not files:
        raise RuntimeError("Download finished but no output file was found.")
    return max(files, key=lambda p: p.stat().st_size)


def run_ytdlp_download(url: str, mode: str, out_dir: Path, state: dict, cancel: threading.Event, portrait: bool, start_profile: dict | None = None) -> Path:
    profiles = attempt_profiles()
    if start_profile is not None:
        profiles = [start_profile] + [p for p in profiles if p != start_profile]
    last: Exception | None = None
    for prof in profiles:
        try:
            return _download_once(url, mode, out_dir, state, cancel, portrait, prof)
        except Exception as exc:  # noqa: BLE001
            if cancel.is_set() or any(k in str(exc).lower() for k in NO_RETRY_MARKERS):
                raise
            last = exc
            log.warning("Download failed (%s): %s", profile_name(prof), str(exc)[:160])
            state.update({"phase": "starting", "pct": 0.0})
    raise last  # type: ignore[misc]


async def progress_updater(ref: MsgRef, state: dict, stop_event: asyncio.Event, title: str, label: str, stop_kb):
    short_title = esc(title[:50])
    last_text = ""
    while not stop_event.is_set():
        phase = state.get("phase", "starting")
        markup = None
        if phase == "starting":
            text = f"⏳ <b>Preparing…</b>\n🎬 <i>{short_title}</i>\n📺 {label}"
            markup = stop_kb
        elif phase == "downloading":
            pct = state.get("pct", 0.0)
            kind = {"video": "🎞 video", "audio": "🔊 audio"}.get(state.get("kind"), "📦 media")
            text = (
                f"⬇️ <b>Downloading {kind}</b>  ·  {label}\n"
                f"<code>{progress_bar(pct)}</code> <b>{pct:.1f}%</b>\n"
                f"📦 {format_bytes(state.get('downloaded', 0))} / {format_bytes(state.get('total', 0))}\n"
                f"🚀 {format_bytes(state.get('speed', 0))}/s   ·   ⏳ ETA {format_duration(state.get('eta', 0))}"
            )
            markup = stop_kb
        elif phase == "merging":
            text = f"⚙️ <b>Processing…</b>\n🎬 <i>{short_title}</i>\nMerging &amp; optimizing for Telegram"
        elif phase == "splitting":
            text = f"✂️ <b>Splitting into playable parts…</b>\n🎬 <i>{short_title}</i>"
        else:
            text = last_text

        if text and text != last_text:
            last_text = text
            await safe_edit(ref, text, markup)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=4.0)
        except asyncio.TimeoutError:
            pass


# ───────────────────────── Telegram Handlers ─────────────────────────

HELP_TEXT = (
    "📖 <b>How to use</b>\n\n"
    "1️⃣ Send one or more YouTube / Shorts links\n"
    "2️⃣ Tap a quality (sizes shown) or 🎵 MP3\n"
    "3️⃣ Get the file right here in chat\n\n"
    "✨ <b>Features</b>\n"
    "• 🆓 Free: 360p → 720p + MP3   ·   💎 Premium: up to 4K\n"
    "• HD video previews, MP3 192 kbps\n"
    "• /settings: set a default quality, links then download automatically\n"
    "• /history: your last downloads, resend instantly ⚡\n"
    "• Files over 1.9 GB auto-split into playable parts\n"
    "• ✖ Cancel any running download"
)


@app.on_message(filters.command("start") & filters.private)
async def start_cmd(client: Client, message: Message):
    uid = message.from_user.id
    if not is_allowed(uid):
        return await message.reply_text("🔒 This is a private bot.")
    name = esc(message.from_user.first_name or "there")
    extra = ""
    if is_admin(uid):
        age = cookies_age_days()
        c_status = "✅ Active" + (f" ({age:.0f}d old)" if age is not None else "") if cookies_ok() else "❌ Not set"
        extra = f"\n\n🛠 <b>Admin</b>\n🍪 Cookies: {c_status}\n/setcookies · /clearcookies · /stats · /diag\n/premium · /unpremium · /premiums"

    markup = None
    if not is_premium(uid) and SUPPORT_LINK:
        markup = InlineKeyboardMarkup([[InlineKeyboardButton("💬 Contact Admin to Unlock Premium", url=SUPPORT_LINK)]])

    await message.reply_text(
        f"👋 <b>Hey {name}!</b>\n\n"
        "🎬 <b>YouTube Downloader</b>\n"
        "Send any YouTube or Shorts link and get it in\n"
        "<b>360p · 480p · 720p · 1080p · 2K · 4K</b> or <b>MP3</b>.\n\n"
        f"🏷 Your plan: {plan_label(uid)}\n\n"
        "📎 Paste a link to begin.\n"
        "⚙️ /settings · 🕘 /history · 📖 /help"
        f"{extra}",
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
        reply_markup=markup,
    )


class CaptureLogger:
    """Collects yt-dlp's own warnings/errors (and PO-token lines) so /diag can show the real reason."""

    def __init__(self):
        self.msgs: list[str] = []
        self.pot: list[str] = []

    @staticmethod
    def _clean(m) -> str:
        return re.sub(r"\x1b\[[0-9;]*m", "", str(m)).strip()

    def _add(self, m):
        m = self._clean(m)
        if m and not m.startswith("[debug]") and m not in self.msgs:
            self.msgs.append(m)

    def debug(self, m):
        m = self._clean(m)
        if ("[pot" in m or "PO Token" in m) and not m.startswith("[debug]") and m not in self.pot:
            self.pot.append(m)

    def info(self, m):
        pass

    def warning(self, m):
        self._add(m)

    def error(self, m):
        self._add(m)


def _http_opener():
    handlers = []
    if PROXY_URL:
        handlers.append(urllib.request.ProxyHandler({"http": PROXY_URL, "https": PROXY_URL}))
    return urllib.request.build_opener(*handlers)


def probe_youtube() -> tuple[str, bool]:
    """Open a watch page like a browser (no cookies). Returns (text, ip_flagged)."""
    try:
        req = urllib.request.Request(
            DIAG_TEST_URL,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
                "Accept-Language": "en-US,en;q=0.9",
            },
        )
        with _http_opener().open(req, timeout=12) as resp:
            code = resp.status
            final = urllib.parse.urlparse(resp.geturl()).netloc
            body = resp.read(600_000).decode("utf-8", "ignore")
    except urllib.error.HTTPError as e:
        return f"HTTP {e.code}", e.code in (403, 429)
    except Exception as exc:  # noqa: BLE001
        return f"error: {str(exc)[:60]}", False
    tm = re.search(r"<title>([^<]{0,70})", body)
    title = (tm.group(1).strip() if tm else "").replace("\n", " ")
    if "unusual traffic" in body or "/sorry/" in body:
        return "blocked page (unusual traffic)", True
    m = re.search(r'"playabilityStatus":\{"status":"([A-Z_]+)"(?:,"reason":"([^"]{0,90})")?', body)
    if m:
        st, reason = m.group(1), m.group(2) or ""
        return st + (f" · {reason}" if reason else ""), st != "OK"
    return f"HTTP {code} from {final}, no player data, page title: '{title}'", False


def probe_innertube() -> str:
    """Ask YouTube's player API directly (no yt-dlp) and report its verdict."""
    payload = json.dumps({
        "context": {"client": {
            "clientName": "ANDROID_VR", "clientVersion": "1.60.19", "deviceMake": "Oculus", "deviceModel": "Quest 3",
            "androidSdkVersion": 32, "osName": "Android", "osVersion": "12L", "hl": "en", "gl": "US",
        }},
        "videoId": "jNQXAC9IWQ4", "contentCheckOk": True, "racyCheckOk": True,
    }).encode()
    try:
        req = urllib.request.Request(
            "https://www.youtube.com/youtubei/v1/player?prettyPrint=false",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "com.google.android.apps.youtube.vr.oculus/1.60.19 (Linux; U; Android 12L; eureka-user Build/SQ3A.220605.009.A1) gzip",
                "X-YouTube-Client-Name": "28",
                "X-YouTube-Client-Version": "1.60.19",
            },
        )
        with _http_opener().open(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8", "ignore"))
    except urllib.error.HTTPError as e:
        return f"HTTP {e.code}"
    except Exception as exc:  # noqa: BLE001
        return f"error: {str(exc)[:70]}"
    ps = data.get("playabilityStatus") or {}
    n = len((data.get("streamingData") or {}).get("adaptiveFormats") or [])
    reason = (ps.get("reason") or "")[:90]
    return f"{ps.get('status', '?')}" + (f" · {reason}" if reason else "") + f" · formats: {n}"


KEY_COOKIES = ("SID", "HSID", "SSID", "APISID", "SAPISID", "__Secure-1PSID", "__Secure-3PSID", "LOGIN_INFO")


def analyze_cookies() -> list[str]:
    if not cookies_ok():
        return ["🍪 Cookies: ❌ no file (bot tries without cookies)"]
    found: dict[str, int] = {}
    total = 0
    now = time.time()
    for ln in COOKIES_PATH.read_text(errors="ignore").splitlines():
        if not ln.strip():
            continue
        if ln.startswith("#HttpOnly_"):
            ln = ln[len("#HttpOnly_"):]
        elif ln.startswith("#"):
            continue
        parts = ln.split("\t")
        if len(parts) < 7 or ("youtube.com" not in parts[0] and "google.com" not in parts[0]):
            continue
        total += 1
        if parts[5] in KEY_COOKIES:
            try:
                found[parts[5]] = int(float(parts[4]))
            except ValueError:
                found[parts[5]] = 0
    age = cookies_age_days() or 0
    out = [f"🍪 Cookies: {total} entries · saved {age:.1f}d ago"]
    missing = [k for k in ("SID", "__Secure-3PSID", "SAPISID", "LOGIN_INFO") if k not in found]
    if missing:
        out.append(f"   ❌ Not a logged-in export (missing {', '.join(missing)})")
    else:
        out.append("   ✅ Login cookies present")
    expired = [k for k, e in found.items() if e and e < now]
    if expired:
        out.append(f"   ❌ Already expired: {', '.join(expired)}")
    live = [e for e in found.values() if e > now]
    if live:
        out.append(f"   ⏳ Soonest expiry in {(min(live) - now) / 86400:.0f} days")
    return out


def run_diag() -> str:
    lines = ["🔬 <b>Diagnostics</b>", DIV, f"🧩 yt-dlp {esc(YTDLP_VERSION)}"]
    deno = shutil.which("deno")
    if deno:
        try:
            ver = subprocess.check_output([deno, "--version"], timeout=10).decode().splitlines()[0]
        except Exception:  # noqa: BLE001
            ver = "found"
        lines.append(f"🦕 Deno: ✅ {esc(ver)}")
    else:
        lines.append("🦕 Deno: ❌ missing (YouTube formats will fail)")
    try:
        import yt_dlp_ejs  # noqa: F401
        lines.append("📦 yt-dlp-ejs: ✅ installed")
    except ImportError:
        lines.append("📦 yt-dlp-ejs: ❌ missing (use yt-dlp[default] in requirements.txt)")
    lines.append(f"🎞 ffmpeg: {'✅' if shutil.which('ffmpeg') else '❌ missing'}")
    try:
        pv = importlib.metadata.version("bgutil-ytdlp-pot-provider")
    except Exception:  # noqa: BLE001
        pv = None
    lines.append(f"🔑 PO-token plugin: {'✅ ' + pv if pv else '❌ not installed'}")
    lines.append(f"🔑 PO-token script: {'✅ found' if pot_ready() else '❌ missing (Docker setup step failed)'}")
    lines.append(f"🌐 Proxy: {'on' if PROXY_URL else 'off'}")
    lines += analyze_cookies()
    probe_text, flagged = probe_youtube()
    lines.append(f"{'🚫' if flagged else '✅'} YouTube page (no cookies): {esc(probe_text)}")
    lines.append(f"🛰 YouTube API (android_vr): {esc(probe_innertube())}")
    lines.append(DIV)
    ok_cookie = ok_plain = False
    for prof in attempt_profiles():
        cap = CaptureLogger()
        try:
            _extract_once(DIAG_TEST_URL, prof, cap, strict=True)
            ok, note = True, ""
        except Exception as exc:  # noqa: BLE001
            ok, note = False, re.sub(r"\x1b\[[0-9;]*m", "", str(exc)).replace("\n", " ")[:170]
        if ok:
            if prof["cookies"]:
                ok_cookie = True
            else:
                ok_plain = True
        lines.append(f"{'✅' if ok else '❌'} {esc(profile_name(prof))}")
        if not ok:
            lines.append(f"   <code>{esc(note)}</code>")
            generic = ("No video formats found", "Requested format is not available")
            shown = [m for m in cap.msgs if not any(g in m for g in generic)][:3]
            for m in shown:
                lines.append(f"   ↳ <i>{esc(m[:140])}</i>")
            for m in cap.pot[-2:]:
                lines.append(f"   🔑 <i>{esc(m[:120])}</i>")
    lines.append(DIV)
    if ok_cookie:
        lines.append("🟢 <b>Healthy.</b> Downloads with your cookies work.")
    elif ok_plain:
        lines.append("🟡 <b>Cookies are bad or stale, but downloads work without them.</b> The bot falls back automatically. Re-export cookies when convenient.")
    elif not cookies_ok():
        lines.append("🟠 <b>No cookies file, and nothing works without it.</b> Upload cookies with /setcookies, then run /diag again.")
    elif flagged:
        lines.append("🔴 <b>YouTube is flagging this server's IP</b> (bot check). Cookies can't fix that. Options: run the bot from a home PC/phone, or set a residential PROXY_URL.")
    else:
        lines.append("🟠 <b>The YouTube page loads, but formats are missing.</b> See the lines marked ↳ above: they show YouTube's real reason (JS challenge / PO token / sign-in).")
    return "\n".join(lines)[:3900]


@app.on_message(filters.command("diag") & filters.private)
async def diag_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    status = await message.reply_text("🔬 <b>Running diagnostics…</b>\nThis can take up to a minute.", parse_mode=enums.ParseMode.HTML)
    try:
        report = await asyncio.to_thread(run_diag)
    except Exception as exc:  # noqa: BLE001
        report = f"❌ Diagnostics failed: <code>{esc(str(exc)[:200])}</code>"
    await safe_edit(status, report)


@app.on_message(filters.command("premium") & filters.private)
async def premium_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    args = message.command[1:]
    if not args or not args[0].isdigit():
        return await message.reply_text("Usage: <code>/premium 123456789</code> (the user's Telegram ID)", parse_mode=enums.ParseMode.HTML)
    target = int(args[0])
    PREMIUM.add(target)
    state_save()
    await message.reply_text(
        f"💎 <code>{target}</code> is now <b>Premium</b>.\n"
        "<i>Tip: add the ID to the PREMIUM_IDS env variable to keep it after restarts.</i>",
        parse_mode=enums.ParseMode.HTML,
    )
    try:
        await client.send_message(target, "💎 <b>Premium activated!</b>\nAll qualities up to 4K are now unlocked.", parse_mode=enums.ParseMode.HTML)
    except Exception:  # noqa: BLE001
        pass


@app.on_message(filters.command("unpremium") & filters.private)
async def unpremium_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    args = message.command[1:]
    if not args or not args[0].isdigit():
        return await message.reply_text("Usage: <code>/unpremium 123456789</code>", parse_mode=enums.ParseMode.HTML)
    target = int(args[0])
    PREMIUM.discard(target)
    state_save()
    note = "\n<i>This ID is also in PREMIUM_IDS env, remove it there too.</i>" if target in PREMIUM_ENV else ""
    await message.reply_text(f"✅ <code>{target}</code> removed from Premium.{note}", parse_mode=enums.ParseMode.HTML)


@app.on_message(filters.command("premiums") & filters.private)
async def premiums_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    ids = sorted(PREMIUM | PREMIUM_ENV)
    body = "\n".join(f"• <code>{i}</code>" for i in ids) if ids else "No premium users yet."
    await message.reply_text(f"💎 <b>Premium users</b> ({len(ids)})\n{body}", parse_mode=enums.ParseMode.HTML)


@app.on_message(filters.command("help") & filters.private)
async def help_cmd(client: Client, message: Message):
    if not is_allowed(message.from_user.id):
        return
    await message.reply_text(HELP_TEXT, parse_mode=enums.ParseMode.HTML)


@app.on_message(filters.command("settings") & filters.private)
async def settings_cmd(client: Client, message: Message):
    if not is_allowed(message.from_user.id):
        return
    uid = message.from_user.id
    res = await bot_api(
        "sendMessage",
        {"chat_id": message.chat.id, "text": settings_text(uid), "parse_mode": "HTML", "reply_markup": settings_markup(uid)},
    )
    if not res.get("ok"):
        await message.reply_text(
            settings_text(uid), parse_mode=enums.ParseMode.HTML, reply_markup=to_pyro_markup(settings_markup(uid))
        )


@app.on_message(filters.command("history") & filters.private)
async def history_cmd(client: Client, message: Message):
    if not is_allowed(message.from_user.id):
        return
    uid = message.from_user.id
    items = [h for h in HISTORY.get(str(uid), []) if cache_key(h["vid"], h["mode"]) in FILE_CACHE]
    if not items:
        return await message.reply_text("📭 <b>No recent downloads yet.</b>\nSend a link to get started.", parse_mode=enums.ParseMode.HTML)
    rows = []
    for h in items:
        icon = "🎵" if h["mode"] == "mp3" else "🎬"
        rows.append([btn(f"{icon} {h['title'][:30]} · {h['label']}", f"hs|{h['vid']}|{h['mode']}", "success")])
    markup = {"inline_keyboard": rows}
    text = "🕘 <b>Recent downloads</b>\nTap one to get it again instantly ⚡"
    res = await bot_api("sendMessage", {"chat_id": message.chat.id, "text": text, "parse_mode": "HTML", "reply_markup": markup})
    if not res.get("ok"):
        await message.reply_text(text, parse_mode=enums.ParseMode.HTML, reply_markup=to_pyro_markup(markup))


@app.on_message(filters.command("stats") & filters.private)
async def stats_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    age = cookies_age_days()
    cookie_line = f"✅ Active ({age:.1f} days old)" if age is not None else "❌ Not set"
    await message.reply_text(
        "📊 <b>Bot Stats</b>\n"
        "━━━━━━━━━━━━━━━━\n"
        f"⏱ Uptime: <b>{format_uptime(time.time() - STATS['started'])}</b>\n"
        f"📥 Jobs: <b>{STATS['jobs']}</b>  (✅ {STATS['ok']} · ❌ {STATS['failed']} · 🛑 {STATS['cancelled']})\n"
        f"⚡ Cache hits: <b>{STATS['cache_hits']}</b>  ·  stored: <b>{len(FILE_CACHE)}</b>\n"
        f"📤 Sent: <b>{format_bytes(STATS['bytes'])}</b>\n"
        f"💽 Disk free: <b>{format_bytes(disk_free())}</b>\n"
        f"🧵 Active jobs: <b>{len(RUNNING)}</b> / {MAX_CONCURRENT_JOBS}\n"
        f"🍪 Cookies: <b>{cookie_line}</b>\n"
        f"🧩 yt-dlp: <b>{esc(YTDLP_VERSION)}</b>\n"
        f"📦 Dump channel: <b>{'on' if DUMP_CHANNEL else 'off'}</b>  ·  📝 Log channel: <b>{'on' if LOG_CHANNEL else 'off'}</b>",
        parse_mode=enums.ParseMode.HTML,
    )


@app.on_message(filters.command("setcookies") & filters.private)
async def setcookies_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    WAITING_COOKIES.add(message.from_user.id)
    await message.reply_text(
        "🍪 Send your exported <code>cookies.txt</code> file as a document now.\n"
        "<i>Tip: use a spare Google account, not your primary one.</i>",
        parse_mode=enums.ParseMode.HTML,
    )


@app.on_message(filters.command("clearcookies") & filters.private)
async def clearcookies_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    WAITING_COOKIES.discard(message.from_user.id)
    COOKIES_PATH.unlink(missing_ok=True)
    if LOG_CHANNEL:
        try:
            await bot_api("unpinAllChatMessages", {"chat_id": LOG_CHANNEL})
        except Exception:  # noqa: BLE001
            pass
    await message.reply_text("✅ Cookies removed (and the pinned backup, if any).")


@app.on_message(filters.document & filters.private)
async def cookies_upload(client: Client, message: Message):
    if message.from_user.id not in WAITING_COOKIES:
        return
    if not is_admin(message.from_user.id):
        WAITING_COOKIES.discard(message.from_user.id)
        return
    fname = (message.document.file_name or "").lower()
    if not fname.endswith(".txt"):
        return await message.reply_text("Please send a valid <code>.txt</code> cookies file.", parse_mode=enums.ParseMode.HTML)
    COOKIES_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = COOKIES_PATH.with_suffix(".new")
    await message.download(file_name=str(tmp_path))
    WAITING_COOKIES.discard(message.from_user.id)
    try:
        content = tmp_path.read_text(errors="ignore")
    except Exception:  # noqa: BLE001
        content = ""
    if "youtube.com" not in content and "google.com" not in content:
        tmp_path.unlink(missing_ok=True)
        return await message.reply_text(
            "⚠️ This file doesn't look like YouTube cookies (no youtube.com / google.com entries). Export again and retry with /setcookies."
        )
    tmp_path.replace(COOKIES_PATH)
    count = sum(1 for ln in content.splitlines() if ln.strip() and not ln.startswith("#"))
    LAST_ALERT.pop("cookies", None)
    backed = await backup_cookies()
    backup_line = (
        "☁️ Backup pinned in the log channel (restored automatically after restarts)."
        if backed
        else "ℹ️ Set LOG_CHANNEL_ID (bot = admin with 'Edit messages') to keep cookies after restarts."
    )
    await message.reply_text(
        f"✅ <b>Cookies saved</b> · {count} entries\nNew downloads will use them immediately.\n{backup_line}",
        parse_mode=enums.ParseMode.HTML,
    )


async def send_card(message: Message, status: Message, caption: str, kb: dict, img: str | None) -> MsgRef:
    """Send the thumbnail card (colored buttons via Bot API) and return a reference to it."""
    chat_id = message.chat.id
    if img:
        try:
            res = await bot_api(
                "sendPhoto",
                {"chat_id": chat_id, "caption": caption, "parse_mode": "HTML", "reply_markup": kb},
                files={"photo": img},
            )
            if res.get("ok"):
                try:
                    await status.delete()
                except Exception:  # noqa: BLE001
                    pass
                return MsgRef(chat_id, res["result"]["message_id"], True)
            log.warning("Styled sendPhoto failed: %s", res.get("description"))
        except Exception as exc:  # noqa: BLE001
            log.warning("Styled sendPhoto error: %s", exc)
        try:
            m = await message.reply_photo(
                photo=img, caption=caption, parse_mode=enums.ParseMode.HTML, reply_markup=to_pyro_markup(kb)
            )
            try:
                await status.delete()
            except Exception:  # noqa: BLE001
                pass
            return ref_of(m)
        except Exception as exc:  # noqa: BLE001
            log.warning("Card photo failed, falling back to text: %s", exc)
    await safe_edit(status, caption, reply_markup=kb)
    return ref_of(status)


async def process_link(client: Client, message: Message, url: str):
    uid = message.from_user.id
    token = secrets.token_urlsafe(6)
    status = await message.reply_text("🔎 <b>Fetching video info…</b>", parse_mode=enums.ParseMode.HTML)
    card_path = TMP_ROOT / f"card_{secrets.token_hex(4)}.jpg"
    vid_guess = parse_video_id(url)
    # Two things run at once: the slow yt-dlp lookup, and a fast preview (title + HD thumbnail)
    info_task = asyncio.create_task(get_info(url))
    prev_task = asyncio.create_task(asyncio.to_thread(fetch_preview, url, vid_guess, str(card_path)))
    ref: MsgRef | None = None
    try:
        await asyncio.wait({info_task, prev_task}, return_when=asyncio.FIRST_COMPLETED)
        if not info_task.done() and prev_task.done() and not prev_task.cancelled() and prev_task.exception() is None:
            pv = prev_task.result()
            if pv and pv.get("img"):
                loading_kb = {"inline_keyboard": [[btn("✖ Cancel", f"cancel|{token}", "danger")]]}
                ref = await send_card(message, status, preview_caption(pv), loading_kb, pv["img"])

        try:
            info = await info_task
        except Exception as exc:  # noqa: BLE001
            err = str(exc)
            log.warning("Info extraction failed: %s", err)
            msg, needs_cookies = friendly_error(err)
            tail = ""
            if needs_cookies:
                tail = "\n<i>Admin has been notified.</i>" if not is_admin(uid) else "\n<i>Use /setcookies to upload fresh cookies.</i>"
                await alert_admins(cookie_alert_text(err), "cookies")
            if msg.startswith("⚠️"):
                tail += f"\n<code>{esc(err[:200])}</code>"
            await asyncio.gather(prev_task, return_exceptions=True)
            return await safe_edit(ref or status, f"❌ <b>Couldn't read this video</b>\n{msg}{tail}")

        img = None
        if ref is None:
            pvr = (await asyncio.gather(prev_task, return_exceptions=True))[0]
            if isinstance(pvr, dict):
                img = pvr.get("img")
            if not img:
                img = await asyncio.to_thread(build_card_image, info["id"], info["thumbnail"], card_path)

        if token in CANCELLED:  # user pressed Cancel while qualities were loading
            CANCELLED.discard(token)
            if ref is None:
                try:
                    await status.delete()
                except Exception:  # noqa: BLE001
                    pass
            return

        prune_pending_jobs()
        job = {
            "url": url,
            "vid": info["id"],
            "title": info["title"],
            "uploader": info["uploader"],
            "duration": info["duration"],
            "thumbnail": info["thumbnail"],
            "size_map": info["size_map"],
            "portrait": info["portrait"],
            "profile": info.get("profile"),
            "owner_id": uid,
            "user": f"{message.from_user.first_name or 'User'} ({uid})",
            "created_at": time.time(),
        }

        pref = user_quality(uid)
        if pref.isdigit():
            pref = str(min(int(pref), max_height_for(uid)))
        auto_mode = pick_auto_mode(pref, info["heights"])
        if auto_mode and auto_mode.isdigit() and int(auto_mode) > max_height_for(uid):
            auto_mode = None  # video only has locked qualities -> show the card instead
        if auto_mode:
            footer = f"⚡ <b>Auto-download</b> · {mode_label(auto_mode)}\n<i>Change anytime in /settings</i>"
            stop_kb = {"inline_keyboard": [[btn("✖ Cancel", f"stop|{token}", "danger")]]}
            caption = card_caption(info, footer)
            if ref:
                await safe_edit(ref, caption, stop_kb)
            else:
                ref = await send_card(message, status, caption, stop_kb, img)
            return await run_job(client, uid, ref, token, job, auto_mode)

        PENDING_JOBS[token] = job
        kb = make_quality_keyboard(token, info["heights"], info["size_map"], info["duration"], uid)
        if ref:
            await safe_edit(ref, card_caption(info, uid=uid), kb)
        else:
            await send_card(message, status, card_caption(info, uid=uid), kb, img)
    finally:
        card_path.unlink(missing_ok=True)


@app.on_message(
    filters.text & filters.private
    & ~filters.command(["start", "help", "stats", "settings", "history", "setcookies", "clearcookies", "premium", "unpremium", "premiums", "diag"])
)
async def handle_link(client: Client, message: Message):
    if not is_allowed(message.from_user.id):
        return await message.reply_text("🔒 This is a private bot.")
    urls: list[str] = []
    for m in YT_URL_RE.finditer(message.text or ""):
        if m.group(0) not in urls:
            urls.append(m.group(0))
    if not urls:
        return await message.reply_text("🔗 Please send a valid YouTube video or Shorts link.")
    if len(urls) > MAX_LINKS:
        await message.reply_text(f"📎 Taking the first {MAX_LINKS} links from your message.")
        urls = urls[:MAX_LINKS]
    await asyncio.gather(*(process_link(client, message, u) for u in urls))


async def send_cached(client: Client, chat_id: int, entry: list[dict], vid: str) -> bool:
    cover = None
    if vid and any(it["kind"] == "video" for it in entry):
        cover = await asyncio.to_thread(build_cover, vid, None, TMP_ROOT / f"cover_{secrets.token_hex(4)}.jpg")
    try:
        for it in entry:
            if it["kind"] == "audio":
                await client.send_audio(chat_id, it["fid"], caption=it["caption"], parse_mode=enums.ParseMode.HTML)
                continue
            ok = False
            if cover:
                ok = await bot_send_video(chat_id, it["fid"], it["caption"], cover)
            if not ok:
                await client.send_video(
                    chat_id, it["fid"], caption=it["caption"], supports_streaming=True, parse_mode=enums.ParseMode.HTML
                )
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("Cached send failed, will re-download: %s", exc)
        return False
    finally:
        if cover:
            Path(cover).unlink(missing_ok=True)


@app.on_callback_query(filters.regex(r"^(?:dl|cancel|stop|set|hs|lock)\|"))
async def handle_callback(client: Client, query):
    parts = query.data.split("|")
    action = parts[0]
    uid = query.from_user.id

    if not is_allowed(uid):
        return await query.answer("Private bot.", show_alert=True)

    if action == "lock":
        return await query.answer(LOCK_TEXT, show_alert=True)

    if action == "set":
        val = parts[1]
        if val not in QUALITY_CHOICES:
            return await query.answer("Unknown option.")
        if val.isdigit() and int(val) > max_height_for(uid):
            return await query.answer(LOCK_TEXT, show_alert=True)
        SETTINGS[str(uid)] = {"quality": val}
        state_save()
        await query.answer("Saved ✅")
        return await safe_edit(query.message, settings_text(uid), settings_markup(uid))

    if action == "hs":
        vid, mode = parts[1], parts[2]
        if mode.isdigit() and int(mode) > max_height_for(uid):
            return await query.answer(LOCK_TEXT, show_alert=True)
        entry = FILE_CACHE.get(cache_key(vid, mode))
        if not entry:
            return await query.answer("This item expired. Send the link again.", show_alert=True)
        await query.answer("⚡ Sending…")
        if await send_cached(client, uid, entry, vid):
            STATS["cache_hits"] += 1
        else:
            await client.send_message(uid, "⚠️ Couldn't resend that one. Please send the link again.")
        return

    token = parts[1]

    if action == "stop":
        run = RUNNING.get(token)
        if not run or run["owner"] != uid:
            return await query.answer("Nothing to cancel.")
        run["cancel"].set()
        return await query.answer("Cancelling…")

    if action == "cancel":
        PENDING_JOBS.pop(token, None)
        CANCELLED.add(token)
        if len(CANCELLED) > 200:
            CANCELLED.clear()
        await query.answer("Cancelled.")
        try:
            await query.message.delete()
        except Exception:  # noqa: BLE001
            pass
        return

    job = PENDING_JOBS.get(token)
    if not job:
        return await query.answer("This request expired. Send the link again.", show_alert=True)
    if job["owner_id"] != uid:
        return await query.answer("This request belongs to another user.", show_alert=True)

    mode = parts[2]
    if mode != "mp3":
        if not mode.isdigit():
            return await query.answer("Invalid option.")
        if int(mode) > max_height_for(uid):
            return await query.answer(LOCK_TEXT, show_alert=True)
    PENDING_JOBS.pop(token, None)
    await query.answer("Queued ✅")
    await run_job(client, uid, ref_of(query.message), token, job, mode)


async def run_job(client: Client, uid: int, ref: MsgRef, token: str, job: dict, mode: str):
    global JOB_SEMAPHORE
    is_mp3 = mode == "mp3"
    label = mode_label(mode)
    cancel = threading.Event()
    RUNNING[token] = {"cancel": cancel, "owner": uid}
    stop_kb = {"inline_keyboard": [[btn("✖ Cancel", f"stop|{token}", "danger")]]}
    STATS["jobs"] += 1

    # ⚡ Instant delivery if this exact video+quality was sent before
    ck = cache_key(job["vid"], mode)
    if job["vid"] and ck in FILE_CACHE:
        await safe_edit(ref, "⚡ <b>Instant delivery</b>\nYou've fetched this before. Sending from cache…")
        if await send_cached(client, uid, FILE_CACHE[ck], job["vid"]):
            STATS["cache_hits"] += 1
            STATS["ok"] += 1
            await log_event(f"⚡ <b>Cache hit</b> · {esc(job['title'][:80])} · {label}\n👤 {esc(job.get('user', str(uid)))}")
            history_add(uid, job, mode)
            state_save()
            RUNNING.pop(token, None)
            await delete_ref(ref)
            return
        FILE_CACHE.pop(ck, None)
        state_save()

    if JOB_SEMAPHORE is None:
        JOB_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)

    try:
        if JOB_SEMAPHORE.locked():
            await safe_edit(ref, "🕒 <b>In queue…</b>\nAnother download is running. Yours starts next.", stop_kb)

        async with JOB_SEMAPHORE:
            if cancel.is_set():
                STATS["cancelled"] += 1
                return await safe_edit(ref, "🛑 <b>Cancelled.</b>")

            t_start = time.time()
            task_dir = TMP_ROOT / f"job_{secrets.token_hex(4)}"
            task_dir.mkdir(parents=True, exist_ok=True)
            state = {"phase": "starting", "pct": 0.0}
            stop_event = asyncio.Event()
            updater = asyncio.create_task(progress_updater(ref, state, stop_event, job["title"], label, stop_kb))

            try:
                est = None if is_mp3 else job["size_map"].get(int(mode))
                need = max(300 * 1024 * 1024, int(est * 2.2)) if est else 300 * 1024 * 1024
                free = disk_free()
                if free < need:
                    raise StorageLow(f"needs ~{format_bytes(need)}, free {format_bytes(free)}")

                # Download the file while the thumbnails are prepared in parallel
                dl_task = asyncio.create_task(
                    asyncio.to_thread(run_ytdlp_download, job["url"], mode, task_dir, state, cancel, job["portrait"], job.get("profile"))
                )
                thumb_task = asyncio.create_task(asyncio.to_thread(download_thumbnail, job["vid"], job.get("thumbnail"), task_dir))
                cover_task = (
                    None if is_mp3
                    else asyncio.create_task(asyncio.to_thread(build_cover, job["vid"], job.get("thumbnail"), task_dir / "cover.jpg"))
                )
                out_file = await dl_task
                thumb_path = await thumb_task
                cover_path = await cover_task if cover_task else None

                cache_items: list[dict] = []
                sent_bytes = 0

                if is_mp3:
                    stop_event.set()
                    await updater
                    size = out_file.stat().st_size
                    caption = final_caption(job, label, size, job["duration"], audio=True)
                    await safe_edit(ref, f"⬆️ <b>Uploading MP3…</b>\n🎵 <i>{esc(job['title'][:50])}</i>")
                    progress_cb = make_upload_progress(ref, "MP3", "🎵")
                    sent = await with_retry(lambda: client.send_audio(
                        chat_id=uid,
                        audio=str(out_file),
                        title=job["title"],
                        performer=job["uploader"],
                        duration=job["duration"],
                        thumb=thumb_path,
                        caption=caption,
                        parse_mode=enums.ParseMode.HTML,
                        progress=progress_cb,
                    ))
                    STATS["bytes"] += size
                    sent_bytes += size
                    if sent and sent.audio:
                        cache_items.append({"kind": "audio", "fid": sent.audio.file_id, "caption": caption})
                    if sent:
                        await dump_copy(uid, sent.id)
                    out_file.unlink(missing_ok=True)
                else:
                    if out_file.stat().st_size > MAX_PART_BYTES:
                        state["phase"] = "splitting"
                        split_dir = task_dir / "parts"
                        split_dir.mkdir(exist_ok=True)
                        part_files = await asyncio.to_thread(split_video_playable, out_file, split_dir, MAX_PART_BYTES)
                        out_file.unlink(missing_ok=True)
                    else:
                        part_files = [out_file]

                    stop_event.set()
                    await updater

                    total_parts = len(part_files)
                    for idx, part in enumerate(part_files, 1):
                        part_label = f"Part {idx}/{total_parts}" if total_parts > 1 else label
                        part_dur = int(probe_duration(part)) or (job["duration"] if total_parts == 1 else 0)
                        width, height = probe_dims(part)
                        size = part.stat().st_size
                        caption = final_caption(job, label, size, part_dur, idx, total_parts)
                        progress_cb = make_upload_progress(ref, part_label)

                        await safe_edit(ref, f"⬆️ <b>Uploading {part_label}…</b>\n🎬 <i>{esc(job['title'][:50])}</i>")
                        sent = await with_retry(lambda: client.send_video(
                            chat_id=uid,
                            video=str(part),
                            caption=caption,
                            duration=part_dur,
                            width=width or None,
                            height=height or None,
                            thumb=thumb_path,
                            supports_streaming=True,
                            parse_mode=enums.ParseMode.HTML,
                            progress=progress_cb,
                        ))
                        STATS["bytes"] += size
                        sent_bytes += size
                        if sent and sent.video:
                            fid = sent.video.file_id
                            cache_items.append({"kind": "video", "fid": fid, "caption": caption})
                            # 🖼 Swap in the HD cover so the preview is sharp (the classic thumb is capped at 320px)
                            if cover_path:
                                try:
                                    await apply_cover(uid, sent.id, fid, caption, cover_path, width, height, part_dur)
                                except Exception as exc:  # noqa: BLE001
                                    log.warning("HD cover skipped: %s", exc)
                        if sent:
                            await dump_copy(uid, sent.id)
                        part.unlink(missing_ok=True)

                if job["vid"] and cache_items:
                    cache_put(job["vid"], mode, cache_items)
                history_add(uid, job, mode)
                state_save()

                STATS["ok"] += 1
                await delete_ref(ref)
                await log_event(
                    f"✅ <b>Done</b>\n🎬 {esc(job['title'][:100])}\n"
                    f"📺 {label}  ·  💾 {format_bytes(sent_bytes)}  ·  ⏱ {time.time() - t_start:.0f}s\n"
                    f"👤 {esc(job.get('user', str(uid)))}\n🔗 {esc(job['url'])}"
                )

            except Exception as exc:  # noqa: BLE001
                stop_event.set()
                try:
                    await updater
                except Exception:  # noqa: BLE001
                    pass
                if cancel.is_set():
                    STATS["cancelled"] += 1
                    await safe_edit(ref, "🛑 <b>Cancelled.</b>\nSend the link again anytime.")
                    return
                STATS["failed"] += 1
                log.exception("Download/upload job failed")
                err = str(exc)
                await log_event(
                    f"❌ <b>Failed</b> · {label}\n🎬 {esc(job['title'][:100])}\n"
                    f"👤 {esc(job.get('user', str(uid)))}\n<code>{esc(err[:300])}</code>"
                )
                if isinstance(exc, StorageLow):
                    msg, needs_cookies = f"💽 Not enough server storage ({esc(err)}). Try a lower quality.", False
                else:
                    msg, needs_cookies = friendly_error(err)
                tail = ""
                if needs_cookies:
                    tail = "\n<i>Admin has been notified.</i>" if not is_admin(uid) else "\n<i>Use /setcookies to upload fresh cookies.</i>"
                    await alert_admins(cookie_alert_text(err), "cookies")
                if msg.startswith("⚠️"):
                    tail += f"\n<code>{esc(err[:200])}</code>"
                await safe_edit(ref, f"❌ <b>Download failed</b>\n{msg}{tail}")
            finally:
                stop_event.set()
                shutil.rmtree(task_dir, ignore_errors=True)
    finally:
        RUNNING.pop(token, None)


# ───────────────────────── Background: cookie age watcher ─────────────────────────


async def cookie_watcher():
    while True:
        await asyncio.sleep(6 * 3600)
        age = cookies_age_days()
        if age is not None and age >= COOKIE_WARN_DAYS:
            await alert_admins(
                f"🍪 <b>Cookies are {age:.0f} days old</b>\nThey may expire soon. Refresh with /setcookies.",
                "cookie_age",
                cooldown=24 * 3600,
            )


# ───────────────────────── Health Web Server ─────────────────────────


async def health(request):
    return web.json_response({
        "status": "ok",
        "service": "yt-4k-downloader",
        "active_jobs": len(RUNNING),
        "disk_free_mb": int(disk_free() / 1024 / 1024),
        "cookies": cookies_ok(),
        "yt_dlp": YTDLP_VERSION,
    })


async def main():
    global JOB_SEMAPHORE
    JOB_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)
    cleanup_tmp()
    state_load()

    log.info("Starting Pyrogram bot client…")
    await app.start()
    me = await app.get_me()
    global BOT_USERNAME
    BOT_USERNAME = me.username or ""
    log.info("YouTube 4K Bot (@%s) started and listening for updates. yt-dlp %s", me.username, YTDLP_VERSION)
    if not ADMINS:
        log.warning("ADMIN_IDS is empty: cookie alerts, /stats and /setcookies are disabled.")

    try:
        await app.set_bot_commands([
            BotCommand("start", "Start the bot"),
            BotCommand("help", "How to use"),
            BotCommand("settings", "Default quality & auto-download"),
            BotCommand("history", "Recent downloads"),
            BotCommand("stats", "Bot stats (admin)"),
            BotCommand("setcookies", "Upload YouTube cookies (admin)"),
        ])
    except Exception as exc:  # noqa: BLE001
        log.warning("set_bot_commands failed: %s", exc)

    restored = await restore_cookies_from_pin()
    from_env = False if restored else load_cookies_env()
    if restored:
        log.info("Cookies restored from the pinned backup in the log channel.")
    elif from_env:
        log.info("Cookies loaded from COOKIES_B64.")

    ch_lines = await check_channels(me.id)
    if restored:
        ch_lines.append("🍪 Cookies restored from backup")
    for ln in ch_lines:
        log.info(ln)
    if DUMP_CHANNEL or LOG_CHANNEL:
        await log_event("🟢 <b>Bot started</b>\n" + "\n".join(ch_lines) + f"\n🧩 yt-dlp {esc(YTDLP_VERSION)}")
        if any("❌" in ln or "⚠️" in ln for ln in ch_lines):
            for uid_ in ADMINS:
                try:
                    await app.send_message(uid_, "⚠️ <b>Channel setup issue</b>\n" + "\n".join(ch_lines), parse_mode=enums.ParseMode.HTML)
                except Exception:  # noqa: BLE001
                    pass
    if USE_ARIA2 and not shutil.which("aria2c"):
        log.warning("USE_ARIA2 is on but aria2c is not installed; using the normal downloader.")

    if not cookies_ok():
        await alert_admins(
            "🟢 <b>Bot is online</b>\n🍪 No cookies set. Use /setcookies if YouTube blocks downloads.",
            "startup",
            cooldown=3600,
        )

    webapp = web.Application()
    webapp.router.add_get("/", health)
    webapp.router.add_get("/health", health)
    runner = web.AppRunner(webapp)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("Health server listening on port %s", PORT)

    asyncio.create_task(asyncio.to_thread(warmup_ytdlp))
    watcher = asyncio.create_task(cookie_watcher())
    try:
        await idle()
    finally:
        watcher.cancel()
        if _http and not _http.closed:
            await _http.close()
        await app.stop()
        await runner.cleanup()


if __name__ == "__main__":
    _loop.run_until_complete(main())
