import asyncio
import base64
import html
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
import urllib.request
from datetime import datetime
from pathlib import Path

import yt_dlp
from aiohttp import web
from PIL import Image
from pyrogram import Client, enums, filters, idle
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Message
from yt_dlp.utils import DownloadCancelled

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
CACHE_PATH = TMP_ROOT / "file_cache.json"
MAX_PART_BYTES = 1_900_000_000  # ~1.90 GB safe cap (below Telegram 2 GB limit)
COOKIE_WARN_DAYS = 14


def _id_set(name: str) -> set[int]:
    return {int(x) for x in re.split(r"[\s,]+", os.getenv(name, "").strip()) if x.isdigit()}


ADMINS = _id_set("ADMIN_IDS")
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

# Optional: persistent cookies via env (Render wipes /tmp on every restart/redeploy).
# Put base64 of your cookies.txt in COOKIES_B64.
_b64 = os.getenv("COOKIES_B64", "").strip()
if _b64 and not COOKIES_PATH.exists():
    try:
        COOKIES_PATH.parent.mkdir(parents=True, exist_ok=True)
        COOKIES_PATH.write_bytes(base64.b64decode(_b64))
    except Exception as _e:  # noqa: BLE001
        log.warning("Could not load COOKIES_B64: %s", _e)

YT_URL_RE = re.compile(
    r"https?://(?:www\.|m\.|music\.)?(?:youtube\.com/(?:watch\?[^\s]*v=|shorts/|live/|embed/)|youtu\.be/)[A-Za-z0-9_-]{6,}[^\s]*",
    re.I,
)
TARGET_HEIGHTS = (360, 480, 720, 1080, 1440, 2160)
QUALITY_STYLE = {
    360: ("📱", "360p"),
    480: ("📺", "480p"),
    720: ("🎞", "720p HD"),
    1080: ("🔥", "1080p FHD"),
    1440: ("✨", "2K QHD"),
    2160: ("💎", "4K UHD"),
}

PENDING_JOBS: dict[str, dict] = {}
RUNNING: dict[str, dict] = {}
WAITING_COOKIES: set[int] = set()
LAST_ALERT: dict[str, float] = {}
FILE_CACHE: dict[str, list[dict]] = {}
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


# ───────────────────────── Helpers ─────────────────────────


def is_admin(user_id: int | None) -> bool:
    return bool(user_id and user_id in ADMINS)


def is_allowed(user_id: int | None) -> bool:
    if not ALLOWED:
        return True
    return bool(user_id and (user_id in ALLOWED or user_id in ADMINS))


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
        (("requested format", "no downloadable formats"), "🎞 YouTube returned no downloadable formats. Cookies may be stale.", True),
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
    for uid in ADMINS:
        try:
            await app.send_message(uid, text, parse_mode=enums.ParseMode.HTML)
        except Exception as exc:  # noqa: BLE001
            log.warning("Admin alert to %s failed: %s", uid, exc)


COOKIE_ALERT_TEXT = (
    "🍪 <b>Cookies need attention</b>\n"
    "YouTube is blocking requests (expired or missing cookies).\n\n"
    "1️⃣ Export fresh <code>cookies.txt</code> (incognito login → export → close window)\n"
    "2️⃣ Send /setcookies and upload the file"
)


# ───────────────────────── File-id cache ─────────────────────────


def cache_load():
    try:
        if CACHE_PATH.exists():
            FILE_CACHE.update(json.loads(CACHE_PATH.read_text()))
    except Exception as exc:  # noqa: BLE001
        log.warning("Cache load failed: %s", exc)


def cache_save():
    try:
        CACHE_PATH.write_text(json.dumps(FILE_CACHE))
    except Exception as exc:  # noqa: BLE001
        log.warning("Cache save failed: %s", exc)


def cache_key(vid: str, mode: str) -> str:
    return f"{vid}|{mode}"


# ───────────────────────── Media helpers ─────────────────────────


def sanitize_filename(name: str, limit: int = 80) -> str:
    clean = re.sub(r'[\\/*?:"<>|\r\n]+', " ", name or "video").strip()
    clean = re.sub(r"\s{2,}", " ", clean)
    return (clean[:limit].strip() or "video")


def base_ydl_opts(fallback: bool = False) -> dict:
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
    if fallback:
        opts["extractor_args"] = {"youtube": {"player_client": ["web_safari", "mweb"]}}
    if cookies_ok():
        opts["cookiefile"] = str(COOKIES_PATH)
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


def _extract_once(url: str, fallback: bool) -> dict:
    opts = base_ydl_opts(fallback)
    opts["format"] = "bv*+ba/b"
    opts["ignore_no_formats_error"] = True
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
    if info.get("is_live"):
        raise RuntimeError("live stream")
    formats = info.get("formats") or []
    video_fmts = [f for f in formats if (f.get("vcodec") or "none") != "none"]
    if not any((f.get("vcodec") or "none") != "none" or (f.get("acodec") or "none") != "none" for f in formats):
        raise RuntimeError("No downloadable formats returned by YouTube")

    heights = sorted({b for b in (bucket_for(short_side(f)) for f in video_fmts) if b})
    if not heights:
        heights = [720]
    size_map = {h: estimate_size_for_bucket(formats, h) for h in heights}
    portrait = sum(1 for f in video_fmts if (f.get("width") or 0) < (f.get("height") or 0)) > len(video_fmts) / 2 if video_fmts else False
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
    try:
        return _extract_once(url, False)
    except Exception as exc:  # noqa: BLE001
        if any(k in str(exc).lower() for k in NO_RETRY_MARKERS) or "live stream" in str(exc).lower():
            raise
        log.warning("Info extraction failed, retrying with fallback client: %s", exc)
        return _extract_once(url, True)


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
                img.thumbnail((max_side, max_side))
                img.save(dest, "JPEG", quality=quality)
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
    return _fetch_image(thumb_candidates(vid, info_thumb), dest, 1280, 88)


def download_thumbnail(vid: str, info_thumb: str | None, dest_dir: Path) -> str | None:
    # Telegram video/audio thumb: JPEG, max 320px, small size
    return _fetch_image(thumb_candidates(vid, info_thumb), dest_dir / "thumb.jpg", 320, 82)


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


async def safe_edit(msg: Message, text: str, reply_markup=None):
    async def _do():
        if getattr(msg, "photo", None):
            await msg.edit_caption(text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup)
        else:
            await msg.edit_text(text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup)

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


# ───────────────────────── UI builders ─────────────────────────


def make_quality_keyboard(token: str, heights: list[int], size_map: dict, duration: int) -> InlineKeyboardMarkup:
    rows, row = [], []
    for h in heights:
        emoji, tag = QUALITY_STYLE.get(h, ("🎞", f"{h}p"))
        sz = size_map.get(h)
        label = f"{emoji} {tag}" + (f" · {format_bytes(sz)}" if sz else "")
        row.append(InlineKeyboardButton(label, callback_data=f"dl|{token}|{h}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    mp3_size = int(duration * 192_000 / 8) if duration else 0
    rows.append([
        InlineKeyboardButton("🎵 MP3 · " + (f"~{format_bytes(mp3_size)}" if mp3_size else "192k"), callback_data=f"dl|{token}|mp3"),
        InlineKeyboardButton("✖ Cancel", callback_data=f"cancel|{token}"),
    ])
    return InlineKeyboardMarkup(rows)


def card_caption(info: dict) -> str:
    title = esc(info["title"][:180])
    return (
        f"🎬 <b>{title}</b>\n\n"
        f"👤 <b>{esc(info['uploader'])}</b>\n"
        f"⏱ <b>{format_duration(info['duration'])}</b>   ·   👁 <b>{compact_num(info.get('views'))}</b>   ·   📅 <b>{format_upload_date(info.get('upload_date'))}</b>\n"
        "━━━━━━━━━━━━━━━━\n"
        "📥 <b>Choose your quality</b>\n"
        "<i>Sizes shown are estimates.</i>"
    )


def final_caption(job: dict, label: str, size: int, duration: int, part: int = 1, total: int = 1, audio: bool = False) -> str:
    head = "🎵" if audio else "🎬"
    meta = (
        f"{'🎧' if audio else '📺'} <b>{label}</b>   ·   💾 <b>{format_bytes(size)}</b>   ·   ⏱ <b>{format_duration(duration)}</b>"
    )
    if total > 1:
        meta += f"\n🧩 <b>Part {part}/{total}</b>"
    return (
        f"{head} <b>{esc(job['title'][:180])}</b>\n"
        f"👤 {esc(job['uploader'])}\n"
        "━━━━━━━━━━━━━━━━\n"
        f"{meta}"
    )


# ───────────────────────── Download ─────────────────────────


def video_format(h: int, portrait: bool) -> str:
    dim = "width" if portrait else "height"
    cap = int(h * 1.1)
    return f"bv*[{dim}<={cap}]+ba/b[{dim}<={cap}]/bv*+ba/b"


def _download_once(url: str, mode: str, out_dir: Path, state: dict, cancel: threading.Event, portrait: bool, fallback: bool) -> Path:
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

    opts = base_ydl_opts(fallback)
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

    with yt_dlp.YoutubeDL(opts) as ydl:
        ydl.download([url])

    files = [
        p for p in out_dir.iterdir()
        if p.is_file() and p.name not in ("thumb_raw", "thumb.jpg") and not p.name.endswith((".part", ".ytdl"))
    ]
    if not files:
        raise RuntimeError("Download finished but no output file was found.")
    return max(files, key=lambda p: p.stat().st_size)


def run_ytdlp_download(url: str, mode: str, out_dir: Path, state: dict, cancel: threading.Event, portrait: bool) -> Path:
    try:
        return _download_once(url, mode, out_dir, state, cancel, portrait, False)
    except Exception as exc:  # noqa: BLE001
        if cancel.is_set() or any(k in str(exc).lower() for k in NO_RETRY_MARKERS):
            raise
        log.warning("Download failed, retrying with fallback client: %s", exc)
        state.update({"phase": "starting", "pct": 0.0})
        return _download_once(url, mode, out_dir, state, cancel, portrait, True)


async def progress_updater(status_msg: Message, state: dict, stop_event: asyncio.Event, title: str, label: str, stop_kb):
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
            await safe_edit(status_msg, text, markup)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=4.0)
        except asyncio.TimeoutError:
            pass


# ───────────────────────── Telegram Handlers ─────────────────────────

HELP_TEXT = (
    "📖 <b>How to use</b>\n\n"
    "1️⃣ Send any YouTube video / Shorts link\n"
    "2️⃣ Pick a quality (sizes shown) or 🎵 MP3\n"
    "3️⃣ Get the file right here in chat\n\n"
    "✨ <b>Features</b>\n"
    "• 360p → 4K UHD, MP3 192 kbps\n"
    "• Files over 1.9 GB auto-split into playable parts\n"
    "• ⚡ Instant re-delivery of videos you've fetched before\n"
    "• ✖ Cancel any running download"
)


@app.on_message(filters.command("start") & filters.private)
async def start_cmd(client: Client, message: Message):
    if not is_allowed(message.from_user.id):
        return await message.reply_text("🔒 This is a private bot.")
    name = esc(message.from_user.first_name or "there")
    extra = ""
    if is_admin(message.from_user.id):
        age = cookies_age_days()
        c_status = "✅ Active" + (f" ({age:.0f}d old)" if age is not None else "") if cookies_ok() else "❌ Not set"
        extra = f"\n\n🛠 <b>Admin</b>\n🍪 Cookies: {c_status}\n/setcookies · /clearcookies · /stats"

    await message.reply_text(
        f"👋 <b>Hey {name}!</b>\n\n"
        "🎬 <b>YouTube Downloader — Premium</b>\n"
        "Send me any YouTube or Shorts link and I'll fetch it in\n"
        "<b>360p · 480p · 720p · 1080p · 2K · 4K</b> or <b>MP3</b>.\n\n"
        "📎 Just paste a link to begin."
        f"{extra}",
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )


@app.on_message(filters.command("help") & filters.private)
async def help_cmd(client: Client, message: Message):
    if not is_allowed(message.from_user.id):
        return
    await message.reply_text(HELP_TEXT, parse_mode=enums.ParseMode.HTML)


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
        f"🍪 Cookies: <b>{cookie_line}</b>",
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
    await message.reply_text("✅ Cookies removed.")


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
    await message.reply_text(
        f"✅ <b>Cookies saved</b> · {count} entries\nNew downloads will use them immediately.",
        parse_mode=enums.ParseMode.HTML,
    )


@app.on_message(
    filters.text & filters.private & ~filters.command(["start", "help", "stats", "setcookies", "clearcookies"])
)
async def handle_link(client: Client, message: Message):
    if not is_allowed(message.from_user.id):
        return await message.reply_text("🔒 This is a private bot.")
    match = YT_URL_RE.search(message.text or "")
    if not match:
        return await message.reply_text("🔗 Please send a valid YouTube video or Shorts link.")

    url = match.group(0)
    status = await message.reply_text("🔎 <b>Fetching video info…</b>", parse_mode=enums.ParseMode.HTML)
    try:
        info = await asyncio.to_thread(extract_video_info, url)
    except Exception as exc:  # noqa: BLE001
        err = str(exc)
        log.warning("Info extraction failed: %s", err)
        msg, needs_cookies = friendly_error(err)
        tail = ""
        if needs_cookies:
            tail = "\n<i>Admin has been notified.</i>" if not is_admin(message.from_user.id) else "\n<i>Use /setcookies to upload fresh cookies.</i>"
            await alert_admins(COOKIE_ALERT_TEXT, "cookies")
        if msg.startswith("⚠️"):
            tail += f"\n<code>{esc(err[:200])}</code>"
        return await safe_edit(status, f"❌ <b>Couldn't read this video</b>\n{msg}{tail}")

    prune_pending_jobs()
    token = secrets.token_urlsafe(6)
    PENDING_JOBS[token] = {
        "url": url,
        "vid": info["id"],
        "title": info["title"],
        "uploader": info["uploader"],
        "duration": info["duration"],
        "thumbnail": info["thumbnail"],
        "size_map": info["size_map"],
        "portrait": info["portrait"],
        "owner_id": message.from_user.id,
        "created_at": time.time(),
    }

    kb = make_quality_keyboard(token, info["heights"], info["size_map"], info["duration"])
    caption = card_caption(info)
    card_path = TMP_ROOT / f"card_{token}.jpg"
    img = await asyncio.to_thread(build_card_image, info["id"], info["thumbnail"], card_path)
    try:
        if img:
            await message.reply_photo(photo=img, caption=caption, parse_mode=enums.ParseMode.HTML, reply_markup=kb)
            try:
                await status.delete()
            except Exception:  # noqa: BLE001
                pass
        else:
            await safe_edit(status, caption, reply_markup=kb)
    except Exception as exc:  # noqa: BLE001
        log.warning("Card photo failed, falling back to text: %s", exc)
        await safe_edit(status, caption, reply_markup=kb)
    finally:
        card_path.unlink(missing_ok=True)


async def send_cached(client: Client, chat_id: int, entry: list[dict]) -> bool:
    try:
        for it in entry:
            if it["kind"] == "audio":
                await client.send_audio(chat_id, it["fid"], caption=it["caption"], parse_mode=enums.ParseMode.HTML)
            else:
                await client.send_video(
                    chat_id, it["fid"], caption=it["caption"], supports_streaming=True, parse_mode=enums.ParseMode.HTML
                )
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("Cached send failed, will re-download: %s", exc)
        return False


@app.on_callback_query(filters.regex(r"^(?:dl|cancel|stop)\|"))
async def handle_callback(client: Client, query):
    parts = query.data.split("|")
    action, token = parts[0], parts[1]

    if not is_allowed(query.from_user.id):
        return await query.answer("Private bot.", show_alert=True)

    if action == "stop":
        run = RUNNING.get(token)
        if not run or run["owner"] != query.from_user.id:
            return await query.answer("Nothing to cancel.")
        run["cancel"].set()
        return await query.answer("Cancelling…")

    if action == "cancel":
        PENDING_JOBS.pop(token, None)
        await query.answer("Cancelled.")
        try:
            await query.message.delete()
        except Exception:  # noqa: BLE001
            pass
        return

    job = PENDING_JOBS.get(token)
    if not job:
        return await query.answer("This request expired. Send the link again.", show_alert=True)
    if job["owner_id"] != query.from_user.id:
        return await query.answer("This request belongs to another user.", show_alert=True)

    mode = parts[2]
    PENDING_JOBS.pop(token, None)
    await query.answer("Queued ✅")
    await run_job(client, query, token, job, mode)


async def run_job(client: Client, query, token: str, job: dict, mode: str):
    global JOB_SEMAPHORE
    uid = query.from_user.id
    status_msg = query.message
    is_mp3 = mode == "mp3"
    label = "MP3 192k" if is_mp3 else quality_label(int(mode))
    cancel = threading.Event()
    RUNNING[token] = {"cancel": cancel, "owner": uid}
    stop_kb = InlineKeyboardMarkup([[InlineKeyboardButton("✖ Cancel", callback_data=f"stop|{token}")]])
    STATS["jobs"] += 1

    # ⚡ Instant delivery if this exact video+quality was sent before
    ck = cache_key(job["vid"], mode)
    if job["vid"] and ck in FILE_CACHE:
        await safe_edit(status_msg, "⚡ <b>Instant delivery</b>\nYou've fetched this before — sending from cache…")
        if await send_cached(client, uid, FILE_CACHE[ck]):
            STATS["cache_hits"] += 1
            STATS["ok"] += 1
            RUNNING.pop(token, None)
            try:
                await status_msg.delete()
            except Exception:  # noqa: BLE001
                pass
            return
        FILE_CACHE.pop(ck, None)
        cache_save()

    if JOB_SEMAPHORE is None:
        JOB_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)

    try:
        if JOB_SEMAPHORE.locked():
            await safe_edit(status_msg, "🕒 <b>In queue…</b>\nAnother download is running. Yours starts next.", stop_kb)

        async with JOB_SEMAPHORE:
            if cancel.is_set():
                STATS["cancelled"] += 1
                return await safe_edit(status_msg, "🛑 <b>Cancelled.</b>")

            task_dir = TMP_ROOT / f"job_{secrets.token_hex(4)}"
            task_dir.mkdir(parents=True, exist_ok=True)
            state = {"phase": "starting", "pct": 0.0}
            stop_event = asyncio.Event()
            updater = asyncio.create_task(
                progress_updater(status_msg, state, stop_event, job["title"], label, stop_kb)
            )

            try:
                est = None if is_mp3 else job["size_map"].get(int(mode))
                need = max(300 * 1024 * 1024, int(est * 2.2)) if est else 300 * 1024 * 1024
                free = disk_free()
                if free < need:
                    raise StorageLow(f"needs ~{format_bytes(need)}, free {format_bytes(free)}")

                out_file = await asyncio.to_thread(
                    run_ytdlp_download, job["url"], mode, task_dir, state, cancel, job["portrait"]
                )
                thumb_path = await asyncio.to_thread(download_thumbnail, job["vid"], job.get("thumbnail"), task_dir)

                cache_items: list[dict] = []

                if is_mp3:
                    stop_event.set()
                    await updater
                    size = out_file.stat().st_size
                    caption = final_caption(job, label, size, job["duration"], audio=True)
                    await safe_edit(status_msg, f"⬆️ <b>Uploading MP3…</b>\n🎵 <i>{esc(job['title'][:50])}</i>")
                    last_up = [0.0]

                    async def up_progress(cur, tot):
                        now_t = time.time()
                        if now_t - last_up[0] >= 4.0 or cur == tot:
                            last_up[0] = now_t
                            pct = (cur / tot * 100.0) if tot else 0.0
                            await safe_edit(
                                status_msg,
                                f"⬆️ <b>Uploading MP3</b>  ·  {pct:.1f}%\n"
                                f"<code>{progress_bar(pct)}</code>\n"
                                f"📦 {format_bytes(cur)} / {format_bytes(tot)}",
                            )

                    sent = await client.send_audio(
                        chat_id=uid,
                        audio=str(out_file),
                        title=job["title"],
                        performer=job["uploader"],
                        duration=job["duration"],
                        thumb=thumb_path,
                        caption=caption,
                        parse_mode=enums.ParseMode.HTML,
                        progress=up_progress,
                    )
                    STATS["bytes"] += size
                    if sent and sent.audio:
                        cache_items.append({"kind": "audio", "fid": sent.audio.file_id, "caption": caption})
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
                        last_up = [0.0]

                        async def up_progress(cur, tot, _lbl=part_label):
                            now_t = time.time()
                            if now_t - last_up[0] >= 4.0 or cur == tot:
                                last_up[0] = now_t
                                pct = (cur / tot * 100.0) if tot else 0.0
                                await safe_edit(
                                    status_msg,
                                    f"⬆️ <b>Uploading {_lbl}</b>  ·  {pct:.1f}%\n"
                                    f"<code>{progress_bar(pct)}</code>\n"
                                    f"📦 {format_bytes(cur)} / {format_bytes(tot)}",
                                )

                        await safe_edit(
                            status_msg,
                            f"⬆️ <b>Uploading {part_label}…</b>\n🎬 <i>{esc(job['title'][:50])}</i>",
                        )
                        caption = final_caption(job, label, size, part_dur, idx, total_parts)
                        sent = await client.send_video(
                            chat_id=uid,
                            video=str(part),
                            caption=caption,
                            duration=part_dur,
                            width=width or None,
                            height=height or None,
                            thumb=thumb_path,
                            supports_streaming=True,
                            parse_mode=enums.ParseMode.HTML,
                            progress=up_progress,
                        )
                        STATS["bytes"] += size
                        if sent and sent.video:
                            cache_items.append({"kind": "video", "fid": sent.video.file_id, "caption": caption})
                        part.unlink(missing_ok=True)

                if job["vid"] and cache_items:
                    FILE_CACHE[ck] = cache_items
                    cache_save()

                STATS["ok"] += 1
                await status_msg.delete()

            except Exception as exc:  # noqa: BLE001
                stop_event.set()
                try:
                    await updater
                except Exception:  # noqa: BLE001
                    pass
                if cancel.is_set():
                    STATS["cancelled"] += 1
                    await safe_edit(status_msg, "🛑 <b>Cancelled.</b>\nSend the link again anytime.")
                    return
                STATS["failed"] += 1
                log.exception("Download/upload job failed")
                err = str(exc)
                if isinstance(exc, StorageLow):
                    msg, needs_cookies = f"💽 Not enough server storage ({esc(err)}). Try a lower quality.", False
                else:
                    msg, needs_cookies = friendly_error(err)
                tail = ""
                if needs_cookies:
                    tail = "\n<i>Admin has been notified.</i>" if not is_admin(uid) else "\n<i>Use /setcookies to upload fresh cookies.</i>"
                    await alert_admins(COOKIE_ALERT_TEXT, "cookies")
                if msg.startswith("⚠️"):
                    tail += f"\n<code>{esc(err[:200])}</code>"
                await safe_edit(status_msg, f"❌ <b>Download failed</b>\n{msg}{tail}")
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
    })


async def main():
    global JOB_SEMAPHORE
    JOB_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)
    cache_load()

    log.info("Starting Pyrogram bot client…")
    await app.start()
    me = await app.get_me()
    log.info("YouTube 4K Bot (@%s) started and listening for updates.", me.username)
    if not ADMINS:
        log.warning("ADMIN_IDS is empty: cookie alerts, /stats and /setcookies are disabled.")

    try:
        await app.set_bot_commands([
            BotCommand("start", "Start the bot"),
            BotCommand("help", "How to use"),
            BotCommand("stats", "Bot stats (admin)"),
            BotCommand("setcookies", "Upload YouTube cookies (admin)"),
        ])
    except Exception as exc:  # noqa: BLE001
        log.warning("set_bot_commands failed: %s", exc)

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

    watcher = asyncio.create_task(cookie_watcher())
    try:
        await idle()
    finally:
        watcher.cancel()
        await app.stop()
        await runner.cleanup()


if __name__ == "__main__":
    _loop.run_until_complete(main())
