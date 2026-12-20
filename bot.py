import asyncio
import html
import logging
import math
import os
import re
import secrets
import shutil
import subprocess
import time
import urllib.request
from pathlib import Path

import yt_dlp
from aiohttp import web
from PIL import Image
from pyrogram import Client, enums, filters, idle
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

# ───────────────────────── Configuration ─────────────────────────

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_ID_RAW = os.getenv("API_ID", "").strip()
API_HASH = os.getenv("API_HASH", "").strip()
PORT = int(os.getenv("PORT", "7860"))
MAX_CONCURRENT_JOBS = max(1, int(os.getenv("MAX_CONCURRENT_JOBS", "2")))
TMP_ROOT = Path(os.getenv("TMP_DIR", "/tmp/ytdl"))
COOKIES_PATH = Path(os.getenv("COOKIES_PATH", str(TMP_ROOT / "cookies.txt")))
MAX_PART_BYTES = 1_900_000_000  # ~1.90 GB safe cap (below Telegram 2 GB limit)

ADMINS = {int(x) for x in re.split(r"[\s,]+", os.getenv("ADMIN_IDS", "").strip()) if x.isdigit()}

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger(__name__)

if not BOT_TOKEN or not API_ID_RAW.isdigit() or not API_HASH:
    raise RuntimeError("Missing required env vars: BOT_TOKEN, API_ID, API_HASH")

API_ID = int(API_ID_RAW)
TMP_ROOT.mkdir(parents=True, exist_ok=True)

YT_URL_RE = re.compile(
    r"https?://(?:www\.|m\.|music\.)?(?:youtube\.com/(?:watch\?[^\s]*v=|shorts/|live/|embed/)|youtu\.be/)[A-Za-z0-9_-]{6,}[^\s]*",
    re.I,
)
TARGET_HEIGHTS = (360, 480, 720, 1080, 1440, 2160)

# In-memory cache: token -> {"url", "title", "duration", "thumbnail", "uploader", "owner_id", "created_at"}
PENDING_JOBS: dict[str, dict] = {}
WAITING_COOKIES: set[int] = set()
JOB_SEMAPHORE: asyncio.Semaphore | None = None

# Ensure an event loop exists before Pyrogram Client initialization on Python 3.11+
try:
    _loop = asyncio.get_event_loop()
except RuntimeError:
    _loop = asyncio.new_event_loop()
    asyncio.set_event_loop(_loop)

app = Client(
    "yt4k_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)


# ───────────────────────── Helpers ─────────────────────────


def is_admin(user_id: int | None) -> bool:
    return bool(user_id and user_id in ADMINS)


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


def progress_bar(pct: float, width: int = 10) -> str:
    filled = max(0, min(width, int(round((pct / 100.0) * width))))
    return "▰" * filled + "▱" * (width - filled)


def sanitize_filename(name: str, limit: int = 80) -> str:
    clean = re.sub(r'[\\/*?:"<>|\r\n]+', " ", name or "video").strip()
    clean = re.sub(r"\s{2,}", " ", clean)
    return (clean[:limit].strip() or "video")


def base_ydl_opts() -> dict:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "geo_bypass": True,
        "nocheckcertificate": True,
        "socket_timeout": 30,
        "retries": 5,
        "fragment_retries": 5,
    }
    if COOKIES_PATH.exists() and COOKIES_PATH.stat().st_size > 20:
        opts["cookiefile"] = str(COOKIES_PATH)
    return opts


def prune_pending_jobs():
    cutoff = time.time() - 3600
    stale = [k for k, v in PENDING_JOBS.items() if v.get("created_at", 0) < cutoff]
    for k in stale:
        PENDING_JOBS.pop(k, None)


def estimate_size_for_height(formats: list[dict], height: int) -> int | None:
    best_video = 0
    best_audio = 0
    for f in formats:
        vcodec = f.get("vcodec") or "none"
        acodec = f.get("acodec") or "none"
        fsize = f.get("filesize") or f.get("filesize_approx") or 0
        if vcodec != "none" and acodec == "none" and f.get("height") == height:
            if fsize > best_video:
                best_video = fsize
        elif acodec != "none" and vcodec == "none":
            if fsize > best_audio:
                best_audio = fsize
        elif vcodec != "none" and acodec != "none" and f.get("height") == height:
            if fsize > best_video:
                best_video = fsize
                best_audio = 0
    total = best_video + best_audio
    return int(total) if total > 0 else None


def extract_video_info(url: str) -> dict:
    opts = base_ydl_opts()
    # Info fetch me format select mat karao: warna "Requested format is not available" aata hai
    opts["format"] = "bv*+ba/b"
    opts["ignore_no_formats_error"] = True
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
    formats = info.get("formats") or []
    if not any((f.get("vcodec") or "none") != "none" or (f.get("acodec") or "none") != "none" for f in formats):
        raise RuntimeError(
            "No downloadable formats returned by YouTube (JS runtime/cookies/IP issue). "
            "Make sure Deno + yt-dlp[default] are installed and cookies are fresh."
        )
    available_heights = sorted(
        {
            f["height"]
            for f in formats
            if (f.get("vcodec") or "none") != "none" and f.get("height") in TARGET_HEIGHTS
        }
    )
    if not available_heights:
        available_heights = [720]
    size_map = {h: estimate_size_for_height(formats, h) for h in available_heights}
    return {
        "title": info.get("title") or "YouTube Video",
        "uploader": info.get("uploader") or info.get("channel") or "YouTube",
        "duration": int(info.get("duration") or 0),
        "thumbnail": info.get("thumbnail"),
        "heights": available_heights,
        "size_map": size_map,
    }


def download_thumbnail(url: str | None, dest: Path) -> str | None:
    if not url:
        return None
    raw_path = dest / "thumb_raw"
    jpg_path = dest / "thumb.jpg"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw_path.write_bytes(resp.read())
        with Image.open(raw_path) as img:
            img = img.convert("RGB")
            img.thumbnail((320, 320))
            img.save(jpg_path, "JPEG", quality=85)
        return str(jpg_path)
    except Exception:
        return None


def probe_duration(file_path: Path) -> float:
    try:
        out = subprocess.check_output(
            [
                "ffprobe",
                "-v", "error",
                "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1",
                str(file_path),
            ],
            stderr=subprocess.DEVNULL,
            timeout=30,
        )
        return max(0.0, float(out.decode().strip()))
    except Exception:
        return 0.0


def split_video_playable(file_path: Path, out_dir: Path, max_bytes: int = MAX_PART_BYTES) -> list[Path]:
    """Split a large video into playable MP4 parts under max_bytes using stream copy (no re-encode)."""
    total_size = file_path.stat().st_size
    if total_size <= max_bytes:
        return [file_path]

    duration = probe_duration(file_path)
    if duration <= 0:
        raise RuntimeError("Could not read video duration for splitting.")

    # Use 92% safety factor so variable bitrate peaks still stay under 2 GB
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
    # If any part still exceeds 2 GB (rare VBR spike), recursively split that part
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
    try:
        await msg.edit_text(text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup)
    except MessageNotModified:
        pass
    except FloodWait as e:
        await asyncio.sleep(e.value)
        try:
            await msg.edit_text(text, parse_mode=enums.ParseMode.HTML, reply_markup=reply_markup)
        except Exception:
            pass
    except Exception:
        pass


def make_quality_keyboard(token: str, heights: list[int], size_map: dict) -> InlineKeyboardMarkup:
    rows = []
    row = []
    for h in heights:
        tag = f"{h}p 4K" if h >= 2160 else (f"{h}p 2K" if h == 1440 else f"{h}p")
        sz = size_map.get(h)
        label = f"🎬 {tag}" + (f" · {format_bytes(sz)}" if sz else "")
        row.append(InlineKeyboardButton(label, callback_data=f"dl|{token}|{h}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([
        InlineKeyboardButton("🎵 Audio MP3", callback_data=f"dl|{token}|mp3"),
        InlineKeyboardButton("✖ Cancel", callback_data=f"cancel|{token}"),
    ])
    return InlineKeyboardMarkup(rows)


def run_ytdlp_download(url: str, mode: str, out_dir: Path, progress_state: dict) -> Path:
    def hook(d):
        if d.get("status") == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            downloaded = d.get("downloaded_bytes") or 0
            speed = d.get("speed") or 0
            eta = d.get("eta") or 0
            pct = (downloaded / total * 100.0) if total else 0.0
            progress_state.update({
                "phase": "downloading",
                "pct": pct,
                "downloaded": downloaded,
                "total": total,
                "speed": speed,
                "eta": eta,
            })
        elif d.get("status") == "finished":
            progress_state.update({"phase": "merging", "pct": 100.0})

    opts = base_ydl_opts()
    opts["outtmpl"] = str(out_dir / "%(title).70s.%(ext)s")
    opts["progress_hooks"] = [hook]

    if mode == "mp3":
        opts["format"] = "ba/b"
        opts["postprocessors"] = [
            {
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": "192",
            }
        ]
    else:
        height = int(mode)
        opts["format"] = f"bv*[height<={height}]+ba/b[height<={height}]/bv*+ba/b"
        opts["merge_output_format"] = "mp4"

    with yt_dlp.YoutubeDL(opts) as ydl:
        ydl.download([url])

    files = [
        p for p in out_dir.iterdir()
        if p.is_file() and p.name not in ("thumb_raw", "thumb.jpg") and not p.name.endswith((".part", ".ytdl"))
    ]
    if not files:
        raise RuntimeError("Download finished but no output file was found.")
    # Return the largest media file produced
    return max(files, key=lambda p: p.stat().st_size)


async def progress_updater(status_msg: Message, state: dict, stop_event: asyncio.Event, title: str):
    short_title = html.escape(title[:48])
    last_text = ""
    while not stop_event.is_set():
        phase = state.get("phase", "starting")
        if phase == "starting":
            text = f"<b>⏳ Starting download…</b>\n<code>{short_title}</code>"
        elif phase == "downloading":
            pct = state.get("pct", 0.0)
            bar = progress_bar(pct)
            dl = format_bytes(state.get("downloaded", 0))
            tot = format_bytes(state.get("total", 0))
            spd = format_bytes(state.get("speed", 0)) + "/s"
            eta = format_duration(state.get("eta", 0))
            text = (
                f"<b>⬇️ Downloading… {pct:.1f}%</b>\n"
                f"<code>{bar}</code>\n"
                f"{dl} / {tot} · {spd} · ETA {eta}"
            )
        elif phase == "merging":
            text = f"<b>⚙️ Merging audio &amp; video…</b>\n<code>{short_title}</code>"
        elif phase == "splitting":
            text = f"<b>✂️ Splitting into playable 2 GB parts…</b>\n<code>{short_title}</code>"
        else:
            text = last_text

        if text and text != last_text:
            last_text = text
            await safe_edit(status_msg, text)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=3.5)
        except asyncio.TimeoutError:
            pass


# ───────────────────────── Telegram Handlers ─────────────────────────


@app.on_message(filters.command("start") & filters.private)
async def start_cmd(client: Client, message: Message):
    name = html.escape(message.from_user.first_name or "there")
    cookie_line = ""
    if is_admin(message.from_user.id):
        c_status = "Active" if (COOKIES_PATH.exists() and COOKIES_PATH.stat().st_size > 20) else "Not set"
        cookie_line = f"\n\n<i>Admin: Cookies {c_status} · /setcookies · /clearcookies</i>"

    await message.reply_text(
        f"<b>YouTube 4K Downloader</b>\n\n"
        f"Hello, <b>{name}</b>.\n"
        "Send any YouTube video or Shorts link to download in:\n"
        "• <b>360p / 480p / 720p / 1080p / 2K / 4K (2160p)</b>\n"
        "• <b>MP3 Audio (192 kbps)</b>\n"
        "• Videos over <b>1.9 GB</b> are auto-split into playable MP4 parts."
        f"{cookie_line}",
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )


@app.on_message(filters.command("setcookies") & filters.private)
async def setcookies_cmd(client: Client, message: Message):
    if not is_admin(message.from_user.id):
        return await message.reply_text("Admin only.")
    WAITING_COOKIES.add(message.from_user.id)
    await message.reply_text(
        "Send your exported YouTube <code>cookies.txt</code> file as a document now.\n"
        "<i>(Tip: Use a spare Gmail account, not your primary Google account.)</i>",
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
    await message.download(file_name=str(COOKIES_PATH))
    WAITING_COOKIES.discard(message.from_user.id)
    await message.reply_text("✅ <b>cookies.txt saved!</b> YouTube downloads will now use it immediately.", parse_mode=enums.ParseMode.HTML)


@app.on_message(filters.text & filters.private & ~filters.command(["start", "setcookies", "clearcookies"]))
async def handle_link(client: Client, message: Message):
    match = YT_URL_RE.search(message.text or "")
    if not match:
        return await message.reply_text("Send a valid YouTube video or Shorts link.")

    url = match.group(0)
    status = await message.reply_text("🔎 <b>Fetching video info…</b>", parse_mode=enums.ParseMode.HTML)
    try:
        info = await asyncio.to_thread(extract_video_info, url)
    except Exception as exc:
        err = str(exc)
        log.warning("Info extraction failed: %s", err)
        hint = ""
        if "confirm you" in err.lower() or "sign in" in err.lower() or "bot" in err.lower():
            hint = "\n\n<i>YouTube asked for verification. Admin: upload fresh cookies with /setcookies.</i>"
        return await safe_edit(
            status,
            f"⚠️ <b>Could not read video info.</b>\n<code>{html.escape(err[:280])}</code>{hint}",
        )

    prune_pending_jobs()
    token = secrets.token_urlsafe(6)
    PENDING_JOBS[token] = {
        "url": url,
        "title": info["title"],
        "uploader": info["uploader"],
        "duration": info["duration"],
        "thumbnail": info["thumbnail"],
        "owner_id": message.from_user.id,
        "created_at": time.time(),
    }

    caption = (
        f"<b>{html.escape(info['title'])}</b>\n\n"
        f"Channel: <b>{html.escape(info['uploader'])}</b>\n"
        f"Duration: <b>{format_duration(info['duration'])}</b>\n\n"
        "Select quality:"
    )
    kb = make_quality_keyboard(token, info["heights"], info["size_map"])
    await safe_edit(status, caption, reply_markup=kb)


@app.on_callback_query(filters.regex(r"^(?:dl|cancel)\|"))
async def handle_callback(client: Client, query):
    parts = query.data.split("|")
    action = parts[0]
    token = parts[1]
    job = PENDING_JOBS.get(token)

    if action == "cancel":
        if job and job["owner_id"] == query.from_user.id:
            PENDING_JOBS.pop(token, None)
        await query.answer("Cancelled.")
        try:
            await query.message.delete()
        except Exception:
            pass
        return

    if not job:
        return await query.answer("Link expired. Send the YouTube link again.", show_alert=True)
    if job["owner_id"] != query.from_user.id:
        return await query.answer("This request belongs to another user.", show_alert=True)

    mode = parts[2]
    PENDING_JOBS.pop(token, None)
    await query.answer("Queued!")

    status_msg = query.message
    global JOB_SEMAPHORE
    if JOB_SEMAPHORE is None:
        JOB_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)
    if JOB_SEMAPHORE.locked():
        await safe_edit(status_msg, "🕒 <b>Waiting in queue…</b> Another heavy download is running.")

    async with JOB_SEMAPHORE:
        task_dir = TMP_ROOT / f"job_{secrets.token_hex(4)}"
        task_dir.mkdir(parents=True, exist_ok=True)
        state = {"phase": "starting", "pct": 0.0}
        stop_event = asyncio.Event()
        updater = asyncio.create_task(progress_updater(status_msg, state, stop_event, job["title"]))

        try:
            out_file = await asyncio.to_thread(run_ytdlp_download, job["url"], mode, task_dir, state)
            thumb_path = await asyncio.to_thread(download_thumbnail, job.get("thumbnail"), task_dir)

            if mode == "mp3":
                stop_event.set()
                await updater
                await safe_edit(status_msg, f"<b>⬆️ Uploading MP3…</b>\n<code>{html.escape(job['title'][:48])}</code>")
                last_up = [0.0]

                async def up_progress(cur, tot):
                    now_t = time.time()
                    if now_t - last_up[0] >= 3.0 or cur == tot:
                        last_up[0] = now_t
                        pct = (cur / tot * 100.0) if tot else 0.0
                        await safe_edit(
                            status_msg,
                            f"<b>⬆️ Uploading MP3… {pct:.1f}%</b>\n<code>{progress_bar(pct)}</code>\n{format_bytes(cur)} / {format_bytes(tot)}",
                        )

                await client.send_audio(
                    chat_id=query.from_user.id,
                    audio=str(out_file),
                    title=job["title"],
                    performer=job["uploader"],
                    duration=job["duration"],
                    thumb=thumb_path,
                    caption=f"<b>{html.escape(job['title'])}</b>",
                    parse_mode=enums.ParseMode.HTML,
                    progress=up_progress,
                )
                out_file.unlink(missing_ok=True)
                await status_msg.delete()
                return

            # Video mode: auto-split if > 1.90 GB
            if out_file.stat().st_size > MAX_PART_BYTES:
                state["phase"] = "splitting"
                split_dir = task_dir / "parts"
                split_dir.mkdir(exist_ok=True)
                part_files = await asyncio.to_thread(split_video_playable, out_file, split_dir, MAX_PART_BYTES)
                # Remove original huge file to free disk immediately
                out_file.unlink(missing_ok=True)
            else:
                part_files = [out_file]

            stop_event.set()
            await updater

            total_parts = len(part_files)
            for idx, part in enumerate(part_files, 1):
                part_label = f"Part {idx}/{total_parts}" if total_parts > 1 else f"{mode}p"
                part_dur = int(probe_duration(part)) or (job["duration"] if total_parts == 1 else 0)
                last_up = [0.0]

                async def up_progress(cur, tot, _idx=idx, _total=total_parts, _lbl=part_label):
                    now_t = time.time()
                    if now_t - last_up[0] >= 3.5 or cur == tot:
                        last_up[0] = now_t
                        pct = (cur / tot * 100.0) if tot else 0.0
                        await safe_edit(
                            status_msg,
                            f"<b>⬆️ Uploading {_lbl}… {pct:.1f}%</b>\n"
                            f"<code>{progress_bar(pct)}</code>\n"
                            f"{format_bytes(cur)} / {format_bytes(tot)}",
                        )

                await safe_edit(
                    status_msg,
                    f"<b>⬆️ Uploading {part_label}…</b>\n<code>{html.escape(job['title'][:48])}</code>",
                )
                caption = (
                    f"<b>{html.escape(job['title'])}</b>\n"
                    f"Quality: <b>{mode}p</b>"
                    + (f" · <b>Part {idx}/{total_parts}</b>" if total_parts > 1 else "")
                    + f" · {format_bytes(part.stat().st_size)}"
                )
                await client.send_video(
                    chat_id=query.from_user.id,
                    video=str(part),
                    caption=caption,
                    duration=part_dur,
                    thumb=thumb_path,
                    supports_streaming=True,
                    parse_mode=enums.ParseMode.HTML,
                    progress=up_progress,
                )
                part.unlink(missing_ok=True)

            await status_msg.delete()

        except Exception as exc:
            stop_event.set()
            try:
                await updater
            except Exception:
                pass
            log.exception("Download/upload job failed")
            err = str(exc)
            hint = ""
            if "confirm you" in err.lower() or "sign in" in err.lower() or "bot" in err.lower():
                hint = "\n\n<i>Admin: upload fresh YouTube cookies via /setcookies.</i>"
            await safe_edit(
                status_msg,
                f"⚠️ <b>Download failed.</b>\n<code>{html.escape(err[:300])}</code>{hint}",
            )
        finally:
            stop_event.set()
            shutil.rmtree(task_dir, ignore_errors=True)


# ───────────────────────── Health Web Server (HF Spaces + UptimeRobot) ─────────────────────────


async def health(request):
    return web.json_response({"status": "ok", "service": "yt-4k-downloader"})


async def main():
    global JOB_SEMAPHORE
    JOB_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)

    log.info("Starting Pyrogram bot client…")
    await app.start()
    me = await app.get_me()
    log.info("YouTube 4K Bot (@%s) started and listening for updates.", me.username)

    webapp = web.Application()
    webapp.router.add_get("/", health)
    webapp.router.add_get("/health", health)
    runner = web.AppRunner(webapp)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("Health server listening on port %s", PORT)

    try:
        await idle()
    finally:
        await app.stop()
        await runner.cleanup()


if __name__ == "__main__":
    _loop.run_until_complete(main())
