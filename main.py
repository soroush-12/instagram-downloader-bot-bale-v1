# -*- coding: utf-8 -*-
"""
InstaSave for Bale — queue v4 with SQLite task queue and countdown messages.
Use only for public content you own or are authorized to download.
Install in Pydroid 3:
    pip install requests yt-dlp instaloader
FFmpeg is optional; it is needed for audio extraction/merging.
"""
import os
import re
import json
import time
import shutil
import sqlite3
import tempfile
import threading
import traceback
import uuid
import secrets
from contextlib import contextmanager
from pathlib import Path

import requests
from flask import Flask, jsonify, request

try:
    import yt_dlp
except ImportError:
    yt_dlp = None

try:
    import instaloader
except ImportError:
    instaloader = None

BASE = "https://tapi.bale.ai/bot"
DATA_DIR = Path(os.getenv("DATA_DIR", "./data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_FILE = str(DATA_DIR / "instasave.sqlite3")
DOWNLOAD_DIR = DATA_DIR / "instasave_downloads"
DELETE_AFTER = 60
MAX_MEDIA_MB = 15
MAX_UPLOAD_MB = 15  # requested media size cap
QUEUE_WORKERS = max(1, min(3, int(os.getenv("BALE_QUEUE_WORKERS", "2"))))
API_CONNECT_TIMEOUT = 20
API_READ_TIMEOUT = 300
# توکن فقط از Environment Variables خوانده می‌شود؛ هرگز در کد یا GitHub قرار نده.
BOT_TOKEN = os.getenv("BALE_BOT_TOKEN", "").strip()
PUBLIC_BASE_URL = os.getenv("BALE_PUBLIC_URL", os.getenv("RENDER_EXTERNAL_URL", "")).strip().rstrip("/")
WEBHOOK_SECRET = os.getenv("BALE_WEBHOOK_SECRET", "").strip() or secrets.token_urlsafe(32)
if not re.fullmatch(r"[A-Za-z0-9_-]{20,128}", WEBHOOK_SECRET):
    raise RuntimeError("BALE_WEBHOOK_SECRET باید ۲۰ تا ۱۲۸ نویسه و فقط شامل حروف انگلیسی، عدد، _ یا - باشد.")
WEBHOOK_PATH = f"/bale/webhook/{WEBHOOK_SECRET}"
BOT_USERNAME = os.getenv("BALE_BOT_USERNAME", "InstaSaveBaleBot").strip().lstrip("@")
BOT_USERNAME = BOT_USERNAME or "InstaSaveBaleBot"
REQUIRED_CHANNELS = ("@toktok_downloader", "@khabariran5")

AUDIO_CAPTION = (
    "🎧 فایل صوتی ویدیو بالا\n\n"
    "📌 اگه این فایل بعد از اینکه «ذخیره در موزیک» رو زدی، توی پلیر موزیک گوشیت نمایش داده نشد، نگران نباش! "
    "بعضی از پلیرهای رسمی (مثل پلیر پیش‌فرض شیائومی) فایل‌های صوتی کوتاه رو توی لیست آهنگ‌ها نشون نمی‌دن. "
    "کافیه از یه پلیر موزیک دیگه (غیررسمی) مثل «Omnia» استفاده کنی تا فایل رو ببینی. 🎵\n\n"
    "ایدی ربات: @" + (BOT_USERNAME or "نام_ربات")
)

db_lock = threading.Lock()
worker_threads = []
app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 1024 * 1024
_start_lock = threading.Lock()
_services_started = False
_webhook_configured = False


@contextmanager
def db():
    con = sqlite3.connect(DB_FILE, timeout=30)
    con.execute("PRAGMA busy_timeout=30000")
    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def init_db():
    with db() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("""CREATE TABLE IF NOT EXISTS users(
            user_id TEXT PRIMARY KEY, first_seen INTEGER, last_seen INTEGER, downloads INTEGER DEFAULT 0)""")
        c.execute("""CREATE TABLE IF NOT EXISTS jobs(
            job_id TEXT PRIMARY KEY, user_id TEXT, chat_id TEXT, url TEXT, formats TEXT,
            title TEXT, description TEXT DEFAULT '', created INTEGER, status TEXT DEFAULT 'ready',
            format_id TEXT, preview_message_id INTEGER, started INTEGER, finished INTEGER, error TEXT)""")
        job_cols = {r[1] for r in c.execute("PRAGMA table_info(jobs)").fetchall()}
        if "description" not in job_cols:
            c.execute("ALTER TABLE jobs ADD COLUMN description TEXT DEFAULT ''")
        for col, definition in (
            ("status", "TEXT DEFAULT 'ready'"), ("format_id", "TEXT"),
            ("preview_message_id", "INTEGER"), ("started", "INTEGER"),
            ("finished", "INTEGER"), ("error", "TEXT")
        ):
            if col not in job_cols:
                c.execute(f"ALTER TABLE jobs ADD COLUMN {col} {definition}")
        c.execute("""CREATE TABLE IF NOT EXISTS expiring(
            chat_id TEXT, message_id INTEGER, expires_at INTEGER, caption TEXT DEFAULT '',
            PRIMARY KEY(chat_id,message_id))""")
        cols = {r[1] for r in c.execute("PRAGMA table_info(expiring)").fetchall()}
        if "caption" not in cols:
            c.execute("ALTER TABLE expiring ADD COLUMN caption TEXT DEFAULT ''")
        if "countdown_message_id" not in cols:
            c.execute("ALTER TABLE expiring ADD COLUMN countdown_message_id INTEGER")
        c.execute("""CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT)""")
        c.execute("""CREATE TABLE IF NOT EXISTS logs(
            id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, user_id TEXT, event TEXT)""")
        c.execute("""CREATE TABLE IF NOT EXISTS task_queue(
            task_id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued', attempts INTEGER NOT NULL DEFAULT 0,
            created INTEGER NOT NULL, updated INTEGER NOT NULL, error TEXT)""")
        c.execute("CREATE INDEX IF NOT EXISTS idx_task_queue_status_created ON task_queue(status, created)")
        c.execute("""CREATE TABLE IF NOT EXISTS webhook_updates(
            update_id INTEGER PRIMARY KEY, processed_at INTEGER NOT NULL)""")
        # A previous process may have stopped while an update was in progress.
        c.execute("DELETE FROM webhook_updates WHERE processed_at=0")
        c.execute("""UPDATE task_queue SET status='queued', updated=?,
                     error='بازیابی پس از راه‌اندازی مجدد' WHERE status='processing'""",
                  (int(time.time()),))
        c.execute("UPDATE jobs SET status='queued' WHERE status='running'")


def api(method, data=None, files=None, get=False):
    if not BOT_TOKEN:
        raise RuntimeError("توکن ربات در متغیر محیطی BALE_BOT_TOKEN تنظیم نشده است.")
    url = f"{BASE}{BOT_TOKEN}/{method}"
    timeout = (API_CONNECT_TIMEOUT, API_READ_TIMEOUT if files else (60 if get else 120))
    # Uploads are not retried blindly: a timeout may happen after Bale accepted the file.
    attempts = 3 if get else 1
    last_error = None
    for attempt in range(attempts):
        try:
            if get:
                response = requests.get(url, params=data or {}, timeout=timeout)
            else:
                response = requests.post(url, data=data or {}, files=files, timeout=timeout)
            response.raise_for_status()
            result = response.json()
            if not result.get("ok"):
                raise RuntimeError(f"Bale API {method}: {result}")
            return result.get("result")
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_error = exc
            if attempt + 1 >= attempts:
                break
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"ارتباط با بله در {method} ناموفق شد: {last_error}")


def send_message(chat_id, text, markup=None):
    data = {"chat_id": chat_id, "text": text}
    if markup:
        data["reply_markup"] = json.dumps(markup, ensure_ascii=False)
    return api("sendMessage", data)


JOIN_REQUIRED_TEXT = (
    "سلام👋\n"
    "برای استفاده از این ربات باید در کانال های زیر عضو باشد👇\n\n"
    "@toktok_downloader\n"
    "@khabariran5"
)


def membership_keyboard():
    # Inline keyboard (شیشه‌ای) with channel links and a recheck callback.
    return {"inline_keyboard": [
        [{"text": "عضویت در کانال اول", "url": "https://ble.ir/toktok_downloader"}],
        [{"text": "عضویت در کانال دوم", "url": "https://ble.ir/khabariran5"}],
        [{"text": "تایید عضویت✅️", "callback_data": "check_membership"}],
    ]}


def is_member_of_required_channels(user_id):
    """Return True only when Bale confirms membership in both required channels."""
    for channel in REQUIRED_CHANNELS:
        result = api("getChatMember", {"chat_id": channel, "user_id": str(user_id)})
        status = (result or {}).get("status", "") if isinstance(result, dict) else ""
        if status not in ("member", "administrator", "creator", "owner"):
            return False
    return True


def require_membership(chat_id, user_id):
    try:
        if is_member_of_required_channels(user_id):
            return True
    except Exception as exc:
        # Fail closed: do not allow bot usage if channel membership cannot be verified.
        print("Membership check error:", str(exc)[:300])
    send_message(chat_id, JOIN_REQUIRED_TEXT, membership_keyboard())
    return False


def send_temporary_message(chat_id, text, seconds=8):
    """Send a short-lived status/error message and remove it after seconds."""
    result = send_message(chat_id, text)
    message_id = result.get("message_id") if isinstance(result, dict) else None
    if message_id:
        def _remove():
            delete_message(chat_id, message_id)
        timer = threading.Timer(seconds, _remove)
        timer.daemon = True
        timer.start()
    return result


def edit_message(chat_id, message_id, text, markup=None):
    data = {"chat_id": chat_id, "message_id": message_id, "text": text}
    if markup is not None:
        data["reply_markup"] = json.dumps(markup, ensure_ascii=False)
    return api("editMessageText", data)


def delete_message(chat_id, message_id):
    try:
        api("deleteMessage", {"chat_id": chat_id, "message_id": message_id})
    except Exception:
        pass


EXPIRY_NOTICE = (
    "⚠️ رسانه را در گالری یا پیام‌های ذخیره‌شده خودت ذخیره کن؛ "
    "این رسانه پس از ۶۰ ثانیه پاک می‌شود. ⚠️"
)


def media_caption(base_caption, remaining=DELETE_AFTER):
    base = (base_caption or "").strip()
    parts = [part for part in (base, EXPIRY_NOTICE,
                               f"⏳ زمان باقی‌مانده: {max(0, int(remaining))} ثانیه") if part]
    return "\n\n".join(parts)[:1000]


def track_expiry(chat_id, result, caption=""):
    if isinstance(result, dict) and result.get("message_id") is not None:
        media_mid = int(result["message_id"])
        expires_at = int(time.time()) + DELETE_AFTER
        with db() as c:
            c.execute("""INSERT OR REPLACE INTO expiring
                         (chat_id,message_id,expires_at,caption,countdown_message_id)
                         VALUES(?,?,?,?,NULL)""",
                      (str(chat_id), media_mid, expires_at, caption or ""))


def send_file(chat_id, path, kind="document", caption=None):
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(path)
    size_mb = path.stat().st_size / (1024 * 1024)
    if size_mb > MAX_UPLOAD_MB:
        raise RuntimeError(f"حجم فایل {size_mb:.1f} مگابایت است؛ سقف این نسخه {MAX_UPLOAD_MB} مگابایت است.")
    methods = {
        "photo": ("sendPhoto", "photo"), "video": ("sendVideo", "video"),
        "audio": ("sendAudio", "audio"), "document": ("sendDocument", "document")
    }
    method, field = methods.get(kind, methods["document"])
    base_caption = (caption or "").strip()
    full_caption = media_caption(base_caption, DELETE_AFTER)
    with path.open("rb") as f:
        result = api(method, {"chat_id": chat_id, "caption": full_caption[:1000]},
                     files={field: (path.name, f)})
    track_expiry(chat_id, result, base_caption)
    return result


def edit_caption(chat_id, message_id, caption):
    return api("editMessageCaption", {
        "chat_id": chat_id, "message_id": message_id, "caption": caption[:1000]
    })


def log_event(user_id, event):
    with db() as c:
        c.execute("INSERT INTO logs(at,user_id,event) VALUES(?,?,?)",
                  (int(time.time()), str(user_id), event))


def touch_user(user_id):
    now = int(time.time())
    with db() as c:
        c.execute("""INSERT INTO users(user_id,first_seen,last_seen)
                     VALUES(?,?,?) ON CONFLICT(user_id) DO UPDATE SET last_seen=excluded.last_seen""",
                  (str(user_id), now, now))


def pretty_size(n):
    if not n:
        return "نامشخص"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.1f} {unit}"
        n /= 1024
    return "نامشخص"


def valid_instagram_url(url):
    try:
        from urllib.parse import urlparse
        p = urlparse(url.strip())
        host = (p.hostname or "").lower()
        return p.scheme in ("http", "https") and (
            host == "instagram.com" or host.endswith(".instagram.com")
        )
    except Exception:
        return False


def ydl_opts(extra=None):
    opts = {
        "quiet": True, "no_warnings": True, "noplaylist": True,
        "ignoreerrors": False, "restrictfilenames": True,
        "socket_timeout": 25, "retries": 2, "fragment_retries": 2,
        "max_filesize": MAX_MEDIA_MB * 1024 * 1024,
        "outtmpl": str(DOWNLOAD_DIR / "%(title).80s_%(id)s.%(ext)s"),
    }
    if extra:
        opts.update(extra)
    return opts


def extract_info(url):
    if yt_dlp is None:
        raise RuntimeError("کتابخانه yt-dlp نصب نیست. در ترمینال Pydroid اجرا کن: pip install yt-dlp")
    with yt_dlp.YoutubeDL(ydl_opts({"skip_download": True})) as ydl:
        return ydl.extract_info(url, download=False)


def video_formats(info):
    found = {}
    for f in info.get("formats") or []:
        if f.get("vcodec") in (None, "none") or not f.get("height"):
            continue
        label = f"{f['height']}p"
        size = f.get("filesize") or f.get("filesize_approx")
        score = (f.get("acodec") == "none", f.get("tbr") or 0, size or 0)
        if label not in found or score > found[label][0]:
            found[label] = (score, str(f.get("format_id")), size, f.get("ext"))
    ordered = sorted(found.items(), key=lambda x: int(x[0][:-1]), reverse=True)
    return [{"label": k, "format_id": v[1], "size": v[2], "ext": v[3]}
            for k, v in ordered[:8]]


def format_duration(seconds):
    if not seconds:
        return "نامشخص"
    seconds = int(seconds)
    return f"{seconds//60}:{seconds%60:02d}"


def queue_message_text(ahead, kind="link"):
    kind_label = "لینک" if kind == "inspect" else "دانلود"
    return ("📥 شما در صف هستید\n\n"
            f"صف شما: {ahead + 1}\n"
            f"تا نوبت شما: {ahead} درخواست\n"
            f"نوع: {kind_label}")


def refresh_queue_messages():
    """Refresh visible queue positions using active jobs + earlier queued jobs."""
    try:
        with db() as c:
            active = c.execute("SELECT COUNT(*) FROM task_queue WHERE status='processing'").fetchone()[0]
            rows = c.execute("""SELECT task_id,kind,payload FROM task_queue
                               WHERE status='queued' ORDER BY created,rowid""").fetchall()
        for index, (task_id, kind, payload_text) in enumerate(rows):
            payload = json.loads(payload_text)
            message_id = payload.get("queue_message_id")
            chat_id = payload.get("chat_id")
            if not message_id or chat_id is None:
                continue
            ahead = int(active) + index
            new_text = queue_message_text(ahead, kind)
            if payload.get("queue_last_text") == new_text:
                continue
            try:
                edit_message(chat_id, message_id, new_text)
                payload["queue_last_text"] = new_text
                with db() as c:
                    c.execute("UPDATE task_queue SET payload=?,updated=? WHERE task_id=? AND status='queued'",
                              (json.dumps(payload, ensure_ascii=False), int(time.time()), task_id))
            except Exception as exc:
                # Queue tracking must never stop the actual worker.
                print("Queue message update error:", exc)
    except Exception as exc:
        print("Queue refresh error:", exc)


def enqueue_task(kind, payload):
    now = int(time.time())
    task_id = uuid.uuid4().hex
    with db() as c:
        c.execute("""INSERT INTO task_queue(task_id,kind,payload,status,created,updated)
                     VALUES(?,?,?,'queued',?,?)""",
                  (task_id, kind, json.dumps(payload, ensure_ascii=False), now, now))
    refresh_queue_messages()
    return task_id


def claim_task():
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        row = c.execute("""SELECT task_id,kind,payload FROM task_queue
                           WHERE status='queued' ORDER BY created,rowid LIMIT 1""").fetchone()
        if not row:
            c.commit()
            return None
        updated = c.execute("""UPDATE task_queue SET status='processing',
                               attempts=attempts+1, updated=?
                               WHERE task_id=? AND status='queued'""",
                            (int(time.time()), row[0])).rowcount
        c.commit()
        return row if updated else None


def finish_task(task_id, status='done', error=None):
    with db() as c:
        c.execute("""UPDATE task_queue SET status=?,updated=?,error=? WHERE task_id=?""",
                  (status, int(time.time()), str(error)[:500] if error else None, task_id))


def enqueue_download(chat_id, user_id, job_id, format_id, preview_message_id=None):
    now = int(time.time())
    queue_msg = send_message(chat_id, queue_message_text(0, "download"))
    queue_mid = queue_msg.get("message_id") if isinstance(queue_msg, dict) else None
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        row = c.execute("SELECT status FROM jobs WHERE job_id=? AND user_id=?",
                        (job_id, str(user_id))).fetchone()
        if not row:
            c.rollback()
            if queue_mid:
                delete_message(chat_id, queue_mid)
            send_temporary_message(chat_id, "این درخواست پیدا نشد؛ لینک را دوباره بفرست.")
            return
        if row[0] in ("queued", "running", "done"):
            c.rollback()
            if queue_mid:
                delete_message(chat_id, queue_mid)
            send_temporary_message(chat_id, "این درخواست قبلاً ثبت شده یا در حال پردازش است.")
            return
        task_id = uuid.uuid4().hex
        payload = {"chat_id": chat_id, "user_id": str(user_id), "job_id": job_id,
                   "format_id": str(format_id), "preview_message_id": preview_message_id,
                   "queue_message_id": queue_mid}
        c.execute("""UPDATE jobs SET status='queued',format_id=?,preview_message_id=?,
                     error=NULL,started=NULL,finished=NULL WHERE job_id=?""",
                  (str(format_id), preview_message_id, job_id))
        c.execute("""INSERT INTO task_queue(task_id,kind,payload,status,created,updated)
                     VALUES(?,'download',?,'queued',?,?)""",
                  (task_id, json.dumps(payload, ensure_ascii=False), now, now))
        c.commit()
    refresh_queue_messages()


def queue_worker():
    while True:
        try:
            task = claim_task()
        except Exception as exc:
            print("Queue claim error:", exc)
            time.sleep(2)
            continue
        if not task:
            refresh_queue_messages()
            time.sleep(1)
            continue
        task_id, kind, payload_text = task
        refresh_queue_messages()
        try:
            payload = json.loads(payload_text)
            if kind == "inspect":
                process_link(payload["chat_id"], payload["user_id"], payload["url"],
                             payload.get("queue_message_id"))
            elif kind == "download":
                if payload.get("queue_message_id"):
                    delete_message(payload["chat_id"], payload["queue_message_id"])
                with db() as c:
                    c.execute("UPDATE jobs SET status='running',started=?,error=NULL WHERE job_id=?",
                              (int(time.time()), payload["job_id"]))
                do_download(payload["chat_id"], payload["user_id"], payload["job_id"],
                            payload["format_id"], payload.get("preview_message_id"))
            else:
                raise RuntimeError("نوع وظیفه ناشناخته است.")
            finish_task(task_id, "done")
            refresh_queue_messages()
        except Exception as exc:
            finish_task(task_id, "failed", exc)
            try:
                failed_payload = json.loads(payload_text)
                if kind == "download" and failed_payload.get("job_id"):
                    with db() as c:
                        c.execute("UPDATE jobs SET status='failed',finished=?,error=? WHERE job_id=? AND status!='cancelled'",
                                  (int(time.time()), str(exc)[:500], failed_payload["job_id"]))
            except Exception:
                pass
            refresh_queue_messages()
            print("Queue task failed:", str(exc)[:500])


def handle_link(chat_id, user_id, url, source_message_id=None):
    if not valid_instagram_url(url):
        send_temporary_message(chat_id, "⚠️موقعیت مکانی شمارا پشتیبانی نمیکند⚠️")
        return
    # The queue notice is intentionally the first bot response to a valid link.
    queue_msg = send_message(chat_id, queue_message_text(0, "inspect"))
    queue_mid = queue_msg.get("message_id") if isinstance(queue_msg, dict) else None
    if source_message_id:
        delete_message(chat_id, source_message_id)
    enqueue_task("inspect", {
        "chat_id": chat_id, "user_id": str(user_id), "url": url,
        "queue_message_id": queue_mid
    })
    refresh_queue_messages()


def instagram_shortcode(url):
    match = re.search(r"/(?:p|reel|tv)/([A-Za-z0-9_-]+)", url or "")
    return match.group(1) if match else None


def extract_photo_post_info(url):
    """Fallback metadata reader for public Instagram photo/carousel posts."""
    if instaloader is None:
        raise RuntimeError(
            "این پست عکس/اسلاید است و برای پشتیبانی آن باید کتابخانه Instaloader نصب باشد. "
            "در ترمینال اجرا کن: pip install -U instaloader"
        )
    shortcode = instagram_shortcode(url)
    if not shortcode:
        raise RuntimeError("کد پست از لینک اینستاگرام قابل تشخیص نیست.")
    loader = instaloader.Instaloader(quiet=True, download_pictures=False,
                                     download_videos=False, save_metadata=False,
                                     compress_json=False)
    post = instaloader.Post.from_shortcode(loader.context, shortcode)
    nodes = list(post.get_sidecar_nodes()) if post.typename == "GraphSidecar" else [post]
    first_image = next((getattr(node, "display_url", None) for node in nodes
                        if not getattr(node, "is_video", False)), None)
    return {
        "title": (post.caption or "Instagram media").splitlines()[0][:120],
        "description": post.caption or "",
        "thumbnail": first_image or post.url,
        "duration": getattr(post, "video_duration", None),
        "formats": [], "filesize": None, "filesize_approx": None,
        "uploader": getattr(post, "owner_username", None),
        "_instaloader_fallback": True,
    }


def download_instagram_post(url, target_dir):
    """Download public post media (including carousel items) with Instaloader."""
    if instaloader is None:
        raise RuntimeError("برای دانلود عکس/اسلایدها اجرا کن: pip install -U instaloader")
    shortcode = instagram_shortcode(url)
    if not shortcode:
        raise RuntimeError("کد پست از لینک اینستاگرام قابل تشخیص نیست.")
    target_dir = Path(target_dir).resolve()
    target_dir.mkdir(parents=True, exist_ok=True)
    loader = instaloader.Instaloader(quiet=True, download_pictures=True,
                                     download_videos=True, download_video_thumbnails=False,
                                     save_metadata=False, compress_json=False)
    # Force Instaloader to write inside this job's own directory.
    # Using an explicit template avoids relying on its default profile folder.
    loader.dirname_pattern = str(target_dir / "{shortcode}")
    post = instaloader.Post.from_shortcode(loader.context, shortcode)
    loader.download_post(post, target=shortcode)


def process_link(chat_id, user_id, url, queue_message_id=None):
    if not valid_instagram_url(url):
        send_temporary_message(chat_id, "⚠️موقعیت مکانی شمارا پشتیبانی نمیکند⚠️")
        return
    checking_msg = None
    try:
        if queue_message_id:
            delete_message(chat_id, queue_message_id)
        checking_msg = send_message(chat_id, "⏳ در حال بررسی لینک…")
        try:
            info = extract_info(url)
        except Exception as extract_error:
            if "There is no video in this post" not in str(extract_error):
                raise
            info = extract_photo_post_info(url)
        title = info.get("title") or "Instagram media"
        thumb = info.get("thumbnail")
        duration = format_duration(info.get("duration"))
        formats = video_formats(info)
        is_video = bool(formats)
        uploader = info.get("channel") or info.get("uploader") or info.get("creator")
        description = (info.get("description") or "").strip()
        total_size = info.get("filesize") or info.get("filesize_approx")
        if not total_size and formats:
            sizes = [f["size"] for f in formats if f.get("size")]
            total_size = max(sizes) if sizes else None

        job_id = uuid.uuid4().hex[:20]
        with db() as c:
            c.execute("""INSERT INTO jobs(job_id,user_id,chat_id,url,formats,title,description,created,status)
                         VALUES(?,?,?,?,?,?,?,?,'ready')""",
                      (job_id, str(user_id), str(chat_id), url,
                       json.dumps(formats), title, description, int(time.time())))

        # Photo/carousel posts are preview-only: do not enqueue a download.
        # Video posts continue to show the quality-selection preview below.
        if not is_video:
            # Send only the first image as the requested preview.
            if checking_msg and checking_msg.get("message_id"):
                delete_message(chat_id, checking_msg["message_id"])
                checking_msg = None
            preview_result = None
            if thumb:
                try:
                    preview_result = api("sendPhoto", {
                        "chat_id": chat_id,
                        "photo": thumb,
                        "caption": f"🖼 پیش‌نمایش پست عکس/اسلایدی\n{title}\n😅👀"[:1000]
                    })
                    track_expiry(chat_id, preview_result,
                                 f"🖼 پیش‌نمایش پست عکس/اسلایدی\n{title}\n😅👀")
                except Exception as preview_error:
                    print("Photo preview error:", preview_error)
            with db() as c:
                c.execute("UPDATE jobs SET status='done',finished=? WHERE job_id=?",
                          (int(time.time()), job_id))
            log_event(user_id, "photo_carousel_preview_only")
            return

        media_label = "📹 ویدیو"
        lines = [f"{media_label}: {title}", f"⏱ مدت: {duration}",
                 f"📦 حجم فایل: {pretty_size(total_size)}"]
        if uploader:
            lines.append(f"📺 کانال/سازنده: {uploader}")
        if description:
            lines.append("📝 توضیحات:\n" + description[:600])
        lines.append("\nکیفیت واقعی موجود را انتخاب کن:")
        preview_caption = "\n".join(lines)

        buttons = []
        if is_video:
            for f in formats:
                label = f["label"] + (f" · {pretty_size(f['size'])}" if f.get("size") else "")
                buttons.append([{"text": label[:60],
                                 "callback_data": f"dl|{job_id}|{f['format_id']}"}])
            buttons.append([{"text": "بهترین کیفیت موجود",
                             "callback_data": f"dl|{job_id}|best"}])
            buttons.append([{"text": "✖️ لغو دانلود",
                             "callback_data": f"cancel|{job_id}"}])
        
        if checking_msg and checking_msg.get("message_id"):
            delete_message(chat_id, checking_msg["message_id"])
            checking_msg = None

        markup = {"inline_keyboard": buttons}
        if thumb:
            try:
                api("sendPhoto", {"chat_id": chat_id, "photo": thumb,
                                  "caption": preview_caption[:1000],
                                  "reply_markup": json.dumps(markup, ensure_ascii=False)})
            except Exception:
                send_message(chat_id, preview_caption, markup)
        else:
            send_message(chat_id, preview_caption, markup)
        log_event(user_id, "link_checked")
    except Exception as e:
        if checking_msg and checking_msg.get("message_id"):
            delete_message(chat_id, checking_msg["message_id"])
        send_temporary_message(chat_id, "⚠️موقعیت مکانی شمارا پشتیبانی نمیکند⚠️")
        log_event(user_id, "extract_error")
        raise


def progress_text(status):
    if status.get("status") == "downloading":
        total = status.get("total_bytes") or status.get("total_bytes_estimate") or 0
        done = status.get("downloaded_bytes") or 0
        speed = status.get("speed") or 0
        remain = max(0, total - done) if total else 0
        return (f"⬇️ دانلود در حال انجام\n"
                f"دریافت‌شده: {pretty_size(done)}\n"
                f"حجم کامل: {pretty_size(total)}\n"
                f"باقی‌مانده: {pretty_size(remain)}\n"
                f"سرعت: {pretty_size(speed)}/s")
    return "⏳ در حال آماده‌سازی فایل…"


class DownloadCancelled(Exception):
    pass

def job_is_cancelled(job_id):
    with db() as c:
        row = c.execute("SELECT status FROM jobs WHERE job_id=?", (job_id,)).fetchone()
    return bool(row and row[0] == "cancelled")

def clean_job_files(job_dir):
    for item in Path(job_dir).rglob("*"):
        if item.is_file():
            try:
                item.unlink()
            except OSError:
                pass

def do_download(chat_id, user_id, job_id, format_id, preview_message_id=None):
    progress_msg = None
    upload_mid = None
    try:
        if preview_message_id:
            delete_message(chat_id, preview_message_id)
        with db() as c:
            row = c.execute("SELECT url,title,description,formats FROM jobs WHERE job_id=? AND user_id=?",
                            (job_id, str(user_id))).fetchone()
        if not row:
            send_temporary_message(chat_id, "این درخواست منقضی شده؛ لینک را دوباره بفرست.")
            return
        with db() as c:
            state = c.execute("SELECT status FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if state and state[0] == "cancelled":
            return
        url, title, description, formats_json = row
        saved_formats = json.loads(formats_json or "[]")
        DOWNLOAD_DIR.mkdir(exist_ok=True)
        job_dir = DOWNLOAD_DIR / str(job_id)
        job_dir.mkdir(parents=True, exist_ok=True)
        progress_msg = send_message(chat_id, "⏳ در حال آماده‌سازی دانلود…")
        progress_mid = progress_msg.get("message_id") if isinstance(progress_msg, dict) else None
        last_edit = [0]

        def hook(d):
            if job_is_cancelled(job_id):
                raise DownloadCancelled("لغو توسط کاربر")
            if progress_mid and time.time() - last_edit[0] >= 2:
                last_edit[0] = time.time()
                try:
                    edit_message(chat_id, progress_mid, progress_text(d))
                except Exception:
                    pass

        # Try up to four independent download strategies. A failed strategy is
        # cleaned before the next one so partial files are never sent.
        attempts = []
        if saved_formats:
            selected_fmt = ("bestvideo+bestaudio/best" if format_id == "best"
                            else f"{format_id}+bestaudio/best")
            attempts.extend([
                ("yt-dlp-selected", selected_fmt),
                ("yt-dlp-best", "bestvideo+bestaudio/best"),
                ("yt-dlp-single", "best"),
            ])
        else:
            attempts.extend([("instaloader-photos", None),
                             ("yt-dlp-best", "best"),
                             ("yt-dlp-generic", "bestvideo+bestaudio/best")])
        attempts.append(("instaloader-fallback", None))
        failures = []
        succeeded = False
        for method_name, fmt in attempts[:4]:
            if job_is_cancelled(job_id):
                raise DownloadCancelled("لغو توسط کاربر")
            clean_job_files(job_dir)
            try:
                if method_name.startswith("instaloader"):
                    download_instagram_post(url, job_dir)
                else:
                    if yt_dlp is None:
                        raise RuntimeError("yt-dlp is not installed")
                    opts = ydl_opts({
                        "format": fmt,
                        "progress_hooks": [hook],
                        "outtmpl": str(job_dir / "%(title).70s_%(id)s.%(ext)s"),
                        "merge_output_format": "mp4",
                        "noplaylist": True,
                        "http_headers": {
                            "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 Chrome/120.0 Mobile Safari/537.36",
                            "Accept-Language": "en-US,en;q=0.9",
                        },
                    })
                    with yt_dlp.YoutubeDL(opts) as ydl:
                        ydl.download([url])
                candidates = [p for p in job_dir.rglob("*") if p.is_file()
                              and p.suffix.lower() not in {".part", ".ytdl", ".json", ".description", ".vtt", ".srt", ".txt"}
                              and p.stat().st_size > 0]
                if candidates:
                    succeeded = True
                    break
                raise RuntimeError("empty output")
            except DownloadCancelled:
                raise
            except Exception as attempt_error:
                failures.append(f"{method_name}: {attempt_error}")
                print("Download strategy failed:", method_name, attempt_error)
        if not succeeded:
            raise RuntimeError("all four download strategies failed: " + " | ".join(failures[-4:]))
        # Instaloader may create a nested shortcode directory and filesystem
        # timestamps are not reliable on Android; scan the whole job directory.
        ignored = {".part", ".ytdl", ".json", ".description", ".vtt", ".srt", ".txt"}
        created = [p for p in job_dir.rglob("*") if p.is_file()
                   and p.suffix.lower() not in ignored
                   and p.stat().st_size > 0]
        if not created:
            raise RuntimeError("فایل خروجی پیدا نشد.")
        created.sort(key=lambda p: p.stat().st_mtime)
        too_large = [p for p in created if p.stat().st_size > MAX_MEDIA_MB * 1024 * 1024]
        if too_large:
            largest = max(too_large, key=lambda p: p.stat().st_size)
            raise RuntimeError(f'حجم فایل {pretty_size(largest.stat().st_size)} است؛ بیشتر از سقف {MAX_MEDIA_MB} مگابایت است و ارسال نشد.')
        if progress_mid:
            delete_message(chat_id, progress_mid)
            progress_msg = None

        upload_msg = send_message(chat_id, "⬆️ دانلود کامل شد؛ در حال آپلود رسانه در بله…")
        upload_mid = upload_msg.get("message_id") if isinstance(upload_msg, dict) else None
        sent_any = False
        is_photo_post = not bool(saved_formats)
        video_caption = ("✅ دانلود کامل شد" if is_photo_post else
                         "\n\n".join(x for x in (title, description) if x).strip())
        for path in created:
            ext = path.suffix.lower()
            if ext in (".jpg", ".jpeg", ".png", ".webp"):
                send_file(chat_id, path, "photo", video_caption[:700])
                sent_any = True
            elif ext in (".mp4", ".mov", ".mkv", ".webm"):
                send_file(chat_id, path, "video", video_caption[:700])
                sent_any = True
                ffmpeg = shutil.which("ffmpeg")
                if ffmpeg:
                    audio_path = path.with_name(path.stem + "_audio.mp3")
                    try:
                        import subprocess
                        subprocess.run([ffmpeg, "-y", "-i", str(path), "-vn",
                                        "-b:a", "192k", str(audio_path)],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                       timeout=180, check=True)
                        send_file(chat_id, audio_path, "audio", AUDIO_CAPTION)
                        sent_any = True
                    except Exception:
                        send_temporary_message(chat_id, "⚠️ ویدیو ارسال شد، اما استخراج صوت انجام نشد؛ نصب FFmpeg را بررسی کن.")
            else:
                send_file(chat_id, path, "document", video_caption[:700])
                sent_any = True

        if upload_mid:
            delete_message(chat_id, upload_mid)
        if not sent_any:
            raise RuntimeError("دانلود انجام شد، اما هیچ رسانه‌ای برای ارسال پیدا نشد.")
        with db() as c:
            c.execute("UPDATE users SET downloads=downloads+1 WHERE user_id=?", (str(user_id),))
            c.execute("UPDATE jobs SET status='done',finished=?,error=NULL WHERE job_id=?",
                      (int(time.time()), job_id))
        log_event(user_id, "download_success")
    except Exception as e:
        if progress_msg and isinstance(progress_msg, dict) and progress_msg.get("message_id"):
            delete_message(chat_id, progress_msg["message_id"])
        if not isinstance(e, DownloadCancelled):
            send_temporary_message(chat_id, "⚠️موقعیت مکانی شمارا پشتیبانی نمیکند⚠️")
        log_event(user_id, "download_error")
        raise


def expiry_worker():
    while True:
        try:
            now = int(time.time())
            with db() as c:
                rows = c.execute("""SELECT chat_id,message_id,expires_at,caption
                                   FROM expiring""").fetchall()
            for chat_id, media_mid, expires_at, base_caption in rows:
                remaining = int(expires_at) - now
                if remaining <= 0:
                    delete_message(chat_id, media_mid)
                    with db() as c:
                        c.execute("DELETE FROM expiring WHERE chat_id=? AND message_id=?",
                                  (chat_id, media_mid))
                    continue
                try:
                    edit_caption(chat_id, media_mid, media_caption(base_caption, remaining))
                except Exception as exc:
                    print("Media countdown edit error:", exc)
        except Exception as exc:
            print("Expiry worker error:", exc)
        time.sleep(1)


def welcome_message(chat_id):
    # پیام خوش‌آمدگویی دائمی است و هیچ تایمر یا حذف خودکاری برای آن تعریف نشده.
    return send_message(
        chat_id,
        "سلام👋،\n"
        "برای دانلود پست و استوری فقط کافیه لینک اونو از اینستاگرام کپی کنی و اینجا بفرستی تا برات ارسال کنم🔥."
    )


def admin_panel(chat_id, user_id):
    with db() as c:
        users = c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        downloads = c.execute("SELECT COALESCE(SUM(downloads),0) FROM users").fetchone()[0]
        logs = c.execute("SELECT COUNT(*) FROM logs").fetchone()[0]
    send_message(chat_id, f"پنل آمار\n👥 کاربران: {users}\n📥 دانلودهای موفق: {downloads}\n🧾 رویدادها: {logs}")


def handle_update(upd):
    if "callback_query" in upd:
        q = upd["callback_query"]
        data = q.get("data", "")
        msg = q.get("message") or {}
        chat_id = (msg.get("chat") or {}).get("id")
        user_id = (q.get("from") or {}).get("id")
        if data == "check_membership" and chat_id is not None and user_id is not None:
            try:
                api("answerCallbackQuery", {"callback_query_id": q.get("id"), "text": "در حال بررسی عضویت…"})
            except Exception:
                pass
            try:
                member_ok = is_member_of_required_channels(user_id)
            except Exception as exc:
                print("Membership recheck error:", str(exc)[:300])
                member_ok = False
            if member_ok:
                # Remove the mandatory-membership prompt, then show the normal welcome screen.
                old_message_id = msg.get("message_id")
                if old_message_id is not None:
                    delete_message(chat_id, old_message_id)
                welcome_message(chat_id)
            else:
                send_message(chat_id, JOIN_REQUIRED_TEXT, membership_keyboard())
            return
        if chat_id is not None and user_id is not None and not require_membership(chat_id, user_id):
            try:
                api("answerCallbackQuery", {"callback_query_id": q.get("id"), "text": "ابتدا در کانال‌ها عضو شو."})
            except Exception:
                pass
            return
        try:
            api("answerCallbackQuery", {"callback_query_id": q.get("id"), "text": "درخواست دریافت شد"})
        except Exception:
            pass
        if data.startswith("dl|") and chat_id is not None:
            _, job_id, fmt = data.split("|", 2)
            preview_mid = msg.get("message_id")
            enqueue_download(chat_id, str(user_id), job_id, fmt, preview_mid)
        elif data.startswith("cancel|") and chat_id is not None:
            _, job_id = data.split("|", 1)
            with db() as c:
                row = c.execute("SELECT status FROM jobs WHERE job_id=? AND user_id=?",
                                (job_id, str(user_id))).fetchone()
                if row and row[0] in ("ready", "queued", "running"):
                    c.execute("UPDATE jobs SET status='cancelled',finished=?,error=NULL WHERE job_id=?",
                              (int(time.time()), job_id))
                    c.execute("UPDATE task_queue SET status='cancelled',updated=? WHERE status='queued' AND payload LIKE ?",
                              (int(time.time()), f'%\"job_id\": \"{job_id}\"%'))
                    cancelled = True
                else:
                    cancelled = False
            if cancelled:
                delete_message(chat_id, msg.get("message_id"))
                send_temporary_message(chat_id, "✖️ دانلود لغو شد.")
            else:
                try:
                    api("answerCallbackQuery", {"callback_query_id": q.get("id"), "text": "این دانلود قابل لغو نیست."})
                except Exception:
                    pass
        return

    msg = upd.get("message") or {}
    chat = msg.get("chat") or {}
    chat_id = chat.get("id")
    user = msg.get("from") or {}
    user_id = str(user.get("id", ""))
    text = (msg.get("text") or "").strip()
    if chat_id is None or not user_id:
        return
    if not require_membership(chat_id, user_id):
        return
    touch_user(user_id)

    if text.startswith("/start"):
        welcome_message(chat_id)
    elif text.startswith("/help"):
        send_message(chat_id, "راهنما: لینک یک محتوای عمومی اینستاگرام را همین‌جا بفرست. دانلود محتوای خصوصی پشتیبانی نمی‌شود.")
    elif text.startswith("/queue"):
        with db() as c:
            queued = c.execute("SELECT COUNT(*) FROM task_queue WHERE status='queued'").fetchone()[0]
            active = c.execute("SELECT COUNT(*) FROM task_queue WHERE status='processing'").fetchone()[0]
            failed = c.execute("SELECT COUNT(*) FROM task_queue WHERE status='failed'").fetchone()[0]
        send_message(chat_id, f"📊 وضعیت صف\nدر انتظار: {queued}\nدر حال پردازش: {active}\nناموفق: {failed}")
    elif text.startswith("/stats"):
        with db() as c:
            row = c.execute("SELECT downloads FROM users WHERE user_id=?", (user_id,)).fetchone()
        send_message(chat_id, f"تعداد دانلودهای موفق شما: {row[0] if row else 0}")
    elif text.startswith("/admin"):
        admins = {x.strip() for x in os.getenv("BALE_ADMIN_IDS", "").split(",") if x.strip()}
        if user_id in admins:
            admin_panel(chat_id, user_id)
        else:
            send_message(chat_id, "این فرمان فقط برای مدیر ربات فعال است.")
    elif "instagram.com/" in text:
        # Accept a URL pasted with surrounding text.
        match = re.search(r"https?://(?:www\.)?instagram\.com/[^\s]+", text)
        if match:
            handle_link(chat_id, user_id, match.group(0).rstrip(").,"), msg.get("message_id"))
        else:
            send_message(chat_id, "لینک اینستاگرام را کامل بفرست.")
    else:
        send_message(chat_id, "لینک اینستاگرام را بفرست تا بررسی کنم.")


def configure_webhook():
    """Register the HTTPS webhook using Bale's official setWebhook method."""
    global _webhook_configured
    if not BOT_TOKEN:
        raise RuntimeError("متغیر محیطی BALE_BOT_TOKEN تنظیم نشده است.")
    if not PUBLIC_BASE_URL:
        raise RuntimeError("آدرس عمومی سرویس مشخص نیست؛ BALE_PUBLIC_URL یا RENDER_EXTERNAL_URL لازم است.")
    if not PUBLIC_BASE_URL.startswith("https://"):
        raise RuntimeError("وب‌هوک بله به آدرس HTTPS نیاز دارد.")
    webhook_url = PUBLIC_BASE_URL + WEBHOOK_PATH
    api("setWebhook", {"url": webhook_url})
    info = api("getWebhookInfo") or {}
    if info.get("url") != webhook_url:
        raise RuntimeError("بله آدرس وب‌هوک ثبت‌شده را تأیید نکرد.")
    _webhook_configured = True
    print("Bale webhook configured and verified.")


def ensure_services_started():
    """Initialize SQLite/workers once per Gunicorn process and register webhook."""
    global _services_started
    with _start_lock:
        if not _services_started:
            if not BOT_TOKEN:
                raise RuntimeError("متغیر محیطی BALE_BOT_TOKEN تنظیم نشده است.")
            init_db()
            DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
            threading.Thread(target=expiry_worker, daemon=True, name="expiry-worker").start()
            for i in range(QUEUE_WORKERS):
                worker = threading.Thread(target=queue_worker, daemon=True, name=f"queue-worker-{i+1}")
                worker.start()
                worker_threads.append(worker)
            _services_started = True
        if not _webhook_configured:
            configure_webhook()


@app.get("/")
def index():
    return jsonify({"ok": True, "service": "InstaSave Bale", "mode": "webhook"})


@app.get("/healthz")
def healthz():
    try:
        ensure_services_started()
        return jsonify({"ok": True, "webhook": "configured"}), 200
    except Exception as exc:
        print("Health check/startup error:", str(exc)[:400])
        return jsonify({"ok": False, "error": "startup_not_ready"}), 503


@app.post(WEBHOOK_PATH)
def bale_webhook():
    # The random URL path acts as a shared secret because Bale's documented
    # setWebhook parameters currently specify the HTTPS URL only.
    try:
        ensure_services_started()
    except Exception as exc:
        print("Webhook startup error:", str(exc)[:400])
        return jsonify({"ok": False}), 503

    update = request.get_json(silent=True)
    if not isinstance(update, dict):
        return jsonify({"ok": False, "error": "invalid_json"}), 400

    update_id = update.get("update_id")
    if not isinstance(update_id, int):
        return jsonify({"ok": False, "error": "missing_update_id"}), 400

    # Bale documents update_id as the unique identifier for de-duplicating
    # webhook deliveries. Claim it transactionally before handling the update.
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        exists = c.execute("SELECT processed_at FROM webhook_updates WHERE update_id=?", (update_id,)).fetchone()
        if exists:
            if int(exists[0]) > 0:
                return jsonify({"ok": True, "duplicate": True}), 200
            return jsonify({"ok": False, "retry": True}), 503
        c.execute("INSERT INTO webhook_updates(update_id,processed_at) VALUES(?,0)", (update_id,))

    try:
        handle_update(update)
    except Exception as exc:
        with db() as c:
            c.execute("DELETE FROM webhook_updates WHERE update_id=?", (update_id,))
        print("Webhook update handling error:", str(exc)[:500])
        return jsonify({"ok": False}), 500

    with db() as c:
        c.execute("UPDATE webhook_updates SET processed_at=? WHERE update_id=?",
                  (int(time.time()), update_id))
    return jsonify({"ok": True}), 200


def main():
    """Local entry point; production on Render uses Gunicorn (main:app)."""
    ensure_services_started()
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)


if __name__ == "__main__":
    main()
