# Requires: pip install pyTelegramBotAPI yt-dlp requests
# System dependency: ffmpeg (optional for MP3 conversion; auto-installed in GitHub Actions workflow)
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from collections.abc import Callable
from urllib.parse import urlparse
import base64
import html
import json
import mimetypes
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import threading
import time
import uuid

import requests
import telebot
from telebot import types
import yt_dlp

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STARTED_AT = time.time()


def _load_dotenv(path: str) -> None:
    if not os.path.exists(path):
        return
    try:
        with open(path, encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v
    except OSError:
        pass


_load_dotenv(os.path.join(BASE_DIR, ".env"))

# ================= CONFIG =================
BOT_BRAND = (os.getenv("BOT_BRAND") or "Ayub All-In-One Downloader").strip()

# Apna BotFather token GitHub Secret (DL_BOT_TOKEN / BOT_TOKEN) me daalein ya yahan paste karein
BOT_TOKEN = (
    os.getenv("DL_BOT_TOKEN")
    or os.getenv("BOT_TOKEN")
    or "PASTE_YOUR_NEW_BOT_TOKEN_HERE"
).strip()
if not BOT_TOKEN or BOT_TOKEN == "PASTE_YOUR_NEW_BOT_TOKEN_HERE":
    raise RuntimeError("BOT_TOKEN set nahi hai! GitHub Secret ya code me apna BotFather token daalein.")

# Default Admin ID
DEFAULT_ADMIN_IDS: set[int] = {8470288692}
ENV_ADMIN_IDS: set[int] = set(DEFAULT_ADMIN_IDS)
for _raw_id in (os.getenv("ADMIN_IDS") or "").split(","):
    _raw_id = _raw_id.strip()
    if _raw_id.lstrip("-").isdigit():
        ENV_ADMIN_IDS.add(int(_raw_id))

try:
    RUN_MINUTES = int((os.getenv("RUN_MINUTES") or "0").strip())
except ValueError:
    RUN_MINUTES = 0

NOTIFY_ADMIN_ON_START = (os.getenv("NOTIFY_ADMIN_ON_START") or "1").strip() == "1"
SKIP_PENDING = (os.getenv("SKIP_PENDING") or "1").strip() == "1"

IST = timezone(timedelta(hours=5, minutes=30))
DB_PATH = os.path.join(BASE_DIR, "dl_bot.db")
COOKIES_FILE = os.path.join(BASE_DIR, "cookies.txt")
BUILD = "ayub-aio-bot v3.0"

# All-In-One Downloader API (NepCodex Cloudflare Worker)
DEFAULT_AIO_API_BASE = (
    os.getenv("AIO_API_URL")
    or "https://allinonedownloader.nepcodex3.workers.dev"
).strip().rstrip("/")
AIO_DOCS_URL = f"{DEFAULT_AIO_API_BASE}/docs"

# Public Cobalt fallback instances (plus optional COBALT_API_URL env / /setcobalt)
DEFAULT_COBALT_INSTANCES = [
    "https://api.cobalt.tools/",
    "https://cobalt-api.kwiatekmiki.com/",
    "https://cobalt-backend.canine.tools/",
]

# Optional: Restore cookies.txt from base64 GitHub Secret (COOKIES_B64)
_cookies_b64 = (os.getenv("COOKIES_B64") or "").strip()
if _cookies_b64 and not os.path.exists(COOKIES_FILE):
    try:
        with open(COOKIES_FILE, "wb") as _cf:
            _cf.write(base64.b64decode(_cookies_b64))
    except Exception as _ce:
        print(f"[cookies] Failed to decode COOKIES_B64: {_ce}")

DEFAULT_SETTINGS = {
    "bot_enabled": "1",        # Master ON/OFF switch
    "daily_limit": "20",       # Downloads per day (0 = unlimited)
    "cooldown_sec": "8",       # Anti-spam cooldown
    "max_size_mb": "48",       # Telegram Bot API upload limit is 50 MB
    "private_mode": "0",       # 1 = VIP + Admin only
    "allow_groups": "1",       # 0 = block groups
    "allow_audio": "1",        # 1 = MP3 audio conversion enabled
    "use_aio_api": "1",        # 1 = All-In-One Downloader API enabled
    "aio_priority": "1",       # 1 = AIO API first, 0 = yt-dlp first
    "aio_api_url": "",         # Optional custom All-In-One API base/endpoint URL
    "use_fallbacks": "1",      # 1 = yt-dlp + IG Embed + Cobalt fallbacks enabled
    "cobalt_api_url": "",      # Optional custom Cobalt URL
    "proxy_url": "",           # Optional HTTP/SOCKS5 proxy URL
    "force_sub_enabled": "0",
    "force_sub_channel": "",
}

# Bottom Persistent Keyboard Buttons
BTN_VIDEO_MODE = "🎬 Video Mode"
BTN_AUDIO_MODE = "🎵 MP3 Mode"
BTN_USAGE      = "📊 My Usage"
BTN_SITES      = "🌐 Supported Sites"
BTN_INFO       = "ℹ️ Bot Info"
BTN_HELP       = "📖 Help"
BTN_ADMIN      = "👑 Admin Panel"
BTN_POWER      = "⚡ Bot ON/OFF"

# Pending URL cache for inline format picker (token -> (url, user_id, ts))
URL_CACHE: dict[str, tuple[str, int, float]] = {}
URL_CACHE_LOCK = threading.Lock()
ACTIVE_DOWNLOADS: set[int] = set()
ACTIVE_LOCK = threading.Lock()

# All-In-One API endpoint auto-discovery cache
AIO_CACHE_LOCK = threading.Lock()
AIO_DISCOVERY_CACHE: dict[str, object] = {
    "base": "",
    "discovered_at": 0.0,
    "endpoints": [],          # list of (method, path_template, param_name)
    "working": None,          # cached working (method, path_template, param_name)
}

URL_RE = re.compile(r"(https?://[^\s<>\"']+)", re.IGNORECASE)

PLATFORM_DOMAINS: dict[str, tuple[str, ...]] = {
    "YouTube": ("youtube.com", "youtu.be", "youtube-nocookie.com", "music.youtube.com"),
    "Instagram": ("instagram.com", "instagr.am"),
    "Facebook": ("facebook.com", "fb.watch", "fb.com", "m.facebook.com", "web.facebook.com"),
    "TikTok": ("tiktok.com", "vm.tiktok.com", "vt.tiktok.com", "douyin.com"),
    "Pinterest": ("pinterest.com", "pin.it", "pinterest.co.uk", "pinterest.in", "in.pinterest.com"),
    "TeraBox": (
        "terabox.com", "teraboxapp.com", "1024tera.com", "1024terabox.com",
        "teraboxlink.com", "terasharelink.com", "freeterabox.com", "4funbox.com",
        "mirrobox.com", "nephobox.com", "momerybox.com", "tibibox.com", "terabox.app",
    ),
    "X/Twitter": ("x.com", "twitter.com", "t.co", "fxtwitter.com", "vxtwitter.com"),
    "Reddit": ("reddit.com", "redd.it"),
    "Threads": ("threads.net", "threads.com"),
    "Snapchat": ("snapchat.com",),
    "Vimeo": ("vimeo.com",),
    "Dailymotion": ("dailymotion.com", "dai.ly"),
    "Twitch": ("twitch.tv", "clips.twitch.tv"),
    "SoundCloud": ("soundcloud.com",),
    "Spotify": ("spotify.com", "open.spotify.com"),
    "LinkedIn": ("linkedin.com",),
    "ShareChat": ("sharechat.com",),
    "Likee": ("likee.video",),
    "Bilibili": ("bilibili.com", "b23.tv"),
    "Bluesky": ("bsky.app",),
}

ALL_SUPPORTED_DOMAINS: tuple[str, ...] = tuple(
    d for doms in PLATFORM_DOMAINS.values() for d in doms
)

USER_AGENT_DESKTOP = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def today_ist() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d")


def now_ist_str() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")


def format_uptime() -> str:
    sec = int(time.time() - STARTED_AT)
    d, rem = divmod(sec, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    if d:
        return f"{d}d {h}h {m}m"
    if h:
        return f"{h}h {m}m {s}s"
    return f"{m}m {s}s"


def extract_url(text: str, entities=None) -> str | None:
    if entities:
        for ent in entities:
            ent_url = getattr(ent, "url", None)
            if ent_url and ent_url.lower().startswith(("http://", "https://")):
                return ent_url.strip()
    m = URL_RE.search(text or "")
    if not m:
        return None
    return m.group(1).rstrip(".,)!?;]}>\"'")


def _get_hostname(url: str) -> str:
    try:
        host = (urlparse(url).hostname or "").lower().strip()
        return host[4:] if host.startswith("www.") else host
    except Exception:
        return ""


def _host_matches(host: str, domain: str) -> bool:
    return host == domain or host.endswith("." + domain)


def _detect_platform(url: str) -> str:
    host = _get_hostname(url)
    if not host:
        return "Media"
    for platform, domains in PLATFORM_DOMAINS.items():
        if any(_host_matches(host, d) for d in domains):
            return platform
    return "Media"


def is_supported_url(url: str) -> bool:
    host = _get_hostname(url)
    if not host:
        return False
    return any(_host_matches(host, dom) for dom in ALL_SUPPORTED_DOMAINS)


def has_cookies() -> bool:
    return os.path.exists(COOKIES_FILE) and os.path.getsize(COOKIES_FILE) > 20


def has_ffmpeg() -> bool:
    return shutil.which("ffmpeg") is not None


def cache_url(url: str, uid: int) -> str:
    now = time.time()
    token = uuid.uuid4().hex[:10]
    with URL_CACHE_LOCK:
        expired = [k for k, v in URL_CACHE.items() if now - v[2] > 1800]
        for k in expired:
            URL_CACHE.pop(k, None)
        URL_CACHE[token] = (url, uid, now)
    return token


def get_cached_url(token: str) -> tuple[str, int] | None:
    with URL_CACHE_LOCK:
        item = URL_CACHE.get(token)
        if not item:
            return None
        if time.time() - item[2] > 1800:
            URL_CACHE.pop(token, None)
            return None
        return item[0], item[1]


# ================= SQLITE STORE =================
class Store:
    def __init__(self, path: str):
        self.lock = threading.Lock()
        self.cooldowns: dict[int, float] = {}
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=15)
        self.db.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        with self.lock:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA busy_timeout=5000")
            self.db.execute("CREATE TABLE IF NOT EXISTS admins(user_id INTEGER PRIMARY KEY, added_at TEXT)")
            self.db.execute("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT)")
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS users("
                "user_id INTEGER PRIMARY KEY, username TEXT DEFAULT '', first_name TEXT DEFAULT '', "
                "joined_at TEXT, last_seen TEXT, total_dls INTEGER DEFAULT 0, daily_dls INTEGER DEFAULT 0, "
                "daily_date TEXT DEFAULT '', total_mb REAL DEFAULT 0.0, pref_mode TEXT DEFAULT 'ask', "
                "is_banned INTEGER DEFAULT 0, ban_reason TEXT DEFAULT '', is_vip INTEGER DEFAULT 0, "
                "custom_limit INTEGER DEFAULT NULL)"
            )
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS logs("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, platform TEXT, "
                "mode TEXT, size_mb REAL, ts TEXT)"
            )
            for k, v in DEFAULT_SETTINGS.items():
                self.db.execute("INSERT OR IGNORE INTO settings(k, v) VALUES(?, ?)", (k, v))
            for aid in ENV_ADMIN_IDS:
                self.db.execute("INSERT OR IGNORE INTO admins(user_id, added_at) VALUES(?, ?)", (aid, now_ist_str()))
            self.db.commit()

    def close(self) -> None:
        with self.lock:
            try:
                self.db.commit()
                self.db.close()
            except Exception:
                pass

    def get_admins(self) -> set[int]:
        with self.lock:
            rows = self.db.execute("SELECT user_id FROM admins").fetchall()
        return ENV_ADMIN_IDS | {int(r["user_id"]) for r in rows}

    def is_admin(self, user_id: int) -> bool:
        return int(user_id) in self.get_admins()

    def add_admin(self, user_id: int) -> None:
        with self.lock:
            self.db.execute("INSERT OR IGNORE INTO admins(user_id, added_at) VALUES(?, ?)", (int(user_id), now_ist_str()))
            self.db.commit()

    def remove_admin(self, user_id: int) -> None:
        with self.lock:
            self.db.execute("DELETE FROM admins WHERE user_id=?", (int(user_id),))
            self.db.commit()

    def get_setting(self, key: str) -> str:
        with self.lock:
            r = self.db.execute("SELECT v FROM settings WHERE k=?", (key,)).fetchone()
        return r["v"] if r else DEFAULT_SETTINGS.get(key, "")

    def get_int(self, key: str) -> int:
        try:
            return int(self.get_setting(key))
        except (TypeError, ValueError):
            return int(DEFAULT_SETTINGS.get(key, "0"))

    def get_bool(self, key: str) -> bool:
        return self.get_setting(key) == "1"

    def set_setting(self, key: str, value: str) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO settings(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (key, str(value)),
            )
            self.db.commit()

    def toggle_setting(self, key: str) -> bool:
        nv = not self.get_bool(key)
        self.set_setting(key, "1" if nv else "0")
        return nv

    def touch_user(self, user_id: int, username: str = "", first_name: str = "") -> dict:
        now, today = now_ist_str(), today_ist()
        uname, fname = (username or "").strip(), (first_name or "").strip()
        with self.lock:
            r = self.db.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
            if not r:
                self.db.execute(
                    "INSERT INTO users(user_id, username, first_name, joined_at, last_seen, daily_date) "
                    "VALUES(?, ?, ?, ?, ?, ?)",
                    (user_id, uname, fname, now, now, today),
                )
            else:
                daily_dls = r["daily_dls"] if r["daily_date"] == today else 0
                new_uname = uname or r["username"]
                new_fname = fname or r["first_name"]
                self.db.execute(
                    "UPDATE users SET username=?, first_name=?, last_seen=?, daily_dls=?, daily_date=? WHERE user_id=?",
                    (new_uname, new_fname, now, daily_dls, today, user_id),
                )
            self.db.commit()
            row = self.db.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
        return dict(row)

    def get_user(self, user_id: int) -> dict | None:
        today = today_ist()
        with self.lock:
            r = self.db.execute("SELECT * FROM users WHERE user_id=?", (int(user_id),)).fetchone()
            if not r:
                return None
            d = dict(r)
            if d["daily_date"] != today:
                d["daily_dls"] = 0
        return d

    def set_pref_mode(self, user_id: int, mode: str) -> None:
        self.touch_user(user_id)
        with self.lock:
            self.db.execute("UPDATE users SET pref_mode=? WHERE user_id=?", (mode, int(user_id)))
            self.db.commit()

    def get_pref_mode(self, user_id: int) -> str:
        u = self.get_user(user_id)
        return (u.get("pref_mode") if u else "ask") or "ask"

    def effective_limit(self, user: dict) -> int:
        if user.get("is_vip"):
            return 0
        if user.get("custom_limit") is not None:
            return int(user["custom_limit"])
        return self.get_int("daily_limit")

    def check_access(self, user_id: int, chat_type: str, username: str = "", first_name: str = "") -> tuple[bool, str]:
        user = self.touch_user(user_id, username, first_name)
        if self.is_admin(user_id):
            return True, ""
        if not self.get_bool("bot_enabled"):
            return False, f"🔴 {BOT_BRAND} abhi OFF hai. Thodi der baad try karein."
        if user["is_banned"]:
            reason = f"\nReason: {user['ban_reason']}" if user.get("ban_reason") else ""
            return False, f"🚫 Aapko is bot se ban kiya gaya hai.{reason}"
        if chat_type != "private" and not self.get_bool("allow_groups"):
            return False, "🚫 Group chats me bot abhi OFF hai."
        if self.get_bool("private_mode") and not user["is_vip"]:
            return False, "🔒 Bot abhi Private mode me hai. Access ke liye admin se contact karein."

        cd = self.get_int("cooldown_sec")
        if cd > 0 and not user["is_vip"]:
            with self.lock:
                last_ts = self.cooldowns.get(user_id, 0.0)
            wait = cd - (time.time() - last_ts)
            if wait > 0.2:
                return False, f"⏳ {int(wait) + 1} second ruk kar agla link bhejein."

        limit = self.effective_limit(user)
        if limit > 0 and user["daily_dls"] >= limit:
            return False, f"⚠️ Aapki aaj ki download limit ({limit}/day) poori ho gayi hai. Kal IST 12:00 AM par reset hogi."
        return True, ""

    def record_download(self, user_id: int, platform: str, mode: str, size_mb: float) -> None:
        today, now = today_ist(), now_ist_str()
        with self.lock:
            self.cooldowns[user_id] = time.time()
            r = self.db.execute("SELECT daily_dls, daily_date FROM users WHERE user_id=?", (user_id,)).fetchone()
            daily = (r["daily_dls"] + 1) if (r and r["daily_date"] == today) else 1
            self.db.execute(
                "UPDATE users SET total_dls=total_dls+1, daily_dls=?, daily_date=?, "
                "total_mb=total_mb+?, last_seen=? WHERE user_id=?",
                (daily, today, max(0.0, float(size_mb)), now, user_id),
            )
            self.db.execute(
                "INSERT INTO logs(user_id, platform, mode, size_mb, ts) VALUES(?, ?, ?, ?, ?)",
                (user_id, platform[:32], mode[:16], round(max(0.0, float(size_mb)), 2), now),
            )
            self.db.commit()

    def set_ban(self, user_id: int, banned: bool, reason: str = "") -> None:
        self.touch_user(int(user_id))
        with self.lock:
            self.db.execute(
                "UPDATE users SET is_banned=?, ban_reason=? WHERE user_id=?",
                (1 if banned else 0, reason.strip() if banned else "", int(user_id)),
            )
            self.db.commit()

    def set_vip(self, user_id: int, vip: bool) -> None:
        self.touch_user(int(user_id))
        with self.lock:
            self.db.execute("UPDATE users SET is_vip=? WHERE user_id=?", (1 if vip else 0, int(user_id)))
            self.db.commit()

    def set_user_limit(self, user_id: int, limit: int | None) -> None:
        self.touch_user(int(user_id))
        with self.lock:
            self.db.execute("UPDATE users SET custom_limit=? WHERE user_id=?", (limit, int(user_id)))
            self.db.commit()

    def reset_user_daily(self, user_id: int) -> None:
        with self.lock:
            self.db.execute("UPDATE users SET daily_dls=0, daily_date=? WHERE user_id=?", (today_ist(), int(user_id)))
            self.db.commit()

    def stats(self) -> dict:
        today = today_ist()
        with self.lock:
            return {
                "total_users": self.db.execute("SELECT COUNT(*) FROM users").fetchone()[0],
                "active_today": self.db.execute("SELECT COUNT(*) FROM users WHERE daily_date=? AND daily_dls>0", (today,)).fetchone()[0],
                "dls_today": self.db.execute("SELECT COALESCE(SUM(daily_dls), 0) FROM users WHERE daily_date=?", (today,)).fetchone()[0],
                "total_dls": self.db.execute("SELECT COALESCE(SUM(total_dls), 0) FROM users").fetchone()[0],
                "total_mb": round(self.db.execute("SELECT COALESCE(SUM(total_mb), 0) FROM users").fetchone()[0], 1),
                "banned": self.db.execute("SELECT COUNT(*) FROM users WHERE is_banned=1").fetchone()[0],
                "vips": self.db.execute("SELECT COUNT(*) FROM users WHERE is_vip=1").fetchone()[0],
            }

    def list_users(self, mode: str = "recent", limit: int = 15) -> list[dict]:
        today = today_ist()
        q = {
            "top": "SELECT * FROM users ORDER BY total_dls DESC LIMIT ?",
            "banned": "SELECT * FROM users WHERE is_banned=1 ORDER BY last_seen DESC LIMIT ?",
        }.get(mode, "SELECT * FROM users ORDER BY last_seen DESC LIMIT ?")
        with self.lock:
            rows = self.db.execute(q, (limit,)).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            if d["daily_date"] != today:
                d["daily_dls"] = 0
            out.append(d)
        return out

    def broadcast_targets(self) -> list[int]:
        with self.lock:
            rows = self.db.execute("SELECT user_id FROM users WHERE is_banned=0").fetchall()
        return [int(r["user_id"]) for r in rows]


store = Store(DB_PATH)


def get_proxy_url() -> str:
    return (store.get_setting("proxy_url") or os.getenv("PROXY_URL") or "").strip()


def _requests_proxies() -> dict | None:
    px = get_proxy_url()
    return {"http": px, "https": px} if px else None


def get_aio_api_base() -> str:
    custom = (store.get_setting("aio_api_url") or "").strip()
    return (custom or DEFAULT_AIO_API_BASE).rstrip("/")


def _reset_aio_cache() -> None:
    with AIO_CACHE_LOCK:
        AIO_DISCOVERY_CACHE["base"] = ""
        AIO_DISCOVERY_CACHE["discovered_at"] = 0.0
        AIO_DISCOVERY_CACHE["endpoints"] = []
        AIO_DISCOVERY_CACHE["working"] = None


# ================= MEDIA UTILITIES =================
class FileTooLargeError(RuntimeError):
    def __init__(self, size_mb: float, direct_url: str = "", title: str = "", thumb_url: str = "", platform: str = "Media", engine: str = ""):
        super().__init__(f"File size {size_mb:.1f} MB hai (Telegram limit se zyada).")
        self.size_mb = size_mb
        self.direct_url = direct_url
        self.title = title
        self.thumb_url = thumb_url
        self.platform = platform
        self.engine = engine


def _extract_yt_id(url: str) -> str | None:
    m = re.search(r"(?:v=|/shorts/|/embed/|youtu\.be/|/live/)([A-Za-z0-9_-]{11})", url)
    return m.group(1) if m else None


def _extract_ig_shortcode(url: str) -> tuple[str, str] | None:
    m = re.search(r"instagram\.com/(reel|reels|p|tv)/([A-Za-z0-9_-]+)", url, re.IGNORECASE)
    if not m:
        return None
    kind = "reel" if m.group(1).lower() in ("reel", "reels") else m.group(1).lower()
    return kind, m.group(2)


def _convert_to_mp3(src_path: str, tmp_dir: str) -> str:
    if src_path.lower().endswith(".mp3"):
        return src_path
    if not has_ffmpeg():
        # If ffmpeg is unavailable, keep original audio file if it's already audio
        if src_path.lower().endswith((".m4a", ".ogg", ".opus", ".wav", ".aac")):
            return src_path
        raise RuntimeError("FFmpeg installed nahi hai — MP3 convert nahi ho paya.")
    out_mp3 = os.path.join(tmp_dir, f"{uuid.uuid4().hex[:10]}.mp3")
    cmd = ["ffmpeg", "-y", "-i", src_path, "-vn", "-ab", "192k", out_mp3]
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)
    if proc.returncode != 0 or not os.path.exists(out_mp3):
        raise RuntimeError("FFmpeg audio conversion fail ho gaya.")
    try:
        os.remove(src_path)
    except OSError:
        pass
    return out_mp3


def _guess_media_kind_and_ext(content_type: str, media_url: str, fallback_ext: str = ".mp4") -> tuple[str, str]:
    ctype = (content_type or "").split(";")[0].strip().lower()
    path_low = urlparse(media_url).path.lower()

    if ctype.startswith("image/") or path_low.endswith((".jpg", ".jpeg", ".png", ".webp")):
        ext = ".jpg"
        if "png" in ctype or path_low.endswith(".png"):
            ext = ".png"
        elif "webp" in ctype or path_low.endswith(".webp"):
            ext = ".webp"
        return "photo", ext

    if ctype.startswith("audio/") or path_low.endswith((".mp3", ".m4a", ".aac", ".ogg", ".opus", ".wav")):
        ext = ".mp3" if ("mpeg" in ctype or path_low.endswith(".mp3")) else ".m4a"
        return "audio", ext

    if ctype.startswith("video/") or path_low.endswith((".mp4", ".mov", ".mkv", ".webm", ".m4v")):
        ext = ".mp4"
        if path_low.endswith(".webm") or "webm" in ctype:
            ext = ".webm"
        return "video", ext

    if ctype in ("application/pdf", "application/zip", "application/x-rar-compressed", "application/vnd.android.package-archive"):
        ext = mimetypes.guess_extension(ctype) or ".bin"
        return "document", ext

    if path_low.endswith((".pdf", ".zip", ".rar", ".apk", ".txt", ".docx", ".xlsx", ".7z")):
        ext = os.path.splitext(path_low)[1] or ".bin"
        return "document", ext

    if fallback_ext == ".mp3":
        return "audio", ".mp3"
    if fallback_ext in (".jpg", ".png", ".webp"):
        return "photo", fallback_ext
    return "video", fallback_ext


def _stream_to_file(
    media_url: str,
    tmp_dir: str,
    max_mb: int = 48,
    fallback_ext: str = ".mp4",
    headers: dict | None = None,
    meta: dict | None = None,
) -> tuple[str, float, str]:
    hdrs = {"User-Agent": USER_AGENT_DESKTOP}
    if headers:
        hdrs.update(headers)
    limit_mb = max(5, min(int(max_mb or 48), 49))
    max_bytes = int(limit_mb * 1024 * 1024)
    total = 0

    with requests.get(media_url, headers=hdrs, proxies=_requests_proxies(), stream=True, timeout=(20, 120), allow_redirects=True) as r:
        r.raise_for_status()
        ctype = (r.headers.get("content-type") or "").lower()
        if "text/html" in ctype or "application/json" in ctype:
            raise RuntimeError("Direct media ke bajay HTML/JSON response mila.")

        cl_hdr = r.headers.get("content-length")
        if cl_hdr and cl_hdr.isdigit():
            expected_bytes = int(cl_hdr)
            if expected_bytes > max_bytes:
                m = meta or {}
                raise FileTooLargeError(
                    expected_bytes / (1024 * 1024),
                    direct_url=r.url or media_url,
                    title=m.get("title", "Media"),
                    thumb_url=m.get("thumb_url", ""),
                    platform=m.get("platform", "Media"),
                    engine=m.get("engine", "AIO-API"),
                )

        media_kind, ext = _guess_media_kind_and_ext(ctype, r.url or media_url, fallback_ext)
        dest = os.path.join(tmp_dir, f"{uuid.uuid4().hex[:10]}{ext}")
        with open(dest, "wb") as f:
            for chunk in r.iter_content(chunk_size=65536):
                if not chunk:
                    continue
                total += len(chunk)
                if total > max_bytes:
                    f.close()
                    try:
                        os.remove(dest)
                    except OSError:
                        pass
                    m = meta or {}
                    raise FileTooLargeError(
                        total / (1024 * 1024),
                        direct_url=r.url or media_url,
                        title=m.get("title", "Media"),
                        thumb_url=m.get("thumb_url", ""),
                        platform=m.get("platform", "Media"),
                        engine=m.get("engine", "AIO-API"),
                    )
                f.write(chunk)

    if total < 1024:
        raise RuntimeError("Downloaded file empty/corrupt hai.")
    return dest, total / (1024 * 1024), media_kind


def _download_thumb_bytes(thumb_url: str) -> bytes | None:
    if not thumb_url:
        return None
    try:
        r = requests.get(
            thumb_url,
            headers={"User-Agent": USER_AGENT_DESKTOP},
            proxies=_requests_proxies(),
            timeout=15,
        )
        if r.status_code == 200 and len(r.content) > 500 and "text/html" not in (r.headers.get("content-type") or "").lower():
            return r.content
    except Exception:
        pass
    return None


# ================= ENGINE 1: ALL-IN-ONE DOWNLOADER API (NEPCODEX) =================
def _discover_aio_endpoints(base_url: str) -> list[tuple[str, str, str]]:
    """
    Auto-discovers endpoints from /openapi.json and /docs of the All-In-One Worker,
    combined with standard All-In-One downloader endpoint patterns.
    Returns list of (method, path_or_full_url, param_name).
    """
    now = time.time()
    with AIO_CACHE_LOCK:
        if (
            AIO_DISCOVERY_CACHE["base"] == base_url
            and (now - float(AIO_DISCOVERY_CACHE["discovered_at"])) < 3600
            and AIO_DISCOVERY_CACHE["endpoints"]
        ):
            eps = list(AIO_DISCOVERY_CACHE["endpoints"])
            working = AIO_DISCOVERY_CACHE["working"]
            if working and working in eps:
                eps.remove(working)
                eps.insert(0, working)
            elif working:
                eps.insert(0, working)
            return eps

    discovered: list[tuple[str, str, str]] = []
    proxies = _requests_proxies()
    hdrs = {"User-Agent": USER_AGENT_DESKTOP, "Accept": "application/json, text/html, */*"}

    # If user explicitly pasted a full endpoint with query string (e.g. https://.../api/download?url=)
    parsed_base = urlparse(base_url)
    if parsed_base.query and "=" in parsed_base.query:
        qparam = parsed_base.query.split("=", 1)[0].strip() or "url"
        clean_ep = f"{parsed_base.scheme}://{parsed_base.netloc}{parsed_base.path}"
        discovered.append(("GET", clean_ep, qparam))
        base_root = f"{parsed_base.scheme}://{parsed_base.netloc}"
    else:
        base_root = f"{parsed_base.scheme}://{parsed_base.netloc}" if parsed_base.scheme else base_url
        if parsed_base.path and parsed_base.path not in ("/", "/docs"):
            discovered.append(("GET", base_url, "url"))
            discovered.append(("POST", base_url, "url"))

    # 1) Try OpenAPI spec (/openapi.json, /docs/openapi.json, /swagger.json)
    for spec_path in ("/openapi.json", "/docs/openapi.json", "/swagger.json"):
        try:
            r = requests.get(base_root + spec_path, headers=hdrs, proxies=proxies, timeout=8)
            if r.status_code == 200 and "application/json" in (r.headers.get("content-type") or "").lower():
                spec = r.json()
                paths = spec.get("paths") or {}
                for path_str, methods in paths.items():
                    if not isinstance(methods, dict) or path_str in ("/docs", "/health", "/status", "/ping"):
                        continue
                    for m_name, m_obj in methods.items():
                        m_up = m_name.upper()
                        if m_up not in ("GET", "POST"):
                            continue
                        param_name = "url"
                        for p in (m_obj.get("parameters") or []):
                            if isinstance(p, dict) and p.get("name"):
                                if "url" in p["name"].lower() or "link" in p["name"].lower():
                                    param_name = p["name"]
                                    break
                        discovered.append((m_up, base_root + path_str, param_name))
                if discovered:
                    break
        except Exception:
            pass

    # 2) Parse /docs HTML for documented endpoint patterns like /api/download?url=... or /download?url=...
    try:
        r = requests.get(base_root + "/docs", headers=hdrs, proxies=proxies, timeout=8)
        if r.status_code == 200 and r.text:
            # Find paths like /api/download?url=, /download?url=, /api/aio?link=, etc.
            matches = re.findall(r"(/(?:api/)?(?:v\d+/)?[a-zA-Z0-9_/-]{1,40})\?(url|link|u)=", r.text, re.I)
            for p_str, p_key in matches:
                if any(bad in p_str.lower() for bad in ("docs", "static", "assets", "favicon")):
                    continue
                cand = ("GET", base_root + p_str, p_key)
                if cand not in discovered:
                    discovered.append(cand)
            # Also look for full worker URLs in docs examples
            full_matches = re.findall(
                re.escape(base_root) + r"(/[a-zA-Z0-9_/-]{0,40})\?(url|link|u)=",
                r.text,
                re.I,
            )
            for p_str, p_key in full_matches:
                cand = ("GET", base_root + (p_str or "/"), p_key)
                if cand not in discovered:
                    discovered.append(cand)
    except Exception:
        pass

    # 3) Standard fallback endpoints for Cloudflare Worker All-In-One Downloaders
    standard_endpoints = [
        ("GET", f"{base_root}/download", "url"),
        ("GET", f"{base_root}/api/download", "url"),
        ("GET", f"{base_root}/api/all", "url"),
        ("GET", f"{base_root}/all", "url"),
        ("GET", f"{base_root}/api", "url"),
        ("GET", f"{base_root}/", "url"),
        ("POST", f"{base_root}/download", "url"),
        ("POST", f"{base_root}/api/download", "url"),
        ("POST", f"{base_root}/api/all", "url"),
        ("POST", f"{base_root}/", "url"),
    ]
    for cand in standard_endpoints:
        if cand not in discovered:
            discovered.append(cand)

    with AIO_CACHE_LOCK:
        AIO_DISCOVERY_CACHE["base"] = base_url
        AIO_DISCOVERY_CACHE["discovered_at"] = now
        AIO_DISCOVERY_CACHE["endpoints"] = discovered
        working = AIO_DISCOVERY_CACHE["working"]
        if working and working in discovered:
            discovered.remove(working)
            discovered.insert(0, working)

    return discovered


def _parse_aio_response(data: object, source_url: str, platform: str) -> dict:
    """
    Recursively extracts title, thumbnail, duration, and all downloadable media candidates
    from virtually any All-In-One Downloader JSON schema (YouTube, Instagram, FB, TikTok,
    Pinterest, TeraBox, X, etc.).
    """
    title = ""
    thumb = ""
    duration = 0
    candidates: list[dict] = []
    seen_urls: set[str] = set()
    src_norm = (source_url or "").strip().rstrip("/")

    def _is_media_candidate_url(u: str) -> bool:
        if not isinstance(u, str):
            return False
        u = u.strip()
        if not u.startswith(("http://", "https://")):
            return False
        if u.rstrip("/") == src_norm:
            return False
        low = u.lower()
        if "/docs" in low and "workers.dev" in low:
            return False
        return True

    def _add_candidate(u: str, kind: str = "", quality: str = "", ext: str = "", has_audio: bool | None = None, size_mb: float = 0.0, label: str = ""):
        u = u.strip()
        if not _is_media_candidate_url(u) or u in seen_urls:
            return
        seen_urls.add(u)
        candidates.append({
            "url": u,
            "kind": (kind or "").lower(),
            "quality": str(quality or "").lower(),
            "ext": (ext or "").lower().lstrip("."),
            "has_audio": has_audio,
            "size_mb": float(size_mb or 0.0),
            "label": str(label or "").lower(),
        })

    def _parse_size_mb(val) -> float:
        if isinstance(val, (int, float)) and val > 0:
            # Bytes if large, else already MB
            return (val / (1024 * 1024)) if val > 10000 else float(val)
        if isinstance(val, str):
            m = re.search(r"([\d.]+)\s*(gb|mb|kb|b)", val, re.I)
            if m:
                num, unit = float(m.group(1)), m.group(2).lower()
                if unit == "gb":
                    return num * 1024
                if unit == "mb":
                    return num
                if unit == "kb":
                    return num / 1024
                return num / (1024 * 1024)
        return 0.0

    def _walk(obj, parent_key: str = ""):
        nonlocal title, thumb, duration
        if isinstance(obj, dict):
            # Extract metadata
            if not title:
                for tk in ("title", "server_filename", "filename", "file_name", "name", "caption", "desc", "description"):
                    tv = obj.get(tk)
                    if isinstance(tv, str) and tv.strip() and not tv.strip().startswith("http"):
                        title = tv.strip()
                        break

            if not thumb:
                for imk in ("thumbnail", "thumb", "cover", "poster", "preview", "thumbnail_url", "thumb_url", "picture"):
                    iv = obj.get(imk)
                    if isinstance(iv, str) and _is_media_candidate_url(iv):
                        thumb = iv.strip()
                        break
                    if isinstance(iv, dict):
                        for sub_k in ("url3", "url2", "url1", "url", "icon"):
                            if isinstance(iv.get(sub_k), str) and _is_media_candidate_url(iv[sub_k]):
                                thumb = iv[sub_k].strip()
                                break
                if not thumb and isinstance(obj.get("thumbs"), dict):
                    for sub_k in ("url3", "url2", "url1", "icon"):
                        if isinstance(obj["thumbs"].get(sub_k), str) and _is_media_candidate_url(obj["thumbs"][sub_k]):
                            thumb = obj["thumbs"][sub_k].strip()
                            break

            if not duration:
                dv = obj.get("duration") or obj.get("lengthSeconds")
                if isinstance(dv, (int, float)) and dv > 0:
                    duration = int(dv)
                elif isinstance(dv, str) and dv.isdigit():
                    duration = int(dv)

            # Check if this dict itself is a media item (e.g. medias[], formats[], list[] for TeraBox)
            item_url = None
            item_label = parent_key
            for uk in ("fast_download_link", "direct_link", "dlink", "download_url", "downloadUrl", "video_url", "play", "hdplay", "wmplay", "audio_url", "link", "url", "src"):
                uv = obj.get(uk)
                if isinstance(uv, str) and _is_media_candidate_url(uv):
                    # Skip if this dict key is clearly just a thumbnail or original page url
                    if uk == "url" and parent_key in ("author", "channel", "user", "creator", "thumbnail", "thumbs"):
                        continue
                    item_url = uv
                    item_label = f"{parent_key} {uk} {obj.get('quality', '')} {obj.get('label', '')} {obj.get('resolution', '')} {obj.get('format', '')}"
                    break

            if item_url:
                item_kind = str(obj.get("type") or obj.get("media_type") or obj.get("mimeType") or "")
                item_ext = str(obj.get("extension") or obj.get("ext") or "")
                item_q = str(obj.get("quality") or obj.get("resolution") or obj.get("height") or "")
                has_aud = obj.get("audioAvailable")
                if has_aud is None and "videoAvailable" in obj and "audioAvailable" not in obj:
                    has_aud = True
                if "videoonly" in item_q.lower() or "video_only" in item_kind.lower():
                    has_aud = False
                sz = _parse_size_mb(obj.get("size") or obj.get("filesize") or obj.get("formattedSize"))
                _add_candidate(item_url, kind=item_kind, quality=item_q, ext=item_ext, has_audio=has_aud, size_mb=sz, label=item_label)

            # Also check direct shorthand keys inside this dict (hd, sd, mp3, video, audio, nowm, etc.)
            shorthand_map = [
                ("hd", "video", "hd", "mp4"),
                ("hd_url", "video", "hd", "mp4"),
                ("hdplay", "video", "hd nowm", "mp4"),
                ("nowm", "video", "hd nowm", "mp4"),
                ("no_watermark", "video", "hd nowm", "mp4"),
                ("play", "video", "hd nowm", "mp4"),
                ("sd", "video", "480p sd", "mp4"),
                ("sd_url", "video", "480p sd", "mp4"),
                ("wmplay", "video", "wm", "mp4"),
                ("video", "video", "hd", "mp4"),
                ("video_url", "video", "hd", "mp4"),
                ("audio", "audio", "audio", "mp3"),
                ("audio_url", "audio", "audio", "mp3"),
                ("music", "audio", "audio", "mp3"),
                ("mp3", "audio", "audio", "mp3"),
                ("image", "photo", "image", "jpg"),
                ("image_url", "photo", "image", "jpg"),
                ("dlink", "file", "hd", ""),
                ("direct_link", "file", "hd", ""),
                ("fast_download_link", "file", "hd", ""),
                ("download_url", "file", "hd", ""),
            ]
            for sk, skind, sq, sext in shorthand_map:
                sv = obj.get(sk)
                if isinstance(sv, str) and _is_media_candidate_url(sv):
                    _add_candidate(sv, kind=skind, quality=sq, ext=sext, label=f"{parent_key} {sk}")

            # Recurse into child dicts/lists
            skip_keys = {"author", "creator", "user", "channel", "thumbnails", "thumbs"}
            for k, v in obj.items():
                if k.lower() in skip_keys:
                    continue
                if isinstance(v, (dict, list)):
                    _walk(v, k.lower())

        elif isinstance(obj, list):
            for el in obj:
                if isinstance(el, str) and _is_media_candidate_url(el):
                    _add_candidate(el, label=parent_key)
                elif isinstance(el, (dict, list)):
                    _walk(el, parent_key)

    _walk(data)
    return {
        "title": (title or f"{platform} Media")[:120].replace("\n", " "),
        "thumb_url": thumb,
        "duration": duration,
        "candidates": candidates,
    }


def _select_aio_candidate(candidates: list[dict], mode: str, max_mb: int) -> dict | None:
    if not candidates:
        return None

    def _score(c: dict) -> float:
        score = 0.0
        kind = c["kind"]
        q = c["quality"]
        ext = c["ext"]
        lbl = c["label"]
        url_low = c["url"].lower()
        sz = c["size_mb"]

        is_audio = (
            "audio" in kind or ext in ("mp3", "m4a", "aac", "ogg", "opus", "wav")
            or any(k in lbl for k in ("audio", "mp3", "music"))
        )
        is_image = (
            "image" in kind or "photo" in kind or ext in ("jpg", "jpeg", "png", "webp")
            or url_low.endswith((".jpg", ".jpeg", ".png", ".webp"))
        )
        is_video = (
            "video" in kind or ext in ("mp4", "webm", "mov", "mkv")
            or any(k in lbl for k in ("video", "hd", "sd", "nowm", "play", "720", "1080", "480", "360"))
        )

        # Penalize obviously oversized items slightly if smaller option exists
        if sz > max_mb:
            score -= 25

        if mode == "audio":
            if is_audio:
                score += 100
                if ext == "mp3":
                    score += 20
            elif is_video:
                score += 30  # Can download video and extract mp3 via ffmpeg
            elif is_image:
                score -= 100
        elif mode == "video_fast":
            if is_video:
                score += 80
            if any(k in q or k in lbl for k in ("480", "360", "sd", "low", "fast")):
                score += 35
            elif "720" in q or "720" in lbl:
                score += 20
            elif "1080" in q or "hd" in q:
                score += 10
            if "nowm" in q or "no_watermark" in lbl or "nowm" in lbl:
                score += 25
            if "wm" in q and "nowm" not in q:
                score -= 15
            if c["has_audio"] is False:
                score -= 40
            if is_audio:
                score -= 60
        else:  # video_hd / default
            if is_video:
                score += 80
            elif not is_audio and not is_image:
                score += 50  # TeraBox generic file/dlink
            elif is_image:
                score += 40  # Pinterest image / IG photo post
            if any(k in q or k in lbl for k in ("1080", "hd", "full", "high", "fast_download")):
                score += 30
            elif "720" in q or "720" in lbl:
                score += 25
            elif any(k in q or k in lbl for k in ("480", "sd")):
                score += 10
            if "nowm" in q or "no_watermark" in lbl or "nowm" in lbl:
                score += 25
            if "wm" in q and "nowm" not in q:
                score -= 15
            if ext == "mp4":
                score += 15
            if c["has_audio"] is False:
                score -= 40
            if is_audio:
                score -= 60

        return score

    ranked = sorted(candidates, key=_score, reverse=True)
    return ranked[0]


def _query_aio_api(url: str, platform: str) -> tuple[dict, str]:
    """Queries the All-In-One Downloader API and returns (parsed_dict, used_endpoint)."""
    base = get_aio_api_base()
    endpoints = _discover_aio_endpoints(base)

    # Also add platform-specific endpoint candidates right after discovered ones
    plat_slug = {
        "YouTube": "youtube",
        "Instagram": "instagram",
        "Facebook": "facebook",
        "TikTok": "tiktok",
        "Pinterest": "pinterest",
        "TeraBox": "terabox",
        "X/Twitter": "twitter",
    }.get(platform)
    parsed_b = urlparse(base)
    base_root = f"{parsed_b.scheme}://{parsed_b.netloc}" if parsed_b.scheme else base
    if plat_slug:
        for p_cand in (
            ("GET", f"{base_root}/api/{plat_slug}", "url"),
            ("GET", f"{base_root}/{plat_slug}", "url"),
        ):
            if p_cand not in endpoints:
                endpoints.append(p_cand)

    proxies = _requests_proxies()
    hdrs = {
        "Accept": "application/json",
        "User-Agent": USER_AGENT_DESKTOP,
    }

    last_err = None
    for method, ep_url, param_name in endpoints:
        try:
            if method == "POST":
                r = requests.post(ep_url, json={param_name: url}, headers=hdrs, proxies=proxies, timeout=25)
            else:
                r = requests.get(ep_url, params={param_name: url}, headers=hdrs, proxies=proxies, timeout=25)

            if r.status_code in (404, 405):
                continue
            if r.status_code >= 400:
                last_err = RuntimeError(f"AIO HTTP {r.status_code} ({ep_url})")
                continue

            ctype = (r.headers.get("content-type") or "").lower()
            if "json" not in ctype:
                # Some workers don't set application/json header properly; try json() anyway
                try:
                    payload = r.json()
                except Exception:
                    continue
            else:
                payload = r.json()

            if isinstance(payload, dict) and payload.get("error") and not payload.get("data") and not payload.get("medias") and not payload.get("result"):
                last_err = RuntimeError(f"AIO error: {str(payload.get('error'))[:120]}")
                continue

            parsed = _parse_aio_response(payload, url, platform)
            if parsed["candidates"] or parsed["thumb_url"]:
                with AIO_CACHE_LOCK:
                    AIO_DISCOVERY_CACHE["working"] = (method, ep_url, param_name)
                return parsed, f"{method} {ep_url}"
            last_err = RuntimeError(f"AIO response me media link nahi mila ({ep_url})")
        except Exception as e:
            last_err = e
            continue

    raise last_err or RuntimeError("All-In-One Downloader API se response nahi mila.")


def _try_aio_api(url: str, mode: str, max_mb: int, tmp_dir: str, platform: str) -> dict:
    parsed, used_ep = _query_aio_api(url, platform)

    if mode == "thumb":
        if not parsed["thumb_url"]:
            raise RuntimeError("AIO API response me thumbnail nahi mila.")
        return {
            "file_path": None,
            "tmp_dir": None,
            "thumb_url": parsed["thumb_url"],
            "title": parsed["title"],
            "duration": parsed["duration"],
            "width": 0,
            "height": 0,
            "size_mb": 0.1,
            "platform": platform,
            "media_kind": "photo",
            "engine": "All-In-One API",
        }

    chosen = _select_aio_candidate(parsed["candidates"], mode, max_mb)
    if not chosen:
        raise RuntimeError("AIO API me download link nahi mila.")

    # Try top 3 ranked candidates in case first CDN URL expires/blocks
    ranked = [chosen] + [c for c in parsed["candidates"] if c is not chosen][:2]
    last_err = None
    for cand in ranked:
        sub_dir = tempfile.mkdtemp(dir=tmp_dir, prefix="aio_")
        try:
            fallback_ext = f".{cand['ext']}" if cand["ext"] else (".mp3" if mode == "audio" else ".mp4")
            meta = {
                "title": parsed["title"],
                "thumb_url": parsed["thumb_url"],
                "platform": platform,
                "engine": "All-In-One API",
            }
            fpath, size_mb, media_kind = _stream_to_file(
                cand["url"],
                sub_dir,
                max_mb=max_mb,
                fallback_ext=fallback_ext,
                meta=meta,
            )
            if mode == "audio":
                if media_kind == "photo":
                    raise RuntimeError("Yeh image post hai, audio extract nahi ho sakta.")
                fpath = _convert_to_mp3(fpath, sub_dir)
                size_mb = os.path.getsize(fpath) / (1024 * 1024)
                media_kind = "audio"

            return {
                "file_path": fpath,
                "tmp_dir": tmp_dir,
                "thumb_url": parsed["thumb_url"],
                "title": parsed["title"],
                "duration": parsed["duration"],
                "width": 0,
                "height": 0,
                "size_mb": size_mb,
                "platform": platform,
                "media_kind": media_kind,
                "engine": "All-In-One API",
                "direct_url": cand["url"],
            }
        except FileTooLargeError:
            raise
        except Exception as e:
            last_err = e
            shutil.rmtree(sub_dir, ignore_errors=True)
            continue

    raise last_err or RuntimeError(f"AIO media stream download failed ({used_ep}).")


# ================= ENGINE 2: yt-dlp (TV / Android_VR Spoofing) =================
def _try_ytdlp(url: str, mode: str, max_mb: int, tmp_dir: str, platform: str) -> dict:
    if platform == "TeraBox":
        raise RuntimeError("yt-dlp TeraBox support nahi karta (All-In-One API use hota hai).")

    limit_mb = max(5, min(int(max_mb or 48), 49))
    max_bytes = limit_mb * 1024 * 1024
    proxy = get_proxy_url()
    client_profiles = [
        ["tv", "android_vr", "mweb", "ios"],
        ["android_vr", "tv_simply", "web_embedded"],
    ]

    last_err = None
    for idx, clients in enumerate(client_profiles):
        sub_dir = tempfile.mkdtemp(dir=tmp_dir, prefix=f"yt{idx}_")
        opts = {
            "quiet": True,
            "no_warnings": True,
            "noplaylist": True,
            "geo_bypass": True,
            "retries": 2,
            "fragment_retries": 2,
            "socket_timeout": 25,
            "extractor_args": {"youtube": {"player_client": clients}},
            "http_headers": {"User-Agent": USER_AGENT_DESKTOP},
        }
        if has_cookies():
            opts["cookiefile"] = COOKIES_FILE
        if proxy:
            opts["proxy"] = proxy

        if mode == "thumb":
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = ydl.extract_info(url, download=False)
                thumb = info.get("thumbnail") or ""
                if not thumb and info.get("thumbnails"):
                    thumb = info["thumbnails"][-1].get("url", "")
                if not thumb:
                    raise RuntimeError("Thumbnail URL nahi mila.")
                return {
                    "file_path": None,
                    "tmp_dir": None,
                    "thumb_url": thumb,
                    "title": (info.get("title") or "Thumbnail")[:120],
                    "duration": int(info.get("duration") or 0),
                    "width": 0,
                    "height": 0,
                    "size_mb": 0.1,
                    "platform": platform,
                    "media_kind": "photo",
                    "engine": "yt-dlp",
                }
            except Exception as e:
                last_err = e
                shutil.rmtree(sub_dir, ignore_errors=True)
                continue

        opts["outtmpl"] = os.path.join(sub_dir, "%(id).35s.%(ext)s")
        if mode == "audio":
            opts["format"] = "bestaudio[ext=m4a]/bestaudio/best"
            if has_ffmpeg():
                opts["postprocessors"] = [{
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                }]
        elif mode == "video_fast":
            opts["format"] = (
                f"bestvideo[height<=480][ext=mp4]+bestaudio[ext=m4a]/"
                f"best[height<=480][ext=mp4]/"
                f"best[filesize<{max_bytes}]/best"
            )
            if has_ffmpeg():
                opts["merge_output_format"] = "mp4"
        else:
            opts["format"] = (
                f"bestvideo[height<=1080][filesize_approx<{max_bytes}][ext=mp4]+bestaudio[ext=m4a]/"
                f"bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
                f"best[height<=1080][ext=mp4]/"
                f"best[filesize<{max_bytes}]/best"
            )
            if has_ffmpeg():
                opts["merge_output_format"] = "mp4"

        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(url, download=True)

            files = [
                os.path.join(sub_dir, f)
                for f in os.listdir(sub_dir)
                if os.path.isfile(os.path.join(sub_dir, f)) and not f.endswith((".part", ".ytdl", ".temp"))
            ]
            if not files:
                raise RuntimeError("Media file generate nahi hui.")
            files.sort(key=lambda p: os.path.getsize(p), reverse=True)
            fpath = files[0]
            size_mb = os.path.getsize(fpath) / (1024 * 1024)
            if size_mb > limit_mb + 0.5:
                direct_u = info.get("url") or ""
                raise FileTooLargeError(
                    size_mb,
                    direct_url=direct_u,
                    title=(info.get("title") or "Media")[:120],
                    thumb_url=info.get("thumbnail") or "",
                    platform=platform,
                    engine=f"yt-dlp:{clients[0]}",
                )

            media_kind = "audio" if mode == "audio" else "video"
            if fpath.lower().endswith((".jpg", ".jpeg", ".png", ".webp")):
                media_kind = "photo"

            return {
                "file_path": fpath,
                "tmp_dir": tmp_dir,
                "thumb_url": info.get("thumbnail") or "",
                "title": (info.get("title") or info.get("description") or "Media")[:120].replace("\n", " "),
                "duration": int(info.get("duration") or 0),
                "width": int(info.get("width") or 0),
                "height": int(info.get("height") or 0),
                "size_mb": size_mb,
                "platform": platform,
                "media_kind": media_kind,
                "engine": f"yt-dlp:{clients[0]}",
            }
        except FileTooLargeError:
            raise
        except Exception as e:
            last_err = e
            shutil.rmtree(sub_dir, ignore_errors=True)
            continue

    raise last_err or RuntimeError("yt-dlp download failed.")


# ================= ENGINE 3: INSTAGRAM EMBED & MIRROR BYPASS =================
def _try_instagram_embed_mirror(url: str, mode: str, max_mb: int, tmp_dir: str) -> dict:
    parsed = _extract_ig_shortcode(url)
    if not parsed:
        raise RuntimeError("Instagram shortcode parse nahi hua.")
    kind, code = parsed
    proxies = _requests_proxies()

    candidates = [
        (f"https://www.instagram.com/{kind}/{code}/embed/captioned/", "IG-Embed"),
        (f"https://www.instagram.com/p/{code}/embed/", "IG-Embed"),
        (f"https://d.ddinstagram.com/{kind}/{code}/", "DDInstagram"),
        (f"https://d.kkinstagram.com/{kind}/{code}/", "KKInstagram"),
    ]
    hdrs = {
        "User-Agent": (
            "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) "
            "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,video/mp4,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }

    last_err = None
    for page_url, eng_name in candidates:
        sub_dir = tempfile.mkdtemp(dir=tmp_dir, prefix="ig_")
        try:
            r = requests.get(page_url, headers=hdrs, proxies=proxies, timeout=20, allow_redirects=True)
            ctype = (r.headers.get("content-type") or "").lower()

            if "video/" in ctype or "image/" in ctype:
                if mode == "thumb":
                    if "image/" in ctype:
                        return {
                            "file_path": None,
                            "tmp_dir": None,
                            "thumb_url": r.url,
                            "title": f"Instagram ({code})",
                            "duration": 0,
                            "width": 0,
                            "height": 0,
                            "size_mb": 0.1,
                            "platform": "Instagram",
                            "media_kind": "photo",
                            "engine": eng_name,
                        }
                    raise RuntimeError("Direct video mila, thumbnail nahi.")
                fpath, size_mb, mkind = _stream_to_file(r.url, sub_dir, max_mb=max_mb, fallback_ext=".mp4", headers=hdrs)
                if mode == "audio":
                    fpath = _convert_to_mp3(fpath, sub_dir)
                    size_mb = os.path.getsize(fpath) / (1024 * 1024)
                    mkind = "audio"
                return {
                    "file_path": fpath,
                    "tmp_dir": tmp_dir,
                    "thumb_url": "",
                    "title": f"Instagram ({code})",
                    "duration": 0,
                    "width": 0,
                    "height": 0,
                    "size_mb": size_mb,
                    "platform": "Instagram",
                    "media_kind": mkind,
                    "engine": eng_name,
                }

            body = r.text
            if mode == "thumb":
                tm = (
                    re.search(r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)["\']', body, re.I)
                    or re.search(r'"display_url"\s*:\s*"([^"]+)"', body)
                )
                if tm:
                    turl = html.unescape(tm.group(1)).replace("\\u0026", "&").replace("\\/", "/")
                    return {
                        "file_path": None,
                        "tmp_dir": None,
                        "thumb_url": turl,
                        "title": f"Instagram ({code})",
                        "duration": 0,
                        "width": 0,
                        "height": 0,
                        "size_mb": 0.1,
                        "platform": "Instagram",
                        "media_kind": "photo",
                        "engine": eng_name,
                    }
                shutil.rmtree(sub_dir, ignore_errors=True)
                continue

            vm = (
                re.search(r'"video_url"\s*:\s*"([^"]+)"', body)
                or re.search(r'<meta[^>]+property=["\']og:video(?::secure_url)?["\'][^>]+content=["\']([^"\']+)["\']', body, re.I)
                or re.search(r'<video[^>]+src=["\']([^"\']+)["\']', body, re.I)
            )
            if not vm:
                shutil.rmtree(sub_dir, ignore_errors=True)
                continue

            video_url = html.unescape(vm.group(1)).replace("\\u0026", "&").replace("\\/", "/")
            if video_url.startswith("//"):
                video_url = "https:" + video_url

            fpath, size_mb, mkind = _stream_to_file(
                video_url, sub_dir, max_mb=max_mb, fallback_ext=".mp4", headers={"Referer": "https://www.instagram.com/"}
            )
            if mode == "audio":
                fpath = _convert_to_mp3(fpath, sub_dir)
                size_mb = os.path.getsize(fpath) / (1024 * 1024)
                mkind = "audio"

            return {
                "file_path": fpath,
                "tmp_dir": tmp_dir,
                "thumb_url": "",
                "title": f"Instagram Reel ({code})",
                "duration": 0,
                "width": 0,
                "height": 0,
                "size_mb": size_mb,
                "platform": "Instagram",
                "media_kind": mkind,
                "engine": eng_name,
            }
        except FileTooLargeError:
            raise
        except Exception as e:
            last_err = e
            shutil.rmtree(sub_dir, ignore_errors=True)
            continue

    raise last_err or RuntimeError("Instagram embed/mirror se video nahi mil paya.")


# ================= ENGINE 4: COBALT API FALLBACK =================
def _cobalt_endpoints() -> list[str]:
    custom = (store.get_setting("cobalt_api_url") or os.getenv("COBALT_API_URL") or "").strip()
    urls: list[str] = []
    if custom:
        urls.append(custom if custom.endswith("/") else custom + "/")
    for u in DEFAULT_COBALT_INSTANCES:
        if u not in urls:
            urls.append(u)
    return urls


def _try_cobalt_api(url: str, mode: str, max_mb: int, tmp_dir: str, platform: str) -> dict:
    if mode == "thumb" and platform == "YouTube":
        vid = _extract_yt_id(url)
        if vid:
            for q in ("maxresdefault.jpg", "hqdefault.jpg"):
                turl = f"https://i.ytimg.com/vi/{vid}/{q}"
                try:
                    hr = requests.head(turl, timeout=10)
                    if hr.status_code == 200:
                        return {
                            "file_path": None,
                            "tmp_dir": None,
                            "thumb_url": turl,
                            "title": f"YouTube ({vid})",
                            "duration": 0,
                            "width": 0,
                            "height": 0,
                            "size_mb": 0.1,
                            "platform": "YouTube",
                            "media_kind": "photo",
                            "engine": "YT-Thumb",
                        }
                except Exception:
                    pass

    if mode == "thumb" or platform == "TeraBox":
        raise RuntimeError("Cobalt fallback is mode/platform ko support nahi karta.")

    proxies = _requests_proxies()
    payload = {
        "url": url,
        "videoQuality": "480" if mode == "video_fast" else "720",
        "audioFormat": "mp3",
        "audioBitrate": "128",
        "downloadMode": "audio" if mode == "audio" else "auto",
        "filenameStyle": "basic",
    }
    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": USER_AGENT_DESKTOP,
    }

    last_err = None
    for endpoint in _cobalt_endpoints():
        sub_dir = tempfile.mkdtemp(dir=tmp_dir, prefix="cb_")
        try:
            r = requests.post(endpoint, json=payload, headers=headers, proxies=proxies, timeout=25)
            if r.status_code >= 400:
                last_err = RuntimeError(f"Cobalt HTTP {r.status_code}")
                shutil.rmtree(sub_dir, ignore_errors=True)
                continue
            data = r.json()
            status = (data.get("status") or "").lower()
            dl_url = None
            title = (data.get("filename") or f"{platform} Media")[:100]

            if status in ("tunnel", "redirect", "stream"):
                dl_url = data.get("url")
            elif status == "picker":
                items = data.get("picker") or []
                if items and isinstance(items[0], dict):
                    dl_url = items[0].get("url")
            elif status == "error":
                err_code = (data.get("error") or {}).get("code") or "api_error"
                last_err = RuntimeError(f"Cobalt error: {err_code}")
                shutil.rmtree(sub_dir, ignore_errors=True)
                continue

            if not dl_url:
                shutil.rmtree(sub_dir, ignore_errors=True)
                continue

            ext = ".mp3" if mode == "audio" else ".mp4"
            fpath, size_mb, mkind = _stream_to_file(dl_url, sub_dir, max_mb=max_mb, fallback_ext=ext)
            if mode == "audio":
                fpath = _convert_to_mp3(fpath, sub_dir)
                size_mb = os.path.getsize(fpath) / (1024 * 1024)
                mkind = "audio"

            return {
                "file_path": fpath,
                "tmp_dir": tmp_dir,
                "thumb_url": "",
                "title": title,
                "duration": 0,
                "width": 0,
                "height": 0,
                "size_mb": size_mb,
                "platform": platform,
                "media_kind": mkind,
                "engine": "Cobalt-API",
            }
        except FileTooLargeError:
            raise
        except Exception as e:
            last_err = e
            shutil.rmtree(sub_dir, ignore_errors=True)
            continue

    raise last_err or RuntimeError("Cobalt fallback instances busy hain.")


def download_media(url: str, mode: str, max_mb: int) -> dict:
    """
    Hybrid Multi-Engine Pipeline:
      1. All-In-One Downloader API (YouTube, Instagram, Facebook, TikTok, Pinterest, TeraBox & more)
      2. yt-dlp with TV / Android_VR player_client spoofing (+ optional cookies/proxy)
      3. Instagram Embed & DDInstagram/KKInstagram mirror parser
      4. Cobalt API multi-instance fallback
    """
    tmp_dir = tempfile.mkdtemp(prefix="ayubdl_")
    platform = _detect_platform(url)
    use_aio = store.get_bool("use_aio_api")
    aio_first = store.get_bool("aio_priority") or platform in ("TeraBox", "TikTok", "Pinterest", "Facebook")
    use_fb = store.get_bool("use_fallbacks")

    pipeline: list[tuple[str, Callable]] = []
    if use_aio and aio_first:
        pipeline.append(("AIO-API", lambda: _try_aio_api(url, mode, max_mb, tmp_dir, platform)))
    if platform != "TeraBox":
        pipeline.append(("yt-dlp", lambda: _try_ytdlp(url, mode, max_mb, tmp_dir, platform)))
    if use_aio and not aio_first:
        pipeline.append(("AIO-API", lambda: _try_aio_api(url, mode, max_mb, tmp_dir, platform)))
    if use_fb and platform == "Instagram":
        pipeline.append(("IG-Embed", lambda: _try_instagram_embed_mirror(url, mode, max_mb, tmp_dir)))
    if use_fb and platform != "TeraBox":
        pipeline.append(("Cobalt", lambda: _try_cobalt_api(url, mode, max_mb, tmp_dir, platform)))

    errors: list[str] = []
    too_large_err: FileTooLargeError | None = None

    for eng_name, runner in pipeline:
        try:
            res = runner()
            if res.get("tmp_dir") is None:
                shutil.rmtree(tmp_dir, ignore_errors=True)
            return res
        except FileTooLargeError as fle:
            too_large_err = fle
            # For TeraBox or if user wants direct link, no point retrying smaller engines unless video_fast
            if platform == "TeraBox" or fle.direct_url:
                shutil.rmtree(tmp_dir, ignore_errors=True)
                raise fle
            errors.append(f"{eng_name}: {str(fle)[:120]}")
        except Exception as e:
            errors.append(f"{eng_name}: {str(e)[:140]}")

    shutil.rmtree(tmp_dir, ignore_errors=True)
    if too_large_err:
        raise too_large_err
    raise RuntimeError(" | ".join(errors) or "Koi bhi download engine enabled nahi hai.")


# ================= HEALTH SERVER (OPTIONAL RENDER) =================
class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        payload = json.dumps({
            "status": "ok",
            "brand": BOT_BRAND,
            "build": BUILD,
            "aio_api": get_aio_api_base(),
            "uptime": format_uptime(),
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format, *args):
        return


def start_health_server() -> None:
    port_str = (os.getenv("PORT") or "").strip()
    if not port_str or not port_str.isdigit():
        return
    server = HTTPServer(("0.0.0.0", int(port_str)), _HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


# ================= TELEGRAM BOT & KEYBOARDS =================
bot = telebot.TeleBot(BOT_TOKEN, threaded=True)
_SHUTDOWN_EVENT = threading.Event()


def _bottom_keyboard(uid: int) -> types.ReplyKeyboardMarkup:
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True, is_persistent=True)
    kb.row(types.KeyboardButton(BTN_VIDEO_MODE), types.KeyboardButton(BTN_AUDIO_MODE))
    kb.row(types.KeyboardButton(BTN_USAGE), types.KeyboardButton(BTN_SITES))
    kb.row(types.KeyboardButton(BTN_INFO), types.KeyboardButton(BTN_HELP))
    if store.is_admin(uid):
        kb.row(types.KeyboardButton(BTN_ADMIN), types.KeyboardButton(BTN_POWER))
    return kb


def _graceful_stop(reason: str = "Stopped by Admin") -> None:
    if _SHUTDOWN_EVENT.is_set():
        return
    _SHUTDOWN_EVENT.set()
    for aid in sorted(store.get_admins()):
        try:
            bot.send_message(
                aid,
                f"🛑 <b>{html.escape(BOT_BRAND)} Stopped</b>\n"
                f"• Reason: <code>{html.escape(reason)}</code>\n"
                f"• Uptime: <code>{format_uptime()}</code>",
                parse_mode="HTML",
            )
        except Exception:
            pass
    try:
        bot.stop_polling()
    except Exception:
        pass
    store.close()
    time.sleep(0.8)
    os._exit(0)


def _check_force_sub(msg) -> bool:
    if not msg.from_user or store.is_admin(msg.from_user.id):
        return True
    if not store.get_bool("force_sub_enabled"):
        return True
    ch = store.get_setting("force_sub_channel").strip()
    if not ch:
        return True
    try:
        member = bot.get_chat_member(ch, msg.from_user.id)
        if member.status in ("member", "administrator", "creator"):
            return True
    except Exception:
        return True

    kb = types.InlineKeyboardMarkup()
    if ch.startswith("@"):
        kb.add(types.InlineKeyboardButton("📢 Join Channel", url=f"https://t.me/{ch[1:]}"))
    kb.add(types.InlineKeyboardButton("✅ Joined, Check Again", callback_data="usr:checksub"))
    bot.reply_to(
        msg,
        f"🔒 {html.escape(BOT_BRAND)} use karne ke liye pehle <b>{html.escape(ch)}</b> join karein.",
        parse_mode="HTML",
        reply_markup=kb,
    )
    return False


def _user_label(u: dict) -> str:
    name = html.escape(u.get("first_name") or "User")
    uname = f" (@{html.escape(u['username'])})" if u.get("username") else ""
    badges = "".join([
        "👑" if store.is_admin(u["user_id"]) else "",
        "⭐" if u.get("is_vip") else "",
        "🚫" if u.get("is_banned") else "",
    ])
    return f"{name}{uname}" + (f" {badges}" if badges else "")


def _supported_sites_text() -> str:
    return (
        "<b>🚀 ALL-IN-ONE DOWNLOADER — Supported Platforms</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "📹 <b>YouTube</b> — Shorts &amp; Videos (HD / 480p / MP3)\n"
        "📷 <b>Instagram</b> — Reels, Posts &amp; Photos\n"
        "📖 <b>Facebook</b> — Reels &amp; Watch Videos\n"
        "🎵 <b>TikTok</b> — HD Videos (No Watermark)\n"
        "📌 <b>Pinterest</b> — Videos &amp; Image Pins\n"
        "☁️ <b>TeraBox</b> — Direct Video/File (+ Fast Link for &gt;48 MB)\n"
        "🌍 <b>More:</b> X/Twitter, Reddit, Threads, Snapchat, Vimeo, Dailymotion, Twitch, SoundCloud &amp; many more!\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "<i>Bas kisi bhi public post/video ka link paste kar dein!</i>"
    )


def _start_text(uid: int) -> str:
    u = store.get_user(uid) or {"daily_dls": 0, "total_dls": 0, "is_vip": 0, "custom_limit": None, "pref_mode": "ask"}
    is_adm = store.is_admin(uid)
    lim_s = "Unlimited 👑" if is_adm else ("Unlimited ⭐" if store.effective_limit(u) == 0 else f"{store.effective_limit(u)}/day")
    mode_map = {"ask": "🎛️ Ask Every Time", "video_hd": "🎬 Auto HD Video", "audio": "🎵 Auto MP3 Audio"}
    cur_mode = mode_map.get(u.get("pref_mode") or "ask", "🎛️ Ask Every Time")

    return (
        f"<b>🚀 Welcome to {html.escape(BOT_BRAND)}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "🔥 <b>One Powerful All-In-One Downloader!</b>\n"
        "📹 YouTube · 📷 Instagram · 📖 Facebook\n"
        "🎵 TikTok · 📌 Pinterest · ☁️ TeraBox &amp; 🌍 Many More!\n\n"
        "Link bhejein aur bina watermark ke seedha HD Video, Photo, File ya MP3 Audio paayein.\n\n"
        f"• <b>Bot Status:</b> {'🟢 ONLINE' if store.get_bool('bot_enabled') else '🔴 OFF'}\n"
        f"• <b>Your Mode:</b> <code>{cur_mode}</code>\n"
        f"• <b>Today Downloads:</b> <code>{u['daily_dls']}</code> / {lim_s}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "👇 Link paste karein ya neeche ke buttons use karein!"
    )


# ================= ADMIN PANEL VIEWS =================
def _admin_home_view() -> tuple[str, types.InlineKeyboardMarkup]:
    st = store.stats()
    bot_on = store.get_bool("bot_enabled")
    dl = store.get_int("daily_limit")
    cd = store.get_int("cooldown_sec")
    fsub = store.get_setting("force_sub_channel") if store.get_bool("force_sub_enabled") else "OFF"
    timer_s = f"{RUN_MINUTES} min" if RUN_MINUTES > 0 else "No limit"
    aio_s = "ON ✅" if store.get_bool("use_aio_api") else "OFF"
    fb_s = "ON ✅" if store.get_bool("use_fallbacks") else "OFF"

    text = (
        f"<b>👑 {html.escape(BOT_BRAND)} — Admin Panel</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"<b>⚡ Master Power:</b> {'🟢 BOT IS ON' if bot_on else '🔴 BOT IS OFF'}\n"
        f"<b>⏱️ Uptime:</b> <code>{format_uptime()}</code> (Timer: <code>{timer_s}</code>)\n\n"
        "<b>📊 Live Stats</b>\n"
        f"• Users: <b>{st['total_users']}</b> | VIP: <b>{st['vips']}</b> | Banned: <b>{st['banned']}</b>\n"
        f"• Active Today: <b>{st['active_today']}</b> | Downloads Today: <b>{st['dls_today']}</b>\n"
        f"• Total Downloads: <b>{st['total_dls']}</b> (<b>{st['total_mb']} MB</b>)\n\n"
        "<b>🛡️ Controls</b>\n"
        f"• Limit: <code>{'∞' if dl == 0 else f'{dl}/day'}</code> | Cooldown: <code>{cd}s</code> | Max: <code>{store.get_int('max_size_mb')} MB</code>\n"
        f"• All-In-One API: <code>{aio_s}</code> | Fallbacks: <code>{fb_s}</code>\n"
        f"• Force-Sub: <code>{html.escape(fsub or 'OFF')}</code>\n"
        "━━━━━━━━━━━━━━━━━━"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(types.InlineKeyboardButton(
        "🟢 Bot: ON  (Tap to OFF)" if bot_on else "🔴 Bot: OFF  (Tap to ON)",
        callback_data="adm:togglebot",
    ))
    kb.add(
        types.InlineKeyboardButton("👥 Recent Users", callback_data="adm:users:recent"),
        types.InlineKeyboardButton("🏆 Top Downloaders", callback_data="adm:users:top"),
    )
    kb.add(
        types.InlineKeyboardButton("⚙️ ON/OFF & Limits", callback_data="adm:settings"),
        types.InlineKeyboardButton("🚀 Engines & AIO API", callback_data="adm:bypass"),
    )
    kb.add(
        types.InlineKeyboardButton("🚫 Banned List", callback_data="adm:users:banned"),
        types.InlineKeyboardButton("📖 Commands", callback_data="adm:help"),
    )
    kb.add(types.InlineKeyboardButton("🔄 Refresh", callback_data="adm:home"))
    kb.add(types.InlineKeyboardButton("🛑 Stop GitHub Workflow Now", callback_data="adm:stopask"))
    return text, kb


def _admin_settings_view() -> tuple[str, types.InlineKeyboardMarkup]:
    dl, cd, sz = store.get_int("daily_limit"), store.get_int("cooldown_sec"), store.get_int("max_size_mb")
    text = (
        "<b>⚙️ ON/OFF Switches & Limits</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"• Daily Limit: <b>{'Unlimited' if dl == 0 else f'{dl}/day'}</b>\n"
        f"• Cooldown: <b>{cd}s</b> | Max Size: <b>{sz} MB</b>\n"
        f"• Force-Sub: <code>{html.escape(store.get_setting('force_sub_channel') or 'Not set')}</code>\n\n"
        "Commands: <code>/setlimit 25</code> · <code>/setcooldown 5</code> · <code>/setforcesub @ch</code>"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton(f"⚡ Bot: {'ON 🟢' if store.get_bool('bot_enabled') else 'OFF 🔴'}", callback_data="adm:tog:bot_enabled"),
        types.InlineKeyboardButton(f"🔒 Private: {'ON' if store.get_bool('private_mode') else 'OFF'}", callback_data="adm:tog:private_mode"),
    )
    kb.add(
        types.InlineKeyboardButton(f"🎵 MP3 Audio: {'ON' if store.get_bool('allow_audio') else 'OFF'}", callback_data="adm:tog:allow_audio"),
        types.InlineKeyboardButton(f"👥 Groups: {'ON' if store.get_bool('allow_groups') else 'OFF'}", callback_data="adm:tog:allow_groups"),
    )
    kb.add(types.InlineKeyboardButton(f"📢 Force-Sub: {'ON' if store.get_bool('force_sub_enabled') else 'OFF'}", callback_data="adm:tog:force_sub_enabled"))
    kb.add(
        types.InlineKeyboardButton("Lim 10", callback_data="adm:set:daily_limit:10"),
        types.InlineKeyboardButton("Lim 25", callback_data="adm:set:daily_limit:25"),
        types.InlineKeyboardButton("Lim 50", callback_data="adm:set:daily_limit:50"),
        types.InlineKeyboardButton("Lim ∞", callback_data="adm:set:daily_limit:0"),
    )
    kb.add(
        types.InlineKeyboardButton("CD 0s", callback_data="adm:set:cooldown_sec:0"),
        types.InlineKeyboardButton("CD 5s", callback_data="adm:set:cooldown_sec:5"),
        types.InlineKeyboardButton("CD 15s", callback_data="adm:set:cooldown_sec:15"),
        types.InlineKeyboardButton("CD 30s", callback_data="adm:set:cooldown_sec:30"),
    )
    kb.add(
        types.InlineKeyboardButton("Max 20MB", callback_data="adm:set:max_size_mb:20"),
        types.InlineKeyboardButton("Max 35MB", callback_data="adm:set:max_size_mb:35"),
        types.InlineKeyboardButton("Max 48MB", callback_data="adm:set:max_size_mb:48"),
    )
    kb.add(types.InlineKeyboardButton("⬅️ Back", callback_data="adm:home"))
    return text, kb


def _admin_bypass_view() -> tuple[str, types.InlineKeyboardMarkup]:
    aio_on = store.get_bool("use_aio_api")
    aio_first = store.get_bool("aio_priority")
    fb_on = store.get_bool("use_fallbacks")
    aio_url = get_aio_api_base()
    custom_cb = store.get_setting("cobalt_api_url") or "Default Public Instances"
    px = get_proxy_url()
    px_s = (px[:22] + "...") if len(px) > 25 else (px or "None")
    ck_loaded = has_cookies()
    ck_kb = round(os.path.getsize(COOKIES_FILE) / 1024, 1) if ck_loaded else 0
    with AIO_CACHE_LOCK:
        wk = AIO_DISCOVERY_CACHE.get("working")
    wk_s = f"{wk[0]} {wk[1]}" if wk else "Auto-discover on 1st download"

    text = (
        "<b>🚀 Download Engines &amp; All-In-One API</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"• <b>1. All-In-One API:</b> <b>{'ON 🟢' if aio_on else 'OFF 🔴'}</b>\n"
        f"  URL: <code>{html.escape(aio_url)}</code>\n"
        f"  Endpoint: <code>{html.escape(wk_s)}</code>\n"
        f"• <b>Priority Order:</b> <code>{'AIO API First' if aio_first else 'yt-dlp First'}</code>\n"
        f"• <b>2. yt-dlp Spoof:</b> <code>TV + Android_VR + mWeb ✅</code>\n"
        f"• <b>3. Fallbacks (IG Embed + Cobalt):</b> <b>{'ON 🟢' if fb_on else 'OFF 🔴'}</b>\n"
        f"• <b>FFmpeg:</b> <code>{'Installed ✅' if has_ffmpeg() else 'Missing ⚠️'}</code>\n"
        f"• <b>Cobalt URL:</b> <code>{html.escape(custom_cb)}</code>\n"
        f"• <b>Proxy / WARP:</b> <code>{html.escape(px_s)}</code>\n"
        f"• <b>Cookies:</b> <code>{'Loaded (' + str(ck_kb) + ' KB)' if ck_loaded else 'None'}</code>\n\n"
        "Admin Commands:\n"
        "<code>/setaioapi &lt;url|default&gt;</code> · <code>/testaio &lt;media_url&gt;</code>\n"
        "<code>/setcobalt &lt;url|default&gt;</code> · <code>/setproxy &lt;url|off&gt;</code>"
    )
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton(
        f"🚀 All-In-One API: {'ON 🟢' if aio_on else 'OFF 🔴'}",
        callback_data="adm:togb:use_aio_api",
    ))
    kb.add(types.InlineKeyboardButton(
        f"⚡ Priority: {'AIO API First' if aio_first else 'yt-dlp First'} (Tap to Swap)",
        callback_data="adm:togb:aio_priority",
    ))
    kb.add(types.InlineKeyboardButton(
        f"🔄 Hybrid Fallbacks (IG Embed + Cobalt): {'ON 🟢' if fb_on else 'OFF 🔴'}",
        callback_data="adm:togb:use_fallbacks",
    ))
    kb.add(types.InlineKeyboardButton("♻️ Reset AIO Endpoint Cache", callback_data="adm:resetaio"))
    if ck_loaded:
        kb.add(types.InlineKeyboardButton("🗑️ Delete cookies.txt", callback_data="adm:delcookies"))
    kb.add(types.InlineKeyboardButton("⬅️ Back", callback_data="adm:home"))
    return text, kb


def _admin_users_view(mode: str) -> tuple[str, types.InlineKeyboardMarkup]:
    users = store.list_users(mode=mode, limit=15)
    titles = {"recent": "👥 Recent Users", "top": "🏆 Top Downloaders", "banned": "🚫 Banned Users"}
    lines = [f"<b>{titles.get(mode, 'Users')}</b>\n"]
    if not users:
        lines.append("<i>Koi user nahi mila.</i>")
    else:
        for idx, u in enumerate(users, 1):
            lim = store.effective_limit(u)
            lines.append(
                f"{idx}. {_user_label(u)}\n"
                f"   ID: <code>{u['user_id']}</code> · Today: <b>{u['daily_dls']}/{'∞' if lim == 0 else lim}</b> · Total: <b>{u['total_dls']}</b> ({round(u['total_mb'], 1)} MB)"
            )
    lines.append("\nManage: <code>/user &lt;user_id&gt;</code>")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("👥 Recent", callback_data="adm:users:recent"),
        types.InlineKeyboardButton("🏆 Top", callback_data="adm:users:top"),
        types.InlineKeyboardButton("🚫 Banned", callback_data="adm:users:banned"),
        types.InlineKeyboardButton("⬅️ Back", callback_data="adm:home"),
    )
    return "\n".join(lines), kb


def _user_profile_view(user_id: int) -> tuple[str, types.InlineKeyboardMarkup]:
    u = store.get_user(user_id)
    if not u:
        return f"User <code>{user_id}</code> nahi mila.", types.InlineKeyboardMarkup()
    lim = store.effective_limit(u)
    status = "🚫 BANNED" if u["is_banned"] else ("⭐ VIP" if u["is_vip"] else "✅ Active")
    text = (
        f"<b>👤 User Profile</b>\n"
        f"• Name: {_user_label(u)}\n"
        f"• ID: <code>{u['user_id']}</code>\n"
        f"• Status: <b>{status}</b>\n"
        f"• Today: <b>{u['daily_dls']}</b> / {'Unlimited' if lim == 0 else f'{lim}/day'}\n"
        f"• Total: <b>{u['total_dls']}</b> downloads (<b>{round(u['total_mb'], 1)} MB</b>)\n"
        f"• Joined: <code>{u['joined_at']}</code>\n"
        f"• Last Seen: <code>{u['last_seen']}</code>"
    )
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("✅ Unban" if u["is_banned"] else "🚫 Ban", callback_data=f"adm:u:{'unban' if u['is_banned'] else 'ban'}:{user_id}"),
        types.InlineKeyboardButton("Remove VIP" if u["is_vip"] else "⭐ Make VIP", callback_data=f"adm:u:{'unvip' if u['is_vip'] else 'vip'}:{user_id}"),
    )
    kb.add(types.InlineKeyboardButton("🔄 Reset Today Quota", callback_data=f"adm:u:resetq:{user_id}"))
    kb.add(types.InlineKeyboardButton("⬅️ Admin Panel", callback_data="adm:home"))
    return text, kb


def _admin_help_text() -> str:
    return (
        f"<b>📖 {html.escape(BOT_BRAND)} Admin Commands</b>\n\n"
        "• <code>/admin</code> — Admin Panel kholein\n"
        "• <code>/boton</code> / <code>/botoff</code> — Bot instant ON / OFF\n"
        "• <code>/stopbot</code> — GitHub Workflow band karein\n"
        "• <code>/setaioapi &lt;url|default&gt;</code> — Custom All-In-One API URL\n"
        "• <code>/testaio &lt;link&gt;</code> — All-In-One API live test karein\n"
        "• <code>/setcobalt &lt;url|default&gt;</code> — Custom Cobalt API URL\n"
        "• <code>/setproxy &lt;url|off&gt;</code> — Optional Proxy / WARP\n"
        "• <code>/user &lt;id&gt;</code> · <code>/ban &lt;id&gt;</code> · <code>/unban &lt;id&gt;</code>\n"
        "• <code>/vip &lt;id&gt;</code> / <code>/unvip &lt;id&gt;</code>\n"
        "• <code>/limit &lt;id&gt; &lt;num|0|default&gt;</code>\n"
        "• <code>/setlimit &lt;num&gt;</code> · <code>/setcooldown &lt;sec&gt;</code>\n"
        "• <code>/setforcesub &lt;@channel|off&gt;</code>\n"
        "• <code>/broadcast &lt;msg&gt;</code> (ya media par reply karke <code>/broadcast</code>)\n"
        "• <code>/addadmin &lt;id&gt;</code> / <code>/deladmin &lt;id&gt;</code>"
    )


def _require_admin(msg) -> bool:
    if msg.from_user and store.is_admin(msg.from_user.id):
        return True
    bot.reply_to(msg, "🚫 Yeh command sirf Admin ke liye hai.")
    return False


# ================= DOWNLOAD EXECUTION =================
def _send_photo_safe(chat_id: int, thumb_url: str, caption: str, reply_to_id: int | None, reply_markup=None) -> None:
    raw = _download_thumb_bytes(thumb_url)
    if raw:
        bot.send_photo(
            chat_id,
            raw,
            caption=caption,
            parse_mode="HTML",
            reply_to_message_id=reply_to_id,
            reply_markup=reply_markup,
        )
    else:
        bot.send_photo(
            chat_id,
            thumb_url,
            caption=caption,
            parse_mode="HTML",
            reply_to_message_id=reply_to_id,
            reply_markup=reply_markup,
        )


def _execute_download(
    chat_id: int,
    reply_to_id: int | None,
    uid: int,
    chat_type: str,
    uname: str,
    fname: str,
    url: str,
    mode: str,
) -> None:
    if mode == "audio" and not store.get_bool("allow_audio") and not store.is_admin(uid):
        bot.send_message(chat_id, "🚫 MP3 Audio download abhi OFF hai.", reply_to_message_id=reply_to_id)
        return

    allowed, block_msg = store.check_access(uid, chat_type, uname, fname)
    if not allowed:
        bot.send_message(chat_id, block_msg, reply_to_message_id=reply_to_id)
        return

    with ACTIVE_LOCK:
        if uid in ACTIVE_DOWNLOADS and not store.is_admin(uid):
            bot.send_message(
                chat_id,
                "⏳ Aapka ek download already chal raha hai, uske complete hone ka wait karein.",
                reply_to_message_id=reply_to_id,
            )
            return
        ACTIVE_DOWNLOADS.add(uid)

    label_map = {
        "video_hd": "🎬 HD Video / Media",
        "video_fast": "📱 480p Fast Video",
        "audio": "🎵 MP3 Audio",
        "thumb": "🖼️ Thumbnail",
    }
    status_msg = bot.send_message(
        chat_id,
        f"⏳ <b>{label_map.get(mode, 'Media')}</b> fetch &amp; download ho raha hai...",
        parse_mode="HTML",
        reply_to_message_id=reply_to_id,
    )

    tmp_dir = None
    try:
        try:
            bot.send_chat_action(chat_id, "upload_audio" if mode == "audio" else "upload_video")
        except Exception:
            pass

        res = download_media(url, mode, store.get_int("max_size_mb"))
        tmp_dir = res.get("tmp_dir")
        eng = res.get("engine") or "All-In-One API"
        mkind = res.get("media_kind") or ("photo" if mode == "thumb" else ("audio" if mode == "audio" else "video"))
        cap = (
            f"<b>{html.escape(res['title'])}</b>\n"
            f"<i>{html.escape(res['platform'])} · {res['size_mb']:.1f} MB · {html.escape(eng)} · {html.escape(BOT_BRAND)}</i>"
        )

        if mode == "thumb":
            _send_photo_safe(chat_id, res["thumb_url"], cap, reply_to_id)
        elif mkind == "photo":
            with open(res["file_path"], "rb") as pf:
                bot.send_photo(
                    chat_id, pf, caption=cap, parse_mode="HTML",
                    reply_to_message_id=reply_to_id, timeout=120,
                )
        elif mkind == "audio" or mode == "audio":
            with open(res["file_path"], "rb") as af:
                bot.send_audio(
                    chat_id, af, title=res["title"][:64], duration=res["duration"] or None,
                    caption=cap, parse_mode="HTML", reply_to_message_id=reply_to_id, timeout=180,
                )
        elif mkind == "document":
            with open(res["file_path"], "rb") as df:
                bot.send_document(
                    chat_id, df, caption=cap, parse_mode="HTML",
                    reply_to_message_id=reply_to_id, timeout=180,
                )
        else:
            with open(res["file_path"], "rb") as vf:
                bot.send_video(
                    chat_id, vf, duration=res["duration"] or None,
                    width=res["width"] or None, height=res["height"] or None,
                    supports_streaming=True, caption=cap, parse_mode="HTML",
                    reply_to_message_id=reply_to_id, timeout=180,
                )

        store.record_download(uid, res["platform"], mode, res["size_mb"])
        try:
            bot.delete_message(chat_id, status_msg.message_id)
        except Exception:
            pass

    except FileTooLargeError as fle:
        # Telegram Bot API cannot upload >50 MB, so give a fast direct download link button!
        kb = types.InlineKeyboardMarkup()
        if fle.direct_url and fle.direct_url.startswith(("http://", "https://")):
            kb.add(types.InlineKeyboardButton("⬇️ Direct Download Link", url=fle.direct_url))
            txt = (
                f"📦 <b>{html.escape(fle.title)}</b>\n"
                f"• Platform: <code>{html.escape(fle.platform)}</code>\n"
                f"• Size: <b>{fle.size_mb:.1f} MB</b> (Bot upload limit: {store.get_int('max_size_mb')} MB)\n\n"
                "Telegram bot 50 MB se badi file direct upload nahi kar sakta — neeche button se fast direct download karein! 👇"
            )
            store.record_download(uid, fle.platform, "direct_link", 0.0)
        else:
            txt = (
                f"⚠️ <b>File Too Large ({fle.size_mb:.1f} MB)</b>\n"
                f"Max allowed size <code>{store.get_int('max_size_mb')} MB</code> hai. <b>📱 Fast (480p)</b> ya <b>🎵 MP3</b> try karein."
            )
        try:
            bot.edit_message_text(txt, chat_id, status_msg.message_id, parse_mode="HTML", reply_markup=kb if fle.direct_url else None)
        except Exception:
            bot.send_message(chat_id, txt, parse_mode="HTML", reply_markup=kb if fle.direct_url else None)

    except Exception as e:
        err_s = str(e)
        hint = "\n\n💡 <i>Private post/story download nahi hoti. Public link par issue aaye to thodi der baad dubara try karein.</i>"
        try:
            bot.edit_message_text(
                f"❌ <b>Download Failed</b>\n<code>{html.escape(err_s[:380])}</code>{hint}",
                chat_id, status_msg.message_id, parse_mode="HTML",
            )
        except Exception:
            bot.send_message(chat_id, f"❌ Download Failed:\n{err_s[:380]}")
    finally:
        if tmp_dir:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        with ACTIVE_LOCK:
            ACTIVE_DOWNLOADS.discard(uid)


# ================= USER COMMANDS =================
@bot.message_handler(commands=["start", "help"])
def cmd_start(msg):
    if msg.from_user:
        store.touch_user(msg.from_user.id, msg.from_user.username or "", msg.from_user.first_name or "")
    uid = msg.from_user.id if msg.from_user else msg.chat.id
    bot.reply_to(msg, _start_text(uid), parse_mode="HTML", reply_markup=_bottom_keyboard(uid))


@bot.message_handler(commands=["sites"])
def cmd_sites(msg):
    bot.reply_to(msg, _supported_sites_text(), parse_mode="HTML")


@bot.message_handler(commands=["myid"])
def cmd_myid(msg):
    uid = msg.from_user.id if msg.from_user else msg.chat.id
    bot.reply_to(
        msg,
        f"<b>User ID:</b> <code>{uid}</code>\n<b>Role:</b> {'Admin 👑' if store.is_admin(uid) else 'User'}",
        parse_mode="HTML",
    )


@bot.message_handler(commands=["usage"])
def cmd_usage(msg):
    if not msg.from_user:
        return
    u = store.touch_user(msg.from_user.id, msg.from_user.username or "", msg.from_user.first_name or "")
    lim = store.effective_limit(u)
    lim_s = "Unlimited (Admin 👑)" if store.is_admin(u["user_id"]) else ("Unlimited (VIP ⭐)" if lim == 0 else f"{lim}/day")
    bot.reply_to(
        msg,
        f"<b>📊 Your Download Usage</b>\n"
        f"• Today: <b>{u['daily_dls']}</b> / {lim_s}\n"
        f"• Total Downloads: <b>{u['total_dls']}</b> (<b>{round(u['total_mb'], 1)} MB</b>)\n"
        f"• Cooldown: <code>{store.get_int('cooldown_sec')}s</code>",
        parse_mode="HTML",
        reply_markup=_bottom_keyboard(u["user_id"]),
    )


@bot.message_handler(commands=["info"])
def cmd_info(msg):
    bot.reply_to(
        msg,
        f"<b>🚀 {html.escape(BOT_BRAND)}</b> (<code>{html.escape(BUILD)}</code>)\n"
        f"• Status: <b>{'🟢 ON' if store.get_bool('bot_enabled') else '🔴 OFF'}</b>\n"
        f"• Uptime: <code>{format_uptime()}</code>\n"
        f"• Primary API: <code>All-In-One Downloader API</code>\n"
        f"• Docs: <code>{html.escape(AIO_DOCS_URL)}</code>\n"
        f"• Engines: <code>AIO API + yt-dlp + IG Embed + Cobalt</code>\n"
        f"• Platforms: <code>YouTube, Instagram, Facebook, TikTok, Pinterest, TeraBox &amp; more</code>\n"
        f"• Max Upload Size: <code>{store.get_int('max_size_mb')} MB</code> (+ Direct Link for larger files)",
        parse_mode="HTML",
    )


# ================= ADMIN COMMANDS =================
@bot.message_handler(commands=["admin"])
def cmd_admin(msg):
    if not _require_admin(msg):
        return
    text, kb = _admin_home_view()
    bot.reply_to(msg, text, parse_mode="HTML", reply_markup=kb)


@bot.message_handler(commands=["boton", "botoff"])
def cmd_bot_power(msg):
    if not _require_admin(msg):
        return
    on = (msg.text or "").split()[0].lstrip("/").split("@")[0].lower() == "boton"
    store.set_setting("bot_enabled", "1" if on else "0")
    bot.reply_to(msg, "🟢 Bot ab ON hai!" if on else "🔴 Bot ab OFF kar diya gaya hai.")


@bot.message_handler(commands=["stopbot"])
def cmd_stopbot(msg):
    if not _require_admin(msg):
        return
    bot.reply_to(msg, "🛑 Bot & GitHub Workflow band ho raha hai...")
    threading.Thread(target=_graceful_stop, args=("Stopped via /stopbot",), daemon=True).start()


@bot.message_handler(commands=["setaioapi"])
def cmd_setaioapi(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2:
        bot.reply_to(
            msg,
            f"Current: <code>{html.escape(get_aio_api_base())}</code>\n"
            f"Use: <code>/setaioapi {html.escape(DEFAULT_AIO_API_BASE)}</code> ya <code>/setaioapi default</code>",
            parse_mode="HTML",
        )
        return
    val = parts[1].strip()
    store.set_setting("aio_api_url", "" if val.lower() in ("default", "off", "clear") else val.rstrip("/"))
    _reset_aio_cache()
    bot.reply_to(msg, f"✅ All-In-One API updated: <code>{html.escape(get_aio_api_base())}</code>", parse_mode="HTML")


@bot.message_handler(commands=["testaio"])
def cmd_testaio(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2:
        bot.reply_to(msg, "Use: <code>/testaio https://www.instagram.com/reel/...</code>", parse_mode="HTML")
        return
    test_url = extract_url(parts[1])
    if not test_url:
        bot.reply_to(msg, "❌ Valid URL bhejein.")
        return
    wait_m = bot.reply_to(msg, "🔍 All-In-One API test chal raha hai...")

    def _run_test():
        try:
            plat = _detect_platform(test_url)
            parsed, used_ep = _query_aio_api(test_url, plat)
            bot.edit_message_text(
                f"✅ <b>All-In-One API Working!</b>\n"
                f"• Endpoint: <code>{html.escape(used_ep)}</code>\n"
                f"• Platform: <code>{html.escape(plat)}</code>\n"
                f"• Title: <code>{html.escape(parsed['title'])}</code>\n"
                f"• Media Links Found: <b>{len(parsed['candidates'])}</b>\n"
                f"• Thumbnail: <b>{'Yes ✅' if parsed['thumb_url'] else 'No'}</b>",
                msg.chat.id, wait_m.message_id, parse_mode="HTML",
            )
        except Exception as e:
            bot.edit_message_text(
                f"❌ <b>AIO API Test Failed</b>\n<code>{html.escape(str(e)[:400])}</code>",
                msg.chat.id, wait_m.message_id, parse_mode="HTML",
            )

    threading.Thread(target=_run_test, daemon=True).start()


@bot.message_handler(commands=["setcobalt"])
def cmd_setcobalt(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2:
        bot.reply_to(msg, "Use: <code>/setcobalt https://api.cobalt.tools/</code> ya <code>/setcobalt default</code>", parse_mode="HTML")
        return
    val = parts[1].strip()
    store.set_setting("cobalt_api_url", "" if val.lower() in ("default", "off", "clear") else val)
    bot.reply_to(msg, f"✅ Cobalt API URL updated: <code>{html.escape(val)}</code>", parse_mode="HTML")


@bot.message_handler(commands=["setproxy"])
def cmd_setproxy(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2:
        bot.reply_to(msg, "Use: <code>/setproxy socks5://127.0.0.1:40000</code> ya <code>/setproxy off</code>", parse_mode="HTML")
        return
    val = parts[1].strip()
    store.set_setting("proxy_url", "" if val.lower() in ("off", "none", "clear") else val)
    try:
        bot.delete_message(msg.chat.id, msg.message_id)
    except Exception:
        pass
    bot.send_message(msg.chat.id, f"✅ Proxy setting updated! ({'Disabled' if val.lower() in ('off', 'none', 'clear') else 'Active'})")


@bot.message_handler(commands=["user"])
def cmd_user(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip().lstrip("-").isdigit():
        bot.reply_to(msg, "Use: <code>/user &lt;user_id&gt;</code>", parse_mode="HTML")
        return
    text, kb = _user_profile_view(int(parts[1].strip()))
    bot.reply_to(msg, text, parse_mode="HTML", reply_markup=kb)


@bot.message_handler(commands=["ban", "unban", "vip", "unvip"])
def cmd_user_flags(msg):
    if not _require_admin(msg):
        return
    cmd = (msg.text or "").split()[0].lstrip("/").split("@")[0].lower()
    parts = (msg.text or "").split(maxsplit=2)
    if len(parts) < 2 or not parts[1].strip().lstrip("-").isdigit():
        bot.reply_to(msg, f"Use: <code>/{cmd} &lt;user_id&gt;</code>", parse_mode="HTML")
        return
    uid = int(parts[1].strip())
    if cmd == "ban":
        if store.is_admin(uid):
            bot.reply_to(msg, "🚫 Admin ko ban nahi kar sakte.")
            return
        store.set_ban(uid, True, parts[2] if len(parts) > 2 else "")
        bot.reply_to(msg, f"🚫 User <code>{uid}</code> banned.", parse_mode="HTML")
    elif cmd == "unban":
        store.set_ban(uid, False)
        bot.reply_to(msg, f"✅ User <code>{uid}</code> unbanned.", parse_mode="HTML")
    else:
        store.set_vip(uid, cmd == "vip")
        bot.reply_to(msg, f"{'⭐ VIP ON' if cmd == 'vip' else 'VIP OFF'} for <code>{uid}</code>.", parse_mode="HTML")


@bot.message_handler(commands=["limit"])
def cmd_user_limit(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split()
    if len(parts) < 3 or not parts[1].lstrip("-").isdigit():
        bot.reply_to(msg, "Use: <code>/limit &lt;user_id&gt; &lt;num|0|default&gt;</code>", parse_mode="HTML")
        return
    uid, val = int(parts[1]), parts[2].lower()
    if val == "default":
        store.set_user_limit(uid, None)
        bot.reply_to(msg, f"User <code>{uid}</code> -> global limit.", parse_mode="HTML")
    elif val.isdigit():
        store.set_user_limit(uid, int(val))
        bot.reply_to(msg, f"User <code>{uid}</code> limit -> <b>{'∞' if int(val) == 0 else val}</b>.", parse_mode="HTML")
    else:
        bot.reply_to(msg, "❌ Valid number, <code>0</code>, ya <code>default</code> dein.", parse_mode="HTML")


@bot.message_handler(commands=["setlimit", "setcooldown"])
def cmd_global_num(msg):
    if not _require_admin(msg):
        return
    cmd = (msg.text or "").split()[0].lstrip("/").split("@")[0].lower()
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip().isdigit():
        bot.reply_to(msg, f"Use: <code>/{cmd} &lt;number&gt;</code>", parse_mode="HTML")
        return
    key = {"setlimit": "daily_limit", "setcooldown": "cooldown_sec"}[cmd]
    store.set_setting(key, parts[1].strip())
    bot.reply_to(msg, f"✅ Updated <code>{key}</code> = <b>{parts[1].strip()}</b>", parse_mode="HTML")


@bot.message_handler(commands=["setforcesub"])
def cmd_setforcesub(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2:
        bot.reply_to(msg, "Use: <code>/setforcesub @channel</code> ya <code>/setforcesub off</code>", parse_mode="HTML")
        return
    val = parts[1].strip()
    if val.lower() == "off":
        store.set_setting("force_sub_enabled", "0")
        bot.reply_to(msg, "✅ Force-Subscribe OFF ho gaya.")
        return
    store.set_setting("force_sub_channel", val)
    store.set_setting("force_sub_enabled", "1")
    bot.reply_to(msg, f"✅ Force-Subscribe ON: <code>{html.escape(val)}</code>", parse_mode="HTML")


@bot.message_handler(commands=["addadmin", "deladmin"])
def cmd_manage_admin(msg):
    if not _require_admin(msg):
        return
    cmd = (msg.text or "").split()[0].lstrip("/").split("@")[0].lower()
    parts = (msg.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip().lstrip("-").isdigit():
        bot.reply_to(msg, f"Use: <code>/{cmd} &lt;user_id&gt;</code>", parse_mode="HTML")
        return
    uid = int(parts[1].strip())
    if cmd == "addadmin":
        store.add_admin(uid)
        bot.reply_to(msg, f"👑 User <code>{uid}</code> ab Admin hai.", parse_mode="HTML")
    else:
        if uid in ENV_ADMIN_IDS or (msg.from_user and uid == msg.from_user.id):
            bot.reply_to(msg, "⚠️ Primary admin ko command se nahi hata sakte.")
            return
        store.remove_admin(uid)
        bot.reply_to(msg, f"User <code>{uid}</code> admin list se hat gaya.", parse_mode="HTML")


@bot.message_handler(commands=["broadcast"])
def cmd_broadcast(msg):
    if not _require_admin(msg):
        return
    parts = (msg.text or "").split(maxsplit=1)
    reply_msg = msg.reply_to_message
    if not reply_msg and (len(parts) < 2 or not parts[1].strip()):
        bot.reply_to(msg, "Use: <code>/broadcast &lt;msg&gt;</code> ya media par reply karke <code>/broadcast</code>", parse_mode="HTML")
        return

    targets = store.broadcast_targets()
    bot.reply_to(msg, f"📢 Broadcast background me start ho gaya ({len(targets)} users)...")

    def _run_broadcast():
        sent = failed = 0
        text_body = parts[1].strip() if len(parts) > 1 else ""
        for uid in targets:
            for attempt in range(2):
                try:
                    if reply_msg:
                        bot.copy_message(uid, msg.chat.id, reply_msg.message_id)
                    else:
                        bot.send_message(
                            uid,
                            f"📢 <b>{html.escape(BOT_BRAND)} Notice</b>\n\n{html.escape(text_body)}",
                            parse_mode="HTML",
                        )
                    sent += 1
                    break
                except telebot.apihelper.ApiTelegramException as te:
                    if te.error_code == 429:
                        retry_after = 5
                        try:
                            retry_after = int(te.result_json.get("parameters", {}).get("retry_after", 5))
                        except Exception:
                            pass
                        time.sleep(min(retry_after + 1, 30))
                        continue
                    failed += 1
                    break
                except Exception:
                    failed += 1
                    break
            time.sleep(0.06)
        try:
            bot.send_message(
                msg.chat.id,
                f"✅ Broadcast done! Sent: <b>{sent}</b> | Failed: <b>{failed}</b>",
                parse_mode="HTML",
            )
        except Exception:
            pass

    threading.Thread(target=_run_broadcast, daemon=True).start()


# Optional: Admin upload cookies.txt directly in chat
@bot.message_handler(content_types=["document"])
def handle_cookies_upload(msg):
    if not msg.from_user or not store.is_admin(msg.from_user.id):
        return
    doc = msg.document
    if not doc or not (doc.file_name or "").lower().endswith(".txt"):
        return
    if "cookie" not in (doc.file_name or "").lower():
        return
    try:
        info = bot.get_file(doc.file_id)
        data = bot.download_file(info.file_path)
        with open(COOKIES_FILE, "wb") as f:
            f.write(data)
        try:
            bot.delete_message(msg.chat.id, msg.message_id)
        except Exception:
            pass
        bot.send_message(msg.chat.id, f"✅ <b>cookies.txt</b> save ho gayi ({round(len(data) / 1024, 1)} KB)!", parse_mode="HTML")
    except Exception as e:
        bot.reply_to(msg, f"❌ Cookies save error: {e}")


# ================= CALLBACK HANDLER =================
def _safe_edit(text: str, cid: int, mid: int, reply_markup=None) -> None:
    try:
        bot.edit_message_text(text, cid, mid, parse_mode="HTML", reply_markup=reply_markup)
    except telebot.apihelper.ApiTelegramException as te:
        if "message is not modified" in str(te).lower():
            return
        raise


@bot.callback_query_handler(func=lambda call: (call.data or "").startswith(("dl:", "usr:", "adm:")))
def handle_callbacks(call):
    uid = call.from_user.id if call.from_user else 0
    cid = call.message.chat.id
    mid = call.message.message_id
    data = call.data.split(":")

    if data[0] == "dl" and len(data) >= 3:
        mode, token = data[1], data[2]
        entry = get_cached_url(token)
        if not entry:
            bot.answer_callback_query(call.id, "Link expire ho gaya — dobara paste karein.", show_alert=True)
            return
        url, owner_id = entry
        if owner_id != uid and not store.is_admin(uid):
            bot.answer_callback_query(call.id, "Yeh button kisi aur ke link ka hai.", show_alert=True)
            return
        bot.answer_callback_query(call.id, "Download shuru ho raha hai...")
        try:
            bot.delete_message(cid, mid)
        except Exception:
            pass
        uname = (call.from_user.username or "") if call.from_user else ""
        fname = (call.from_user.first_name or "") if call.from_user else ""
        threading.Thread(
            target=_execute_download,
            args=(cid, None, uid, call.message.chat.type, uname, fname, url, mode),
            daemon=True,
        ).start()
        return

    if data[0] == "usr":
        act = data[1] if len(data) > 1 else ""
        if act == "checksub":
            ch = store.get_setting("force_sub_channel").strip()
            try:
                m = bot.get_chat_member(ch, uid)
                if m.status in ("member", "administrator", "creator"):
                    bot.answer_callback_query(call.id, "✅ Verified!")
                    bot.send_message(cid, _start_text(uid), parse_mode="HTML", reply_markup=_bottom_keyboard(uid))
                    return
            except Exception:
                pass
            bot.answer_callback_query(call.id, "❌ Pehle channel join karein!", show_alert=True)
            return
        elif act == "setmode" and len(data) >= 3:
            store.set_pref_mode(uid, data[2])
            bot.answer_callback_query(call.id, f"✅ Mode updated: {data[2]}")
            return
        bot.answer_callback_query(call.id)
        return

    if not store.is_admin(uid):
        bot.answer_callback_query(call.id, "Admin only!", show_alert=True)
        return

    action = data[1] if len(data) > 1 else "home"
    try:
        if action == "home":
            text, kb = _admin_home_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
        elif action == "togglebot":
            ns = store.toggle_setting("bot_enabled")
            text, kb = _admin_home_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
            bot.answer_callback_query(call.id, f"Bot ab {'ON 🟢' if ns else 'OFF 🔴'} hai!")
            return
        elif action == "settings":
            text, kb = _admin_settings_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
        elif action in ("bypass", "cookies"):
            text, kb = _admin_bypass_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
        elif action == "togb" and len(data) >= 3:
            store.toggle_setting(data[2])
            text, kb = _admin_bypass_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
        elif action == "resetaio":
            _reset_aio_cache()
            text, kb = _admin_bypass_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
            bot.answer_callback_query(call.id, "♻️ AIO Endpoint Cache reset!")
            return
        elif action == "delcookies":
            if os.path.exists(COOKIES_FILE):
                os.remove(COOKIES_FILE)
            text, kb = _admin_bypass_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
            bot.answer_callback_query(call.id, "🗑️ cookies.txt deleted")
            return
        elif action == "tog" and len(data) >= 3:
            store.toggle_setting(data[2])
            text, kb = _admin_settings_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
        elif action == "set" and len(data) >= 4:
            store.set_setting(data[2], data[3])
            text, kb = _admin_settings_view()
            _safe_edit(text, cid, mid, reply_markup=kb)
        elif action == "users" and len(data) >= 3:
            text, kb = _admin_users_view(data[2])
            _safe_edit(text, cid, mid, reply_markup=kb)
        elif action == "help":
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("⬅️ Back", callback_data="adm:home"))
            _safe_edit(_admin_help_text(), cid, mid, reply_markup=kb)
        elif action == "stopask":
            kb = types.InlineKeyboardMarkup(row_width=2)
            kb.add(
                types.InlineKeyboardButton("✅ Haan, Band Karo", callback_data="adm:stopconfirm"),
                types.InlineKeyboardButton("❌ Cancel", callback_data="adm:home"),
            )
            _safe_edit(
                "<b>🛑 Confirm Stop Workflow</b>\n\nBot abhi band ho jayega aur GitHub minutes bach jayenge. Sure?",
                cid, mid, reply_markup=kb,
            )
        elif action == "stopconfirm":
            bot.answer_callback_query(call.id, "Stopping...")
            _safe_edit("🛑 Bot band ho raha hai...", cid, mid)
            threading.Thread(target=_graceful_stop, args=("Stopped via Admin Panel",), daemon=True).start()
            return
        elif action == "u" and len(data) >= 4 and data[3].lstrip("-").isdigit():
            sub, tid = data[2], int(data[3])
            if sub == "ban" and not store.is_admin(tid):
                store.set_ban(tid, True, "Admin Panel")
            elif sub == "unban":
                store.set_ban(tid, False)
            elif sub == "vip":
                store.set_vip(tid, True)
            elif sub == "unvip":
                store.set_vip(tid, False)
            elif sub == "resetq":
                store.reset_user_daily(tid)
            text, kb = _user_profile_view(tid)
            _safe_edit(text, cid, mid, reply_markup=kb)
        bot.answer_callback_query(call.id)
    except Exception as e:
        print(f"[callback error] {call.data}: {e}")
        try:
            bot.answer_callback_query(call.id, "Updated")
        except Exception:
            pass


# ================= MAIN LINK & BUTTON HANDLER =================
@bot.message_handler(content_types=["text"])
def handle_text(msg):
    text = (msg.text or "").strip()
    if not text or text.startswith("/"):
        return
    uid = msg.from_user.id if msg.from_user else msg.chat.id
    is_private = (msg.chat.type == "private")

    # Bottom Persistent Keyboard Buttons (Private chat or Admin)
    if text == BTN_VIDEO_MODE:
        cur = store.get_pref_mode(uid)
        nxt = "ask" if cur == "video_hd" else "video_hd"
        store.set_pref_mode(uid, nxt)
        bot.reply_to(
            msg,
            "🎬 <b>Auto HD Video Mode ON!</b> Ab link bhejte hi seedha HD video/media download hoga."
            if nxt == "video_hd"
            else "🎛️ <b>Ask Mode ON!</b> Ab har link par Video/MP3 choose karne ke buttons aayenge.",
            parse_mode="HTML",
        )
        return
    if text == BTN_AUDIO_MODE:
        cur = store.get_pref_mode(uid)
        nxt = "ask" if cur == "audio" else "audio"
        store.set_pref_mode(uid, nxt)
        bot.reply_to(
            msg,
            "🎵 <b>Auto MP3 Mode ON!</b> Ab link bhejte hi seedha MP3 audio milega."
            if nxt == "audio"
            else "🎛️ <b>Ask Mode ON!</b> Ab har link par Video/MP3 buttons aayenge.",
            parse_mode="HTML",
        )
        return
    if text == BTN_USAGE:
        cmd_usage(msg)
        return
    if text == BTN_SITES:
        cmd_sites(msg)
        return
    if text == BTN_INFO:
        cmd_info(msg)
        return
    if text == BTN_HELP:
        cmd_start(msg)
        return
    if text == BTN_ADMIN:
        cmd_admin(msg)
        return
    if text == BTN_POWER:
        if not _require_admin(msg):
            return
        ns = store.toggle_setting("bot_enabled")
        bot.reply_to(msg, f"⚡ <b>{html.escape(BOT_BRAND)}</b> ab <b>{'🟢 ON' if ns else '🔴 OFF'}</b> hai!", parse_mode="HTML")
        return

    # Link Detection (including hidden text_link entities)
    url = extract_url(text, getattr(msg, "entities", None))
    if not url:
        # In groups, ignore normal chat messages silently so bot doesn't spam!
        if is_private:
            bot.reply_to(msg, "🔗 YouTube, Instagram, Facebook, TikTok, Pinterest ya TeraBox ka valid link bhejein!")
        return

    if not _check_force_sub(msg):
        return

    uname = (msg.from_user.username or "") if msg.from_user else ""
    fname = (msg.from_user.first_name or "") if msg.from_user else ""
    allowed, block_msg = store.check_access(uid, msg.chat.type, uname, fname)
    if not allowed:
        bot.reply_to(msg, block_msg)
        return

    plat = _detect_platform(url)
    pref = store.get_pref_mode(uid)

    # TeraBox directly downloads in Auto HD / Media mode or shows Download/Thumb buttons
    if pref in ("video_hd", "audio"):
        threading.Thread(
            target=_execute_download,
            args=(msg.chat.id, msg.message_id, uid, msg.chat.type, uname, fname, url, pref),
            daemon=True,
        ).start()
        return

    # Show inline format picker
    tok = cache_url(url, uid)
    kb = types.InlineKeyboardMarkup(row_width=2)
    if plat == "TeraBox":
        kb.add(
            types.InlineKeyboardButton("☁️ Download File / Video", callback_data=f"dl:video_hd:{tok}"),
            types.InlineKeyboardButton("🖼️ Preview Thumb", callback_data=f"dl:thumb:{tok}"),
        )
    else:
        kb.add(
            types.InlineKeyboardButton("🎬 HD Video / Media", callback_data=f"dl:video_hd:{tok}"),
            types.InlineKeyboardButton("📱 Fast (480p)", callback_data=f"dl:video_fast:{tok}"),
        )
        row2 = [types.InlineKeyboardButton("🖼️ Thumbnail", callback_data=f"dl:thumb:{tok}")]
        if store.get_bool("allow_audio") or store.is_admin(uid):
            row2.insert(0, types.InlineKeyboardButton("🎵 MP3 Audio", callback_data=f"dl:audio:{tok}"))
        kb.row(*row2)

    notice = "" if is_supported_url(url) else "\n<i>⚠️ Unlisted domain — All-In-One API se try karenge.</i>"
    bot.reply_to(
        msg,
        f"<b>🔗 {html.escape(plat)} Link Detected!</b>{notice}\nFormat select karein:",
        parse_mode="HTML",
        reply_markup=kb,
    )


def _start_workflow_timer() -> None:
    if RUN_MINUTES <= 0:
        return

    def _timer():
        time.sleep(RUN_MINUTES * 60)
        _graceful_stop(f"Auto-stop after {RUN_MINUTES} minutes")

    threading.Thread(target=_timer, daemon=True).start()


def _notify_admins_boot() -> None:
    if not NOTIFY_ADMIN_ON_START:
        return
    timer_s = f"{RUN_MINUTES} min" if RUN_MINUTES > 0 else "Unlimited"
    for aid in sorted(store.get_admins()):
        try:
            bot.send_message(
                aid,
                f"🚀 <b>{html.escape(BOT_BRAND)} Started!</b>\n"
                f"• Power: <b>{'🟢 ON' if store.get_bool('bot_enabled') else '🔴 OFF'}</b>\n"
                f"• Primary: <code>All-In-One Downloader API</code>\n"
                f"• Fallbacks: <code>yt-dlp + IG Embed + Cobalt</code>\n"
                f"• Timer: <code>{timer_s}</code>",
                parse_mode="HTML",
                reply_markup=_bottom_keyboard(aid),
            )
        except Exception as e:
            print(f"[boot notify] failed for {aid}: {e}")


def _handle_sigterm(signum, frame):
    _graceful_stop("Workflow/Server Signal")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _handle_sigterm)
    signal.signal(signal.SIGINT, _handle_sigterm)
    print(f"[brand] {BOT_BRAND} ({BUILD})")
    print(f"[aio_api] {get_aio_api_base()}")
    print(f"[admins] {sorted(store.get_admins())}")
    print(f"[fallbacks] {store.get_bool('use_fallbacks')}")
    start_health_server()
    _start_workflow_timer()
    _notify_admins_boot()
    print("[bot] Polling started...")
    bot.infinity_polling(timeout=60, long_polling_timeout=60, skip_pending=SKIP_PENDING)
