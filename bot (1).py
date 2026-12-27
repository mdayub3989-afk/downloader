#!/usr/bin/env python3
"""
BigBasket Telegram Bot — single-file build.

One process, one file, no local package imports:
  * Telegram bot (python-telegram-bot v22, long polling)
  * BigBasket app-API client (curl_cffi, per-user cookie sessions)
  * SQLite storage for users / sessions / orders (aiosqlite)
  * Small built-in web UI for the product browser, the map address picker
    and live order tracking (threading HTTP server, no external framework)

Run:
    export BOT_TOKEN=123456:ABC...      # or drop a .env file next to this file
    python3 bot.py

Optional env (also readable from .env):
    OWNER_CHAT_ID   seed the first login for this Telegram user id
    WEB_PORT        web UI port, default 8088 (0 disables the web UI)
    WEB_BASE        public base URL for web links, e.g. https://bb.example.com
    DB_PATH         sqlite file, default ./bb.db
    SESSION_FILE    cookie seed file, default ./session.json
    PRODUCTS_FILE   product cache, default ./products.json
"""

# ==========================================================================
# 1. IMPORTS
# ==========================================================================

import asyncio
import base64
import gzip
import html
import io
import json
import logging
import os
import re
import secrets
import threading
import time
import urllib.parse
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import aiosqlite
import segno
from curl_cffi import requests as creq
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, InputFile, Update
from telegram.error import BadRequest
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)


# ==========================================================================
# 2. CONFIG
# ==========================================================================

HERE = os.path.dirname(os.path.abspath(__file__))


def _load_env_file(path):
    """Minimal .env reader (KEY=VALUE per line) so no extra dependency is needed."""
    data = {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for raw in fh:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, val = line.partition("=")
                key = key.strip()
                val = val.strip()
                if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
                    val = val[1:-1]
                if key:
                    data[key] = val
    except Exception:
        pass
    return data


_ENV = _load_env_file(os.path.join(HERE, ".env"))


def _env(name, default=""):
    value = os.environ.get(name)
    if value is None or value == "":
        value = _ENV.get(name)
    if value is None or value == "":
        return default
    return value


def _env_int(name, default=0):
    try:
        return int(str(_env(name, default)).strip())
    except Exception:
        return int(default)


BOT_TOKEN = _env("BOT_TOKEN", "")
OWNER_CHAT_ID = _env_int("OWNER_CHAT_ID", 0)

DELIVERY_FEE = 0.0
WORK_DIR = "."

WEB_PORT = _env_int("WEB_PORT", 8088)
WEB_BASE = _env("WEB_BASE", "").rstrip("/")

DB_PATH = _env("DB_PATH", os.path.join(HERE, "bb.db"))
SESSION_FILE = _env("SESSION_FILE", os.path.join(HERE, "session.json"))
PRODUCTS_FILE = _env("PRODUCTS_FILE", os.path.join(HERE, "products.json"))


# ==========================================================================
# 3. STORAGE  (sqlite: users / sessions / orders)
# ==========================================================================

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    tg_id INTEGER PRIMARY KEY,
    active_session_id INTEGER,
    created_at TEXT
);
CREATE TABLE IF NOT EXISTS sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tg_id INTEGER NOT NULL,
    label TEXT,
    mobile TEXT,
    cookies TEXT NOT NULL,
    device_id TEXT,
    bucket TEXT,
    created_at TEXT,
    updated_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_sessions_tg ON sessions(tg_id);
CREATE TABLE IF NOT EXISTS orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tg_id INTEGER NOT NULL,
    session_id INTEGER,
    order_id TEXT,
    order_number TEXT,
    po TEXT,
    amount REAL,
    txn_id TEXT,
    status TEXT,
    jd TEXT,
    token TEXT,
    created_at TEXT,
    UNIQUE(tg_id, order_id)
);
CREATE INDEX IF NOT EXISTS idx_orders_tg ON orders(tg_id);
"""

_db_conn = None
_db_lock = asyncio.Lock()


def _db_now():
    return datetime.utcnow().isoformat(timespec="seconds")


async def db_init():
    global _db_conn
    if _db_conn is not None:
        return
    _db_conn = await aiosqlite.connect(DB_PATH)
    _db_conn.row_factory = aiosqlite.Row
    await _db_conn.execute("PRAGMA journal_mode=WAL")
    await _db_conn.execute("PRAGMA synchronous=NORMAL")
    await _db_conn.execute("PRAGMA temp_store=MEMORY")
    await _db_conn.execute("PRAGMA busy_timeout=5000")
    await _db_conn.executescript(SCHEMA)
    await _db_conn.commit()


async def db_close():
    global _db_conn
    if _db_conn is not None:
        await _db_conn.close()
        _db_conn = None


async def db_fetchall(sql, args=()):
    async with _db_lock:
        cur = await _db_conn.execute(sql, args)
        rows = await cur.fetchall()
        await cur.close()
        return [dict(r) for r in rows]


async def db_fetchone(sql, args=()):
    async with _db_lock:
        cur = await _db_conn.execute(sql, args)
        row = await cur.fetchone()
        await cur.close()
        return dict(row) if row else None


async def db_execute(sql, args=()):
    async with _db_lock:
        cur = await _db_conn.execute(sql, args)
        await _db_conn.commit()
        last = cur.lastrowid
        await cur.close()
        return last


async def db_ensure_user(tg_id):
    await db_execute(
        "INSERT OR IGNORE INTO users(tg_id, created_at) VALUES(?,?)", (tg_id, _db_now())
    )


async def db_count_sessions():
    row = await db_fetchone("SELECT COUNT(*) AS n FROM sessions")
    return int(row["n"]) if row else 0


async def db_list_sessions(tg_id):
    return await db_fetchall(
        "SELECT * FROM sessions WHERE tg_id=? ORDER BY id DESC", (tg_id,)
    )


async def db_get_session(tg_id, sid):
    return await db_fetchone(
        "SELECT * FROM sessions WHERE id=? AND tg_id=?", (sid, tg_id)
    )


async def db_active_session(tg_id):
    await db_ensure_user(tg_id)
    user = await db_fetchone("SELECT * FROM users WHERE tg_id=?", (tg_id,))
    sid = user.get("active_session_id") if user else None
    if sid:
        row = await db_get_session(tg_id, sid)
        if row:
            return row
    row = await db_fetchone(
        "SELECT * FROM sessions WHERE tg_id=? ORDER BY id DESC LIMIT 1", (tg_id,)
    )
    if row:
        await db_set_active(tg_id, row["id"])
    return row


async def db_add_session(tg_id, label, mobile, cookies, device_id=None, bucket="29"):
    await db_ensure_user(tg_id)
    payload = json.dumps(cookies)
    ts = _db_now()
    existing = None
    if mobile:
        existing = await db_fetchone(
            "SELECT * FROM sessions WHERE tg_id=? AND mobile=?", (tg_id, mobile)
        )
    if existing:
        await db_execute(
            "UPDATE sessions SET label=?,cookies=?,device_id=?,bucket=?,updated_at=? WHERE id=?",
            (label, payload, device_id, bucket, ts, existing["id"]),
        )
        sid = existing["id"]
    else:
        sid = await db_execute(
            "INSERT INTO sessions(tg_id,label,mobile,cookies,device_id,bucket,created_at,updated_at)"
            " VALUES(?,?,?,?,?,?,?,?)",
            (tg_id, label, mobile, payload, device_id, bucket, ts, ts),
        )
    await db_set_active(tg_id, sid)
    return sid


async def db_update_session_cookies(tg_id, sid, cookies):
    await db_execute(
        "UPDATE sessions SET cookies=?,updated_at=? WHERE id=? AND tg_id=?",
        (json.dumps(cookies), _db_now(), sid, tg_id),
    )


async def db_set_active(tg_id, sid):
    await db_ensure_user(tg_id)
    await db_execute("UPDATE users SET active_session_id=? WHERE tg_id=?", (sid, tg_id))


async def db_delete_session(tg_id, sid):
    await db_execute("DELETE FROM sessions WHERE id=? AND tg_id=?", (sid, tg_id))
    user = await db_fetchone("SELECT * FROM users WHERE tg_id=?", (tg_id,))
    if user and user.get("active_session_id") == sid:
        row = await db_fetchone(
            "SELECT * FROM sessions WHERE tg_id=? ORDER BY id DESC LIMIT 1", (tg_id,)
        )
        await db_execute(
            "UPDATE users SET active_session_id=? WHERE tg_id=?",
            (row["id"] if row else None, tg_id),
        )
    return True


async def db_mobile_claimed(mobile):
    row = await db_fetchone("SELECT id FROM sessions WHERE mobile=? LIMIT 1", (mobile,))
    return bool(row)


async def db_add_order(tg_id, session_id, order_id, order_number=None, po=None, amount=None, txn_id=None, status=None, jd=None, token=None):
    await db_execute(
        "INSERT INTO orders(tg_id,session_id,order_id,order_number,po,amount,txn_id,status,jd,token,created_at)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?)"
        " ON CONFLICT(tg_id,order_id) DO UPDATE SET"
        " status=excluded.status, amount=excluded.amount, jd=excluded.jd, token=excluded.token",
        (
            tg_id,
            session_id,
            str(order_id),
            order_number,
            po,
            float(amount) if amount is not None else None,
            txn_id,
            status,
            json.dumps(jd) if jd is not None else None,
            token,
            _db_now(),
        ),
    )


async def db_update_order(tg_id, order_id, **fields):
    allowed = {k: v for k, v in fields.items() if k in ("status", "amount", "jd", "token")}
    if not allowed:
        return
    if "jd" in allowed and not isinstance(allowed["jd"], str):
        allowed["jd"] = json.dumps(allowed["jd"])
    cols = ",".join(f"{k}=?" for k in allowed)
    args = list(allowed.values()) + [str(order_id), tg_id]
    await db_execute(f"UPDATE orders SET {cols} WHERE order_id=? AND tg_id=?", args)


async def db_get_order(tg_id, order_id):
    return await db_fetchone(
        "SELECT * FROM orders WHERE tg_id=? AND order_id=?", (tg_id, str(order_id))
    )


async def db_list_orders(tg_id, limit=15):
    return await db_fetchall(
        "SELECT * FROM orders WHERE tg_id=? ORDER BY id DESC LIMIT ?", (tg_id, limit)
    )


# ==========================================================================
# 4. BIGBASKET API CLIENT
# ==========================================================================

BASE = "https://www.bigbasket.com"
JUSPAY = "https://public.releases.juspay.in"
ASSETS = "https://assets.juspay.in"
UA = "BB Android/v8.43.0/os 12"
DEVICE_ID = "deviceidheew"
DEVICE_MODEL = "devices name"
MAX_PAGES = 10

_GLOBAL_LOCK = threading.Lock()


class BBError(Exception):
    pass


class SessionExpired(BBError):
    pass


def _load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


_GLOBAL_PRODUCTS = _load_json(PRODUCTS_FILE, {})


def format_rupees(v):
    if v is None:
        return "-"
    try:
        f = float(v)
    except Exception:
        return str(v)
    if f.is_integer():
        return f"₹{int(f)}"
    return f"₹{f:.2f}"


def _inv_fallback(pid, qty=1):
    try:
        sku = int(str(pid).split("_")[0])
    except Exception:
        sku = str(pid)
    try:
        qty = max(1, int(qty or 1))
    except Exception:
        qty = 1
    return {"skus": [{"id": sku, "qty": qty, "fc_id": 2127}]}


class BigBasket:
    def __init__(self, session_file=SESSION_FILE, session_data=None, persist=True):
        self.session_file = session_file
        self.persist = persist
        data = session_data if session_data is not None else _load_json(session_file, {})
        self.cookies = dict(data.get("cookies") or {})
        self.device_id = data.get("device_id") or DEVICE_ID
        self.bucket = str(data.get("bucket") or "29")
        self.lock = threading.RLock()
        self._products = _load_json(PRODUCTS_FILE, {}) if persist else _GLOBAL_PRODUCTS
        self._mpm = None
        self._mpm_at = 0
        self.last_error = ""
        self._refresh_csrf()

    def _save(self):
        if not self.persist:
            return
        self._save_products()
        try:
            with open(self.session_file, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "ok": True,
                        "cookies": self.cookies,
                        "device_id": self.device_id,
                        "bucket": self.bucket,
                    },
                    f,
                    indent=1,
                )
        except Exception:
            pass

    def _save_products(self):
        if not self.persist:
            return
        try:
            with open(PRODUCTS_FILE, "w", encoding="utf-8") as f:
                json.dump(self._products, f)
        except Exception:
            pass

    def _cookie_header(self):
        return ";".join(f'{k}="{v}"' for k, v in self.cookies.items())

    def _headers(self, post=False, ec="100", slug="bb-b2c", extra=None):
        h = {
            "user-agent": UA,
            "x-channel": "BB-Android",
            "x-device-id": self.device_id,
            "x-device-model": DEVICE_MODEL,
            "x-is-debug": "false",
            "x-integrated-fc-door-visible": "true",
            "x-pharma": "true",
            "common-client-static-version": "104",
            "x-tcp-device-version": "android_8.43.0_25117910",
            "x-tcp-platform": "native",
            "x-tracker": str(uuid.uuid4()),
            "x-retry": "0",
            "x-csurftoken": self.cookies.get("csurftoken", ""),
            "do_not_override_headers": "{X-Entry-context-id: %s, X-Entry-context: %s}"
            % (ec, slug),
            "x-entry-context-id": ec,
            "x-entry-context": slug,
            "x-bucket-id": self.bucket,
            "content-type": "application/json",
            "accept-encoding": "gzip",
            "cookie": self._cookie_header(),
        }
        if post:
            h["x-csrftoken"] = self.cookies.get("csrftoken", "")
        if extra:
            h.update(extra)
        return h

    def _absorb(self, r):
        try:
            for k, v in r.cookies.get_dict().items():
                self.cookies[k] = v
        except Exception:
            pass

    def _raw(self, method, url, headers, params=None, data=None, timeout=90):
        if method == "GET":
            return creq.get(url, headers=headers, params=params, timeout=timeout)
        if method == "POST":
            return creq.post(url, headers=headers, params=params, data=data, timeout=timeout)
        if method == "PUT":
            return creq.put(url, headers=headers, params=params, data=data, timeout=timeout)
        return creq.request(method, url, headers=headers, params=params, data=data, timeout=timeout)

    def _request(self, method, path, body=None, params=None, ec="100", slug="bb-b2c", retry=True, timeout=90):
        url = path if path.startswith("http") else BASE + path
        data = json.dumps(body) if body is not None else None
        with self.lock:
            r = self._raw(method, url, self._headers(method != "GET", ec, slug), params=params, data=data, timeout=timeout)
            self._absorb(r)
            if r.status_code == 403 and retry:
                self._refresh_csrf()
                r = self._raw(method, url, self._headers(method != "GET", ec, slug), params=params, data=data, timeout=timeout)
                self._absorb(r)
            return r

    def _refresh_csrf(self):
        try:
            r = creq.get(
                BASE + "/ui-svc/v1/member/details",
                headers=self._headers(False),
                timeout=40,
            )
            self._absorb(r)
            return r
        except Exception as e:
            self.last_error = str(e)
            return None

    def _json(self, r, what):
        code = getattr(r, "status_code", 0)
        text = getattr(r, "text", "") or ""
        if code == 204 or (code == 200 and not text.strip()):
            return {}
        if code != 200:
            self.last_error = f"{what} HTTP {code}: {text[:400]}"
            raise BBError(self.last_error)
        try:
            return r.json()
        except Exception as e:
            self.last_error = f"{what} invalid json: {e}"
            raise BBError(self.last_error)

    def member_details(self):
        r = self._request("GET", "/ui-svc/v1/member/details")
        d = self._json(r, "member details")
        return d.get("member_details") or d

    def app_header(self):
        r = self._request(
            "GET",
            "/ui-svc/v2/header/",
            params={
                "send_door_info": "true",
                "send_pseudo_door": "true",
                "send_address_set_by_user": "true",
                "free_cash_context": "applaunch",
                "freecash_v2_enabled": "true",
                "send_order_restriction_enabled_door": "true",
                "enable-pharma-door": "true",
                "include_new_frequencies": "true",
            },
        )
        return self._json(r, "header")

    def send_otp(self, mobile):
        r = self._request(
            "POST",
            "/member-tdl/v3/member/otp/",
            {"identifier": str(mobile), "referrer": "unified_login"},
            ec="10",
            slug="bbnow",
        )
        d = self._json(r, "send otp")
        ref = d.get("refId") or d.get("ref_id") or (d.get("data") or {}).get("refId")
        return ref, d

    def verify_otp(self, mobile, otp, ref_id):
        r = self._request(
            "POST",
            "/member-tdl/v3/member/unified-login/",
            {"mobile_no": str(mobile), "mobile_no_otp": str(otp), "refId": ref_id},
            ec="10",
            slug="bbnow",
        )
        d = self._json(r, "verify otp")
        token = d.get("bb_token")
        if not token:
            raise BBError(f"login failed: {json.dumps(d)[:300]}")
        self._absorb(r)
        self.cookies["BBAUTHTOKEN"] = token
        if d.get("tdl_token"):
            self.cookies["TDLTOKEN"] = d["tdl_token"]
        if d.get("visitor_id"):
            self.cookies["_bb_vid"] = d["visitor_id"]
        if d.get("m_id"):
            self.cookies["_bb_mid"] = d["m_id"]
        if d.get("customer_hash"):
            self.cookies["customer_hash"] = d["customer_hash"]
        self.cookies["_bb_source"] = "app"
        self.cookies["is_global"] = "0"
        self.cookies["_bb_cid"] = "18"
        self._save()
        return d

    def search(self, query, page=1, page_size=10):
        page = max(1, min(int(page), MAX_PAGES))
        r = self._request(
            "GET",
            "/listing-svc/v1/products",
            params={"type": "ps", "slug": query, "page": page, "pageSize": page_size},
        )
        d = self._json(r, "search")
        out = []
        for tab in d.get("tabs") or []:
            for p in (tab.get("product_info") or {}).get("products") or []:
                n = self._normalize(p)
                if n:
                    out.append(n)
                    self._products[n["id"]] = n
        if out:
            self._save_products()
        return out

    def search_page(self, query, page=1, page_size=12):
        page = max(1, int(page))
        page_size = max(1, int(page_size))
        r = self._request(
            "GET",
            "/listing-svc/v1/products",
            params={"type": "ps", "slug": query, "page": page, "pageSize": page_size},
        )
        d = self._json(r, "search")
        items = []
        total = 0
        npages = 1
        for tab in d.get("tabs") or []:
            pi = tab.get("product_info") or {}
            try:
                total = max(total, int(pi.get("total_count") or 0))
            except Exception:
                pass
            try:
                npages = max(npages, int(pi.get("number_of_pages") or 0))
            except Exception:
                pass
            for p in pi.get("products") or []:
                n = self._normalize(p)
                if n:
                    items.append(n)
        if items:
            self._save_products()
        return items, total, npages

    def typeahead(self, term):
        r = self._request(
            "GET", "/listing-svc/v2/product/term-completion", params={"term": term}
        )
        d = self._json(r, "typeahead")
        return [t.get("term") for t in (d.get("terms_info") or []) if t.get("term")]

    def product(self, pid):
        pid = str(pid)
        if pid in self._products:
            return self._products[pid]
        with _GLOBAL_LOCK:
            cached = _GLOBAL_PRODUCTS.get(pid)
        if cached:
            return cached
        try:
            for p in self.search(pid, page=1, page_size=20):
                if p["id"] == pid:
                    return p
        except Exception:
            pass
        return None

    def product_from_url(self, pid):
        pid = str(pid)
        if pid in self._products:
            return self._products[pid]
        try:
            r = self._request("GET", f"/pd/{pid}/")
            if r.status_code != 200:
                return None
        except Exception:
            return None
        t = r.text or ""
        m = re.search(r"<title>Buy (.+?) Online at Best Price", t)
        if not m:
            return None
        name = html.unescape(m.group(1)).strip()
        if not name:
            return None
        img = ""
        m = re.search(r'<meta property="og:image" content="([^"]+)"', t)
        if m:
            img = html.unescape(m.group(1))
        p = {
            "id": pid,
            "name": name,
            "brand": "",
            "weight": "",
            "price": None,
            "img": img,
        }
        self._products[pid] = p
        return p

    def _normalize(self, p):
        pr = ((p.get("pricing") or {}).get("discount") or {})
        sp = (pr.get("prim_price") or {}).get("sp")
        mrp = pr.get("mrp")
        if sp is None:
            return None
        img = ""
        for i in p.get("images") or []:
            if isinstance(i, dict):
                url = i.get("m") or i.get("s") or i.get("l")
                if url and "bbassets.com" in url:
                    img = url
                    break
        inv = p.get("inv_info")
        if not inv:
            sku = p.get("sku") or p.get("id")
            inv = {"skus": [{"id": int(sku), "qty": 1, "fc_id": 2127}]} if sku else None
        item = {
            "id": str(p.get("id") or p.get("sku")),
            "name": (p.get("desc") or p.get("description") or "").strip(),
            "brand": ((p.get("brand") or {}).get("name") or p.get("brand") or "").strip()
            if isinstance(p.get("brand"), dict)
            else str(p.get("brand") or ""),
            "pack": (p.get("pack_desc") or "").strip(),
            "weight": (p.get("w") or p.get("weight") or "").strip(),
            "price": float(sp),
            "mrp": float(mrp) if mrp is not None else None,
            "avail": ((p.get("availability") or {}).get("avail_status") or "001") == "001",
            "img": img,
            "url": BASE + (p.get("absolute_url") or ""),
            "inv_info": inv,
        }
        with _GLOBAL_LOCK:
            _GLOBAL_PRODUCTS[item["id"]] = item
        return item

    def cart_summary(self):
        r = self._request("GET", "/mapi/v4.2.0/cart/summary/")
        d = self._json(r, "cart summary")
        resp = d.get("response") or {}
        return resp.get("cart_info") or {}, resp.get("c_summary") or {}

    def cart_add(self, product, qty=1):
        pid = str(product.get("id") or product.get("sku"))
        inv = product.get("inv_info") or _inv_fallback(pid, qty)
        body = {"prod_id": pid, "referrer": "hp", "qty": qty, "inv_info": inv}
        r = self._request("POST", "/mapi/v4.2.0/c-incr-i/", body)
        return self._json(r, "cart add")

    def cart_set(self, product, qty):
        pid = str(product.get("id"))
        inv = product.get("inv_info") or _inv_fallback(pid, qty)
        body = {"prod_id": pid, "referrer": "hp", "qty": qty, "inv_info": inv}
        r = self._request("POST", "/mapi/v4.2.0/c-set-i/", body)
        return self._json(r, "cart set")

    def cart_decr(self, product, qty=1):
        pid = str(product.get("id"))
        inv = product.get("inv_info") or _inv_fallback(pid, qty)
        body = {"prod_id": pid, "referrer": "hp", "qty": qty, "inv_info": inv}
        r = self._request("POST", "/mapi/v4.2.0/c-decr-i/", body)
        return self._json(r, "cart decr")

    def addresses(self):
        r = self._request(
            "GET",
            "/ui-svc/v1/address/list",
            params={
                "address_type": 1,
                "skip_partial": 1,
                "is3plAddressesNeeded": "true",
            },
        )
        text = (getattr(r, "text", "") or "").strip()
        if r.status_code == 401 or "mid or ((aid" in text:
            raise SessionExpired("BigBasket session expired")
        if r.status_code == 204 or (r.status_code == 200 and not text):
            return []
        if r.status_code != 200:
            self.last_error = f"addresses HTTP {r.status_code}: {text[:200]}"
            raise BBError(self.last_error)
        d = r.json()
        return d if isinstance(d, list) else (d.get("addresses") or d.get("data") or [])

    def autocomplete(self, text, token=None):
        token = token or str(uuid.uuid4())
        r = self._request(
            "GET",
            "/places/v1/places/autocomplete",
            params={"inputText": text, "token": token},
        )
        d = self._json(r, "places autocomplete")
        return d.get("predictions") or [], token

    def place_details(self, place_id, token):
        r = self._request(
            "GET",
            "/places/v1/places/details",
            params={"placeId": place_id, "token": token},
        )
        return self._json(r, "place details")

    def nearby_societies(self, lat, lng):
        r = self._request(
            "GET",
            "/places/v1/societies/nearby",
            params={"lat": lat, "lng": lng},
        )
        d = self._json(r, "nearby societies")
        return d.get("data") or []

    def serviceable(self, lat, lng):
        r = self._request(
            "GET",
            "/ui-svc/v1/serviceable/",
            params={
                "lat": lat,
                "lng": lng,
                "journey_referer": "partial_address",
                "send_all_serviceability": "true",
            },
        )
        return self._json(r, "serviceable")

    def add_address(self, data):
        body = {
            "nick": data.get("nick") or "Home",
            "first_name": data.get("first_name") or "",
            "last_name": data.get("last_name") or "",
            "contact_number": data.get("contact_number") or "",
            "house_no": data.get("house_no") or "",
            "apartment_name": data.get("apartment_name") or "",
            "landmark": data.get("landmark") or "",
            "pincode": str(data.get("pincode") or ""),
            "is_default": int(data.get("is_default") or 0),
            "area": data.get("area") or "",
            "is_partial": False,
            "id": 0,
            "lng": data.get("lng"),
            "lat": data.get("lat"),
            "set_current_address": True,
            "is_address_correction_required": False,
        }
        r = self._request("POST", "/member-svc/v2/address/", body)
        text = getattr(r, "text", "") or ""
        if r.status_code == 401 or "mid or ((aid" in text:
            raise SessionExpired("BigBasket session expired")
        return self._json(r, "add address")

    def set_current_address(self, address_id):
        body = {"address_id": int(address_id)}
        r = self._request(
            "PUT", "/member-svc/v2/member/current-delivery-address/", body=body
        )
        return self._json(r, "set current address")

    def delete_address(self, address_id):
        r = self._request("DELETE", f"/member-svc/v2/address/{address_id}/")
        if r.status_code != 200:
            msg = (getattr(r, "text", "") or "")[:300]
            try:
                errs = r.json().get("errors") or []
                if errs:
                    msg = errs[0].get("display_msg") or errs[0].get("msg") or msg
            except Exception:
                pass
            self.last_error = msg
            raise BBError(msg)
        try:
            return r.json()
        except Exception:
            return {}

    def checkout(self, address_id):
        body = {
            "member_address_id": str(address_id),
            "is_split_order_supported": True,
            "offer_communication": True,
            "allow_topup_non_society_add": True,
            "action": "default",
            "freecash_v2_enabled": True,
            "progress_bars": ["delivery-charge", "supersaver"],
            "new_offer_flow": "true",
        }
        r = self._request("POST", "/order/v3/checkout", body)
        if r.status_code == 204:
            return {"po_id": None, "items_detail": [], "c_summary": {}}
        d = self._json(r, "checkout")
        d["items_detail"] = self._checkout_items(d)
        return d

    def _checkout_items(self, d):
        out = []
        split = d.get("c_items_ec_split") or {}
        if isinstance(split, dict):
            groups = split.values()
        else:
            groups = split or []
        for g in groups:
            for sh in (g or {}).get("shipments") or []:
                for li in sh.get("line_items") or []:
                    qty = li.get("quantity") or (li.get("item_info") or {}).get("quantity") or 1
                    out.append(
                        {
                            "id": str(li.get("sku")),
                            "name": (li.get("description") or "").strip(),
                            "brand": (li.get("brand") or "").strip(),
                            "weight": (li.get("weight") or "").strip(),
                            "price": float(li.get("sp") or 0),
                            "mrp": float(li.get("mrp") or 0),
                            "qty": int(qty),
                            "img": li.get("img") or "",
                            "url": BASE + (li.get("pd_url") or ""),
                        }
                    )
        return out

    def shipment(self, po_id):
        r = self._request("GET", f"/order/v2/potentialorder/{po_id}/shipment")
        return self._json(r, "shipment")

    def available_slots(self, shipment):
        out = []
        for g in shipment.get("shipment_groups") or []:
            gid = g.get("id") or 1
            for sh in g.get("shipments") or []:
                sid = sh.get("id") or 1
                for day in sh.get("slots") or []:
                    for s in day.get("slots") or []:
                        if s.get("available") and not s.get("blocked") and not s.get("slot_blocked"):
                            out.append(
                                {
                                    "label": s.get("slot"),
                                    "date": s.get("slot_date"),
                                    "day": s.get("day") or day.get("day") or "",
                                    "definition_id": s.get("slot_definition_id"),
                                    "template_slot_id": s.get("template_slot_id"),
                                    "bb_star_avail": bool(s.get("bb_star_avail")),
                                    "shipment_group_id": gid,
                                    "shipment_id": sid,
                                }
                            )
        return out

    def summary(self, po_id):
        body = {
            "freecash_v2_enabled": True,
            "priority_logic": "proceed_to_pay",
            "neucoins_wallet_auto_select": True,
        }
        r = self._request("POST", f"/order/v2/potentialorder/{po_id}/summary", body)
        return self._json(r, "summary")

    def apply_freecash(self, po_id, campaign_id):
        body = {
            "freecash_v2_enabled": True,
            "priority_logic": "proceed_to_pay",
            "neucoins_wallet_auto_select": True,
            "offers": [
                {"type": "freecash", "operation": "apply", "campaign_id": campaign_id}
            ],
        }
        r = self._request("POST", f"/order/v2/potentialorder/{po_id}/summary", body)
        return self._json(r, "apply freecash")

    def voucher_list(self, po_id):
        body = {
            "context": "checkout",
            "saved_payment_data": {"cards": [], "wallets": []},
            "available_upi_apps_on_device": [],
        }
        r = self._request("POST", f"/order/v3/potentialorder/{po_id}/voucher-list", body)
        return self._json(r, "voucher list")

    def apply_voucher(self, po_id, code, operation="apply", txn_id=None):
        body = {
            "freecash_v2_enabled": True,
            "neucoins_wallet_auto_select": True,
            "voucher": {
                "context": "checkout",
                "voucher_code": code,
                "operation": operation,
            },
        }
        if txn_id:
            body["bb_txn_id"] = txn_id
        r = self._request("POST", f"/order/v2/potentialorder/{po_id}/summary", body)
        return self._json(r, f"voucher {operation}")

    def freecash_offers(self, po_id):
        body = {
            "context": "checkout",
            "saved_payment_data": {"cards": [], "wallets": []},
            "available_upi_apps_on_device": [],
            "offers": ["freecash"],
            "freecash_v2_enabled": True,
        }
        r = self._request("POST", f"/order/v1/potentialorder/{po_id}/offers-list", body)
        if r.status_code != 200:
            return {}
        try:
            d = r.json() or {}
        except Exception:
            return {}
        fc = d.get("freecash") or {}
        return fc if isinstance(fc, dict) else {}

    def place_order(self, po_id, jd, slot, payment_method="UPI", payment_type="UPI"):
        body = {
            "payment": {
                "bb_txn_id": jd.get("bb_txn_id"),
                "neucoins": False,
                "wallet": False,
                "payment_method": payment_method,
                "payment_method_type": payment_type,
            },
            "po": {
                "id": str(po_id),
                "assign_slots": {
                    "contactless": False,
                    "shipment_group_id": slot.get("shipment_group_id") or 1,
                    "slots": [
                        {
                            "bb_star_avail": bool(slot.get("bb_star_avail")),
                            "shipment_id": slot.get("shipment_id") or 1,
                            "slot_date": slot.get("date"),
                            "slot_definition_id": slot.get("definition_id"),
                            "template_slot_id": slot.get("template_slot_id"),
                        }
                    ],
                    "challan_opt_in": False,
                },
            },
            "page_context": "payment",
        }
        r = self._request("POST", "/order/v2/order", body)
        return self._json(r, "place order")

    def pre_init(self):
        r = self._request("GET", "/payment_svc/v1/pre-init", ec="10", slug="bbnow")
        return self._json(r, "pre-init")

    def customer_token(self, jd, pre):
        url = f"{JUSPAY}/wapi/v2/customers/{pre['customer_id']}"
        data = {
            "merchant_key_id": "6729",
            "options.get_client_auth_token": "true",
            "signature": jd.get("signature"),
            "signature_payload": jd.get("order_details"),
        }
        r = self._raw(
            "POST",
            url,
            {
                "user-agent": UA,
                "content-type": "application/x-www-form-urlencoded",
                "accept": "application/json",
            },
            data=data,
        )
        if r.status_code != 200:
            self.last_error = f"juspay customer HTTP {r.status_code}: {r.text[:200]}"
            return pre.get("client_auth_token")
        try:
            return (r.json().get("juspay") or {}).get("client_auth_token") or pre.get(
                "client_auth_token"
            )
        except Exception:
            return pre.get("client_auth_token")

    def saved_methods(self, jd, pre):
        params = {
            "customer_id": pre.get("customer_id"),
            "offers": "true",
            "refresh": "false",
            "signature_payload": jd.get("order_details"),
            "signature": jd.get("signature"),
            "merchant_key_id": "6729",
            "mandate_feature": "optional",
            "add_emandate_payment_methods": "true",
            "add_preferred_payment_methods": "true",
            "supported_reference_ids_feature": "true",
            "add_outage": "true",
            "add_tpv_payment_method": "false",
            "add_nick_name": "true",
            "add_supported_gateways": "true",
            "add_supported_features": "true",
            "add_default_reference_id": "true",
            "check_cvv_less_support": "true",
            "add_virtual_accounts": "false",
            "check_direct_otp_support": "true",
            "check_rewards_support": "true",
            "add_customized_pm": "false",
        }
        r = self._raw(
            "GET",
            f"{JUSPAY}/wapi/sdk/v2/savedPaymentMethods",
            {"user-agent": UA, "accept": "application/json"},
            params=params,
        )
        if r.status_code != 200:
            self.last_error = f"juspay methods HTTP {r.status_code}: {r.text[:200]}"
            return {}
        try:
            return r.json()
        except Exception:
            return {}

    def create_upi_txn(self, jd, pre, token, txn_type="UPI_QR"):
        transient = {
            "deviceInformation": {
                "timeZone": -330,
                "screenWidth": 432,
                "screenHeight": 984,
                "language": "en-IN",
                "javaScriptEnabled": True,
                "javaEnabled": False,
                "cookieEnabled": True,
                "colourDepth": 24,
                "acceptHeaders": "*/*",
            }
        }
        data = {
            "transient_info": json.dumps(transient, separators=(",", ":")),
            "tokenize": "true",
            "signature": jd.get("signature"),
            "save_to_locker": "true",
            "redirect_after_payment": "true",
            "payment_method_type": "UPI",
            "payment_method": "UPI",
            "payment_channel": "ANDROID",
            "txn_type": txn_type,
            "sdk_params": "true",
            "order_id": jd.get("bb_txn_id"),
            "order_details": jd.get("order_details"),
            "metadata": json.dumps(
                {
                    "pp_mode": "RELEASE",
                    "payment_channel": "ANDROID",
                    "microapp": "ec",
                    "cred_offer_data": [],
                },
                separators=(",", ":"),
            ),
            "merchant_key_id": "6729",
            "merchant_id": "bigbasket",
            "language": "english",
            "handle_split": "false",
            "format": "json",
            "discountedAmount": jd.get("amount"),
            "client_auth_token": token,
            "additional_payment_details": "[]",
            "add_merchant_return_url": "true",
            "payment_page_client_id": "bigbasketnew_android",
        }
        r = self._raw(
            "POST",
            f"{JUSPAY}/wapi/txns",
            {
                "user-agent": UA,
                "content-type": "application/x-www-form-urlencoded",
                "accept": "application/json",
                "x-routing-id": pre.get("customer_id") or "",
            },
            data=data,
        )
        if r.status_code != 200:
            self.last_error = f"juspay txn HTTP {r.status_code}: {r.text[:400]}"
            raise BBError(self.last_error)
        return r.json()

    def upi_uri(self, txn):
        sp = ((txn.get("payment") or {}).get("sdk_params") or {})
        return sp.get("pgIntentUrl") or sp.get("upi_uri") or sp.get("intentUrl") or ""

    def payment_status(self, jd, token):
        params = {
            "signature_payload": jd.get("order_details"),
            "signature": jd.get("signature"),
            "order_id": jd.get("bb_txn_id"),
            "merchant_key_id": "6729",
            "merchant_id": "bigbasket",
            "client_auth_token": token,
        }
        r = self._raw(
            "GET",
            f"{JUSPAY}/wapi/order/payment-status/",
            {"user-agent": UA, "accept": "application/json"},
            params=params,
        )
        if r.status_code != 200:
            self.last_error = f"payment status HTTP {r.status_code}: {r.text[:200]}"
            return {}
        try:
            return r.json()
        except Exception:
            return {}

    def validate_payment(self, order_ids, bb_txn):
        body = {
            "orders": [int(x) for x in order_ids],
            "txn_id": bb_txn,
            "txn_type": "checkout",
            "operation_type": "validate",
            "timeout": True,
        }
        r = self._request("POST", "/order/v2/payment", body)
        return self._json(r, "validate payment")

    def begin_upi(self, po_id, jd, slot):
        placed = self.place_order(po_id, jd, slot)
        orders = placed.get("orders") or []
        if not orders:
            raise BBError(f"order not created: {json.dumps(placed)[:300]}")
        order = orders[0]
        pre = self.pre_init()
        token = self.customer_token(jd, pre)
        txn = self.create_upi_txn(jd, pre, token)
        return {
            "order": order,
            "order_id": order.get("id"),
            "order_number": order.get("order_number"),
            "pre": pre,
            "token": token,
            "txn": txn,
            "txn_id": txn.get("txn_id") or jd.get("bb_txn_id"),
            "uri": self.upi_uri(txn),
            "amount": jd.get("amount"),
            "status": txn.get("status"),
        }

    def group_methods(self, methods):
        if not methods:
            return []
        seen = {}
        for m in methods.get("merchantPaymentMethods") or []:
            ptype = (m.get("paymentMethodType") or "").upper()
            name = m.get("nickName") or m.get("paymentMethod") or ptype
            desc = m.get("description") or ""
            key = (ptype, name)
            if key not in seen:
                seen[key] = {"type": ptype, "name": name, "desc": desc, "count": 1}
            else:
                seen[key]["count"] += 1
        for key in ("wallets", "cards", "nbMethods", "vpas", "upiInapp"):
            for item in methods.get(key) or []:
                if isinstance(item, dict):
                    name = item.get("nickName") or item.get("name") or item.get("cardName") or key
                    seen[("SAVED", name)] = {
                        "type": "SAVED",
                        "name": name,
                        "desc": key,
                        "count": 1,
                    }
        order = {"UPI": 0, "WALLET": 1, "CARD": 2, "NB": 3, "SAVED": 4}
        return sorted(seen.values(), key=lambda g: (order.get(g["type"], 9), g["name"]))

    def mpm(self):
        now = time.time()
        if self._mpm and now - self._mpm_at < 300:
            return self._mpm
        r = creq.get(f"{ASSETS}/api/mpm/bigbasket.json", timeout=60)
        if r.status_code != 200:
            return {}
        try:
            self._mpm = r.json()
            self._mpm_at = now
        except Exception:
            self._mpm = {}
        return self._mpm


def parse_bb_url(text):
    m = re.search(r"bigbasket\.com/pd/(\d+)(?:/([a-z0-9-]+))?", text or "", re.I)
    if not m:
        return None
    slug = (m.group(2) or "").replace("-", " ").strip()
    return m.group(1), slug


# ==========================================================================
# 5. TELEGRAM BOT  (helpers, sessions, search, cart, checkout, payment)
# ==========================================================================

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("bbbot")

TEMPLATE_FILE = SESSION_FILE
CLIENTS = {}
WEB_TOKENS = {}
WEB_SERVER = {}
WEB_LIMITS = (12, 24, 36, 48)
WEB_URL_BASE = (WEB_BASE or f"http://127.0.0.1:{WEB_PORT}").rstrip("/")
AUTH_KEYS = (
    "BBAUTHTOKEN",
    "csrftoken",
    "csurftoken",
    "_bb_aid",
    "_bb_sa_ids",
    "_bb_lat_long",
    "_bb_cda_sa_info",
    "is_integrated_sa",
)


class NoSession(Exception):
    pass


def rupee(v):
    return format_rupees(v)


def esc(v):
    return (
        str(v or "")
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def hesc(v):
    return html.escape(str(v or ""))


def parse_contact(text):
    t = (text or "").strip()
    if not t or t == "-":
        return None, ""
    nums = re.findall(r"[6-9]\d{9}", t.replace(" ", ""))
    phone = nums[0] if nums else ""
    name = re.sub(r"[6-9]\d{9}", "", t).strip(" -,")
    return (name or None), phone


def added_line(p):
    name = p.get("name") or f"#{p.get('id')}"
    line = f"✅ Added <b>{esc(name)}</b>"
    if p.get("price") is not None:
        line += f" — price: {rupee(p.get('price'))}"
    return line


async def notify_added(chat, p):
    try:
        await chat.reply_text(added_line(p), parse_mode="HTML")
    except Exception:
        pass


async def safe_edit(message, text, kb=None, parse_mode=None, preview=None):
    try:
        return await message.edit_text(
            text,
            reply_markup=kb,
            parse_mode=parse_mode,
            disable_web_page_preview=preview,
        )
    except BadRequest as e:
        if "not modified" in str(e).lower():
            if kb is not None:
                try:
                    await message.edit_reply_markup(reply_markup=kb)
                except Exception:
                    pass
            return message
    except Exception:
        pass
    try:
        return await message.reply_text(
            text,
            reply_markup=kb,
            parse_mode=parse_mode,
            disable_web_page_preview=preview,
        )
    except Exception:
        return None


async def show_msg(chat, text, kb=None, html=False, edit=False, preview=None):
    if edit:
        return await safe_edit(
            chat, text, kb, "HTML" if html else None, preview
        )
    try:
        return await chat.reply_text(
            text,
            reply_markup=kb,
            parse_mode="HTML" if html else None,
            disable_web_page_preview=preview,
        )
    except Exception:
        return None


def err_text(e, limit=160):
    msg = str(getattr(e, "args", [e])[0] or "")
    return esc(msg[:limit])


def chat_id_of(chat):
    return (
        getattr(chat, "chat_id", None)
        or getattr(getattr(chat, "chat", None), "id", None)
        or 0
    )


def bind(ctx, update):
    ctx.user_data["tg_id"] = update.effective_user.id


def session_from_login(data):
    if not isinstance(data, dict):
        return None
    token = (
        data.get("bbAuthToken")
        or data.get("BBAUTHTOKEN")
        or data.get("bb_auth_token")
        or data.get("token")
    )
    if not token or token.count(".") != 2:
        return None
    dev = DEVICE_ID
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload))
        dev = claims.get("device_id") or dev
    except Exception:
        pass
    cookies = {
        "BBAUTHTOKEN": token,
        "_bb_vid": data.get("bbVisitorId") or data.get("_bb_vid") or "",
        "_bb_mid": data.get("mId") or data.get("_bb_mid") or "",
        "csurftoken": data.get("csrfToken") or data.get("csurftoken") or "",
        "customer_hash": data.get("customerHash") or data.get("customer_hash") or "",
        "_bb_source": "app",
        "is_global": "0",
        "_bb_cid": "18",
    }
    cookies = {k: v for k, v in cookies.items() if v}
    raw = data.get("mobile") or data.get("phone") or ""
    digits = re.sub(r"\D", "", str(raw))
    if len(digits) == 12 and digits.startswith("91"):
        digits = digits[2:]
    mobile = digits if len(digits) == 10 else ""
    return {
        "cookies": cookies,
        "device_id": dev,
        "bucket": "29",
        "mobile": mobile or None,
    }


def template_seed():
    try:
        with open(TEMPLATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        ck = dict(data.get("cookies") or {})
        for k in AUTH_KEYS:
            ck.pop(k, None)
        return ck, data.get("device_id") or DEVICE_ID, str(data.get("bucket") or "29")
    except Exception:
        return {}, DEVICE_ID, "29"


def menu_kb():
    """Compact home navigation with stable callback IDs."""
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🔎  Find products", callback_data="m:search")],
            [
                InlineKeyboardButton("🛒  My cart", callback_data="m:cart"),
                InlineKeyboardButton("📦  Orders", callback_data="m:orders"),
            ],
            [
                InlineKeyboardButton("📍  Addresses", callback_data="m:addr"),
                InlineKeyboardButton("💳  Payment", callback_data="m:pay"),
            ],
            [
                InlineKeyboardButton("👤  Account", callback_data="m:profile"),
                InlineKeyboardButton("🔐  Sessions", callback_data="m:sessions"),
            ],
            [InlineKeyboardButton("🧾  Checkout", callback_data="m:checkout")],
            [InlineKeyboardButton("❔  Help", callback_data="m:help")],
        ]
    )


def no_session_kb():
    rows = [
        [InlineKeyboardButton("➕ Add new session", callback_data="sess:new")],
        [InlineKeyboardButton("📋 Paste login JSON", callback_data="sess:paste")],
        [InlineKeyboardButton("📥 Claim existing session", callback_data="sess:claim")],
        [InlineKeyboardButton("🏠 Menu", callback_data="m:menu")],
    ]
    return InlineKeyboardMarkup(rows)


def back_kb(target="m:menu"):
    return InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data=target)]])


async def call(fn, *args, **kwargs):
    return await asyncio.to_thread(fn, *args, **kwargs)


async def _client_for(tg, sid=None):
    row = await db_get_session(tg, sid) if sid else await db_active_session(tg)
    if not row:
        raise NoSession()
    key = (tg, row["id"])
    client = CLIENTS.get(key)
    if client is None:
        data = {
            "cookies": json.loads(row["cookies"]),
            "device_id": row.get("device_id") or DEVICE_ID,
            "bucket": row.get("bucket") or "29",
        }
        client = await asyncio.to_thread(
            BigBasket, session_data=data, persist=False
        )
        CLIENTS[key] = client
    return client, row["id"]


async def get_api(ctx):
    tg = int(ctx.user_data.get("tg_id") or 0)
    client, sid = await _client_for(tg)
    ctx.user_data["sid"] = sid
    return client


async def require_api(chat, ctx):
    try:
        return await get_api(ctx)
    except NoSession:
        await chat.reply_text(
            "🔑 No BigBasket session yet. Add one with OTP or claim the existing session.",
            reply_markup=no_session_kb(),
        )
        return None
    except Exception as e:
        log.warning("session init failed: %s", e)
        await chat.reply_text(
            f"⚠️ Session error: {err_text(e)}",
            reply_markup=no_session_kb(),
        )
        return None


async def persist_current(ctx):
    tg = int(ctx.user_data.get("tg_id") or 0)
    sid = ctx.user_data.get("sid")
    client = CLIENTS.get((tg, sid))
    if client is not None:
        try:
            await db_update_session_cookies(tg, sid, client.cookies)
        except Exception:
            pass


async def get_profile(ctx):
    try:
        bb = await get_api(ctx)
        return await call(bb.member_details)
    except Exception:
        return {}


def profile_text(p):
    lines = ["👤 <b>BigBasket profile</b>", ""]
    if p:
        lines.append(f"Name: {esc(p.get('first_name'))} {esc(p.get('last_name'))}")
        lines.append(f"Mobile: {esc(p.get('mobile_number'))}")
        lines.append(f"City: {esc(p.get('city_name'))} {esc(p.get('pincode'))}")
        lines.append(f"Area: {esc(p.get('area'))}")
        lines.append(f"Active orders: {esc(p.get('active_order_count'))}")
    else:
        lines.append("Not signed in.")
    return "\n".join(lines)


def session_export_payload(row, ck):
    return {
        "bbAuthToken": ck.get("BBAUTHTOKEN") or "",
        "mId": ck.get("_bb_mid") or "",
        "bbVisitorId": ck.get("_bb_vid") or "",
    }


async def send_session_file(chat, payload, row, caption):
    buf = io.BytesIO(json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8"))
    buf.seek(0)
    safe_name = re.sub(r"[^A-Za-z0-9._-]", "", (row.get("mobile") or f"sid{row.get('id')}"))
    doc = InputFile(buf, filename=f"bb_session_{safe_name}.json")
    await chat.reply_document(document=doc, caption=caption)


_SEED_CACHE = {"at": 0.0, "mobile": ""}


async def _seed_mobile():
    """Mobile behind session.json — cached briefly so the sessions screen stays instant."""
    stamp = time.time()
    if stamp - _SEED_CACHE["at"] < 90:
        return _SEED_CACHE["mobile"]
    mobile = ""
    if os.path.exists(TEMPLATE_FILE):
        try:
            with open(TEMPLATE_FILE, "r", encoding="utf-8") as f:
                seed_data = json.load(f)
            seed_client = await asyncio.to_thread(
                BigBasket,
                session_data={
                    "cookies": seed_data.get("cookies") or {},
                    "device_id": seed_data.get("device_id"),
                    "bucket": seed_data.get("bucket"),
                },
                persist=False,
            )
            p = await asyncio.to_thread(seed_client.member_details)
            mobile = (p or {}).get("mobile_number") or ""
        except Exception:
            mobile = ""
    _SEED_CACHE["mobile"] = mobile
    _SEED_CACHE["at"] = stamp
    return mobile


async def show_sessions(chat, ctx, edit=False):
    tg = int(ctx.user_data.get("tg_id") or 0)
    rows = await db_list_sessions(tg)
    active = await db_active_session(tg)
    active_id = active["id"] if active else None
    lines = ["🔑 <b>Sessions</b>", ""]
    buttons = []
    if not rows:
        lines.append("No sessions yet. Add your BigBasket account with OTP.")
    for s in rows:
        mark = "✅" if s["id"] == active_id else "•"
        lines.append(f"{mark} {esc(s.get('label') or s.get('mobile'))} — {esc(s.get('mobile'))}")
        label = ("✅ " if s["id"] == active_id else "Use: ") + str(s.get("label") or s.get("mobile") or s["id"])
        buttons.append(
            [
                InlineKeyboardButton(f"{label[:40]}", callback_data=f"sess:use:{s['id']}"),
                InlineKeyboardButton("📤", callback_data=f"se:exp:{s['id']}"),
                InlineKeyboardButton("♻️", callback_data=f"se:ref:{s['id']}"),
                InlineKeyboardButton("🗑", callback_data=f"sess:delask:{s['id']}"),
            ]
        )
    buttons.append(
        [
            InlineKeyboardButton("➕ Add new session", callback_data="sess:new"),
            InlineKeyboardButton("📋 Paste login JSON", callback_data="sess:paste"),
        ]
    )
    if os.path.exists(TEMPLATE_FILE):
        claimed = False
        mobile = await _seed_mobile()
        if mobile:
            mine = any(s.get("mobile") == mobile for s in rows)
            try:
                claimed = await db_mobile_claimed(mobile) and not mine
            except Exception:
                claimed = False
        if not claimed:
            buttons.append(
                [InlineKeyboardButton("📥 Claim existing session", callback_data="sess:claim")]
            )
    buttons.append([InlineKeyboardButton("⬅️ Menu", callback_data="m:menu")])
    text = "\n".join(lines)
    kb = InlineKeyboardMarkup(buttons)
    if edit:
        await safe_edit(chat, text, kb, "HTML")
    else:
        await chat.reply_text(text, reply_markup=kb, parse_mode="HTML")


async def claim_existing(chat, ctx):
    tg = int(ctx.user_data.get("tg_id") or 0)
    if not os.path.exists(TEMPLATE_FILE):
        await chat.reply_text("No existing session file found.")
        return
    try:
        with open(TEMPLATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        client = await asyncio.to_thread(
            BigBasket,
            session_data={
                "cookies": data.get("cookies") or {},
                "device_id": data.get("device_id"),
                "bucket": data.get("bucket"),
            },
            persist=False,
        )
        p = await call(client.member_details)
    except Exception as e:
        await chat.reply_text(f"⚠️ Could not read existing session: {err_text(e)}")
        return
    mobile = p.get("mobile_number") or "unknown"
    mine = [s for s in await db_list_sessions(tg) if s.get("mobile") == mobile]
    if not mine and await db_mobile_claimed(mobile):
        await chat.reply_text("⚠️ That session is already claimed by another Telegram user.")
        return
    sid = await db_add_session(
        tg,
        f"{p.get('first_name') or 'BigBasket'} · {mobile}",
        mobile,
        client.cookies,
        client.device_id,
        client.bucket,
    )
    CLIENTS[(tg, sid)] = client
    ctx.user_data["sid"] = sid
    ctx.user_data.pop("state", None)
    await chat.reply_text(
        "✅ Existing session claimed.\n\n" + profile_text(p),
        reply_markup=menu_kb(),
        parse_mode="HTML",
    )


async def start_login(chat, ctx, edit=False):
    ctx.user_data["state"] = "login_mobile"
    ctx.user_data.pop("login_client", None)
    text = (
        "🔑 Login / signup\n\nSend your 10-digit BigBasket mobile number. "
        "New numbers are registered automatically."
    )
    if edit:
        try:
            await chat.edit_text(text, reply_markup=back_kb("m:sessions"))
            return
        except Exception:
            pass
    await chat.reply_text(text)


async def start_login_json(chat, ctx, edit=False):
    ctx.user_data["state"] = "login_json"
    text = (
        "📋 Paste login JSON\n\nSend the full JSON from the app login response "
        "(bbAuthToken, mId, bbVisitorId, csrfToken, customerHash)."
    )
    if edit:
        try:
            await chat.edit_text(text, reply_markup=back_kb("m:sessions"))
            return
        except Exception:
            pass
    await chat.reply_text(text)


async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    try:
        bb = await get_api(ctx)
        p = await call(bb.member_details)
    except Exception:
        p = None
    name = (p or {}).get("first_name") or "there"
    text = (
        "🛍 <b>BigBasket</b>  ·  <i>Shopping made simpler</i>\n\n"
        f"Welcome, <b>{esc(name)}</b>!\n"
        "Search products, manage your cart, choose a delivery slot, "
        "and keep track of your orders from one place.\n\n"
        "Select an action below to get started."
    )
    if not p:
        text += (
            "\n\n🔐 <b>First step:</b> connect your BigBasket account "
            "using <b>Sessions</b> below."
        )
    await update.message.reply_text(text, reply_markup=menu_kb(), parse_mode="HTML")

async def cmd_menu(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    ctx.user_data.pop("state", None)
    await update.message.reply_text("🛍 <b>BigBasket</b>\nChoose an action:", reply_markup=menu_kb(), parse_mode="HTML")


async def cmd_id(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    await update.message.reply_text(
        f"Your chat id: <code>{update.effective_user.id}</code>", parse_mode="HTML"
    )


async def cmd_search(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    query = " ".join(getattr(ctx, "args", None) or []).strip()
    if not query:
        ctx.user_data["state"] = "search"
        await update.message.reply_text(
            "🔍 Send a product name (e.g. “amul milk”) or a BigBasket product link."
        )
        return
    await show_search(update.message, ctx, query, 1)


async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    await update.message.reply_text(
        "Commands:\n"
        "/start — menu\n"
        "/search <name> — find products\n"
        "/cart — live BigBasket cart\n"
        "/orders — your recent orders\n"
        "/profile — account details\n"
        "/login — login or add a session\n"
        "/signup — same OTP flow\n"
        "/cancel — stop the step you are in\n"
        "/help — this list\n\n"
        "Search: send a product name or a BigBasket /pd/ link.\n"
        "Sessions: paste the login JSON, or send an exported session .json file.\n"
        "Checkout: address → slot → live UPI QR."
    )


def new_web_token(data):
    if len(WEB_TOKENS) > 300:
        for k in list(WEB_TOKENS)[:100]:
            WEB_TOKENS.pop(k, None)
    token = secrets.token_urlsafe(8)
    WEB_TOKENS[token] = data
    return token


async def show_search(chat, ctx, query, page, edit=False):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    page = max(1, int(page))
    tg = int(ctx.user_data.get("tg_id") or 0)
    status = None
    if not edit:
        status = await chat.reply_text(f"🔍 Searching “{esc(query)}”…", parse_mode="HTML")
    try:
        items, total, npages = await call(bb.search_page, query, page, 12)
    except Exception as e:
        log.exception("search failed")
        msg = f"⚠️ Search failed: {err_text(e)}"
        target = chat if edit else status
        if target is not None:
            await safe_edit(target, msg)
        else:
            await chat.reply_text(msg)
        return
    if not items:
        msg = "😕 No products found. Try different keywords."
        target = chat if edit else status
        if target is not None:
            await safe_edit(target, msg)
        else:
            await chat.reply_text(msg)
        return
    ctx.user_data["search"] = {"q": query, "page": page}
    sid = ctx.user_data.get("sid")
    token = new_web_token(
        {
            "kind": "search",
            "tg": tg,
            "sid": sid,
            "q": query,
            "limit": 12,
        }
    )
    pref = f"/{sid}" if sid else ""
    url = f"{WEB_URL_BASE}{pref}/search?t={urllib.parse.quote(token)}"
    found = total or len(items)
    pages_note = f" · {npages} pages" if npages > 1 else ""
    text = (
        f"🔍 <b>{esc(query)}</b> — {found} results{pages_note}\n\n"
        "Open the list to browse and add to cart:"
    )
    kb = InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🛍 Browse products", url=url)],
            [InlineKeyboardButton("🛒 Cart", callback_data="m:cart")],
        ]
    )
    full = text + f"\n{url}"
    target = chat if edit else status
    if target is not None:
        await safe_edit(target, full, kb, "HTML", True)
    else:
        await show_msg(chat, full, kb, html=True, preview=True)


async def default_address_id(bb):
    try:
        addrs = await call(bb.addresses)
    except Exception:
        addrs = []
    if not addrs:
        return None, []
    cur = next((a for a in addrs if a.get("is_default")), addrs[0])
    return cur.get("id"), addrs


async def show_cart(chat, ctx, edit=False):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    default_id, addrs = await default_address_id(bb)
    addr_id = ctx.user_data.get("addr_id")
    valid = {str(a.get("id")) for a in addrs}
    if not addr_id or str(addr_id) not in valid:
        addr_id = default_id
        if addr_id:
            ctx.user_data["addr_id"] = addr_id
    if not addr_id:
        await show_msg(
            chat,
            "📍 You have no delivery address. Add one first.",
            InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("➕ Add address", callback_data="ad:new")],
                    [InlineKeyboardButton("⬅️ Menu", callback_data="m:menu")],
                ]
            ),
            edit=edit,
        )
        return
    try:
        d = await call(bb.checkout, addr_id)
    except Exception as e:
        await show_msg(
            chat, f"⚠️ Cart unavailable: {err_text(e)}", edit=edit
        )
        return
    ctx.user_data["po"] = d.get("po_id")
    items = d.get("items_detail") or []
    summ = d.get("c_summary") or {}
    if not items:
        ctx.user_data.pop("cart_items", None)
        await show_msg(chat, "🛒 Your cart is empty.", menu_kb(), edit=edit)
        return
    lines = ["🛒 <b>Your live cart</b>", ""]
    rows = []
    shown = 0
    for it in items:
        if shown >= 20:
            lines.append(f"… and {len(items) - shown} more item(s)")
            break
        lines.append(
            f"• {esc(it['name'])} ({esc(it['weight'])}) ×{it['qty']} — {rupee(it['price']*it['qty'])}"
        )
        rows.append(
            [
                InlineKeyboardButton("➖", callback_data=f"cq:{it['id']}:dec"),
                InlineKeyboardButton(f"{it['name'][:16]}", callback_data="noop"),
                InlineKeyboardButton("➕", callback_data=f"cq:{it['id']}:inc"),
                InlineKeyboardButton("🗑", callback_data=f"cq:{it['id']}:del"),
            ]
        )
        shown += 1
    lines += [
        "",
        f"Items: {summ.get('num_items', len(items))}",
        f"Basket: {rupee(summ.get('total', 0))}",
    ]
    ctx.user_data["cart_items"] = [
        {"id": it["id"], "qty": it.get("qty") or 1} for it in items
    ]
    rows.append(
        [InlineKeyboardButton("🗑 Remove all items", callback_data="cc:clear")]
    )
    rows.append(
        [
            InlineKeyboardButton("✅ Checkout", callback_data="co:start"),
            InlineKeyboardButton("🏠 Menu", callback_data="m:menu"),
        ]
    )
    text = "\n".join(lines)
    kb = InlineKeyboardMarkup(rows)
    if edit:
        await safe_edit(chat, text, kb, "HTML")
    else:
        await chat.reply_text(text, reply_markup=kb, parse_mode="HTML")


async def show_addresses(chat, ctx, edit=False):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    try:
        addrs = await call(bb.addresses)
    except SessionExpired:
        await chat.reply_text(
            "🔑 BigBasket logged you out on their side (session revoked).\n\n"
            "Run /login to sign in again — your saved addresses will be back.",
            reply_markup=no_session_kb(),
        )
        return
    except Exception as e:
        await chat.reply_text(f"⚠️ Could not load addresses: {err_text(e)}")
        return
    rows = []
    lines = ["📍 <b>Delivery addresses</b>", ""]
    if not addrs:
        lines.append("No addresses found.")
    for a in addrs:
        aid = str(a.get("id"))
        nick = a.get("nick") or a.get("area") or aid
        area = ", ".join(x for x in [a.get("address1"), a.get("area")] if x)
        contact_name = " ".join(
            x for x in [(a.get("first_name") or "").strip(), (a.get("last_name") or "").strip()] if x
        )
        contact = " · ".join(x for x in [contact_name, a.get("contact_no")] if x)
        flags = []
        if a.get("is_current_delivery"):
            flags.append("✅ current")
        if a.get("is_default"):
            flags.append("default")
        lines.append(
            f"<b>{esc(nick)}</b> — {esc(area)} {esc(a.get('pin'))}"
            + (f"\n   📞 {esc(contact)}" if contact else "")
            + (f"\n   {' · '.join(flags)}" if flags else "")
        )
        row = []
        if not a.get("is_current_delivery"):
            row.append(InlineKeyboardButton("✅ Use", callback_data=f"ad:use:{aid}"))
        row.append(InlineKeyboardButton("🗑 Remove", callback_data=f"ad:del:{aid}"))
        rows.append(row)
    rows.append([InlineKeyboardButton("➕ Add new address", callback_data="ad:new")])
    rows.append([InlineKeyboardButton("⬅️ Menu", callback_data="m:menu")])
    text = "\n".join(lines)
    kb = InlineKeyboardMarkup(rows)
    if edit:
        await safe_edit(chat, text, kb, "HTML")
    else:
        await chat.reply_text(text, reply_markup=kb, parse_mode="HTML")


async def begin_checkout(chat, ctx, edit=False):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    addr_id = ctx.user_data.get("addr_id")
    if not addr_id:
        addr_id, addrs = await default_address_id(bb)
        if not addr_id:
            await show_msg(
                chat,
                "📍 Add an address first.",
                back_kb("m:addr"),
                edit=edit,
            )
            return
        ctx.user_data["addr_id"] = addr_id
    try:
        d = await call(bb.checkout, addr_id)
    except Exception as e:
        await show_msg(chat, f"⚠️ Checkout failed: {err_text(e)}", edit=edit)
        return
    po = d.get("po_id")
    items = d.get("items_detail") or []
    if not items:
        await show_msg(chat, "🛒 Your cart is empty.", menu_kb(), edit=edit)
        return
    ctx.user_data["po"] = po
    try:
        sh = await call(bb.shipment, po)
        slots = bb.available_slots(sh)
    except Exception as e:
        await show_msg(chat, f"⚠️ Slots failed: {err_text(e)}", edit=edit)
        return
    if not slots:
        await show_msg(
            chat,
            "😕 No delivery slots available right now.",
            back_kb("m:cart"),
            edit=edit,
        )
        return
    ctx.user_data["slots"] = slots
    summ = d.get("c_summary") or {}
    lines = [
        "🚚 <b>Choose a delivery slot</b>",
        "",
        f"Basket: {rupee(summ.get('total', 0))} · {summ.get('num_items', len(items))} item(s)",
        "",
    ]
    rows = []
    for idx, s in enumerate(slots[:12]):
        lines.append(
            f"{idx+1}. {esc(s.get('day'))} {esc(s.get('label'))} — {esc(s.get('date'))}"
        )
        if idx % 2 == 0:
            rows.append([])
        rows[-1].append(InlineKeyboardButton(f"{idx+1}", callback_data=f"sl:{idx}"))
    rows.append([InlineKeyboardButton("⬅️ Cart", callback_data="m:cart")])
    await show_msg(
        chat,
        "\n".join(lines),
        InlineKeyboardMarkup(rows),
        html=True,
        edit=edit,
    )


def voucher_state(summ):
    vd = (summ or {}).get("voucher_details") or {}
    try:
        val = float(vd.get("value") or 0)
    except Exception:
        val = 0.0
    on = str(vd.get("state") or "").lower() == "on" and val > 0
    return (vd if on else {}), val


def voucher_rows(vl):
    items = []
    for key in ("vouchers", "voucher_list", "available_vouchers", "list"):
        v = (vl or {}).get(key)
        if isinstance(v, list) and v:
            items = v
            break
    rows, lines = [], []
    for v in items[:8]:
        code = str(v.get("voucher_code") or v.get("evoucher_code") or v.get("code") or "")
        if not code:
            continue
        title = (
            v.get("title")
            or v.get("desc")
            or v.get("description")
            or v.get("display_value")
            or "Voucher"
        )
        rows.append(
            [
                InlineKeyboardButton(
                    f"{str(title)[:28]} · {code}"[:60], callback_data=f"vc:use:{code}"
                )
            ]
        )
        lines.append(f"• <b>{esc(code)}</b> — {esc(str(title))}")
    return rows, lines


async def render_checkout(chat, ctx, edit=False):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    po = ctx.user_data.get("po")
    slot = ctx.user_data.get("slot")
    if not (po and slot):
        await show_msg(
            chat,
            "⌛ Checkout expired. Start again from your cart.",
            back_kb("m:cart"),
            edit=edit,
        )
        return
    try:
        summ = await call(bb.summary, po)
    except Exception as e:
        await show_msg(chat, f"⚠️ Summary failed: {err_text(e)}", edit=edit)
        return
    try:
        fc = await call(bb.freecash_offers, po) or {}
    except Exception:
        fc = {}
    offers = []
    for o in fc.get("freecash_info") or []:
        try:
            amt = float(o.get("amount") or 0)
        except Exception:
            continue
        if o.get("unlocked") and amt > 0:
            o = dict(o)
            o["amount"] = amt
            offers.append(o)

    def applied_fc(s):
        return [
            o
            for o in (s.get("offers") or {}).get("list") or []
            if o.get("applied") and o.get("type") == "freecash"
        ]

    vd_on, _ = voucher_state(summ)
    if offers and not applied_fc(summ) and not vd_on:
        best = max(offers, key=lambda o: o["amount"])
        try:
            summ = await call(bb.apply_freecash, po, best.get("campaign_id"))
        except Exception:
            pass
    jd = summ.get("juspay_details") or {}
    if not jd.get("signature"):
        await show_msg(chat, "⚠️ Payment session unavailable. Try again.", edit=edit)
        return
    ctx.user_data["jd"] = jd
    items = summ.get("items") or []
    lines = [
        "🧾 <b>Order summary</b>",
        "",
        f"PO: <code>{po}</code>",
        f"Slot: {esc(slot.get('day'))} {esc(slot.get('label'))} — {esc(slot.get('date'))}",
        "",
    ]
    for it in items[:20]:
        lines.append(
            f"• {esc(it.get('description'))} ×{it.get('qty')} — {rupee(float(it.get('sp') or 0)*float(it.get('qty') or 1))}"
        )
    od = summ.get("order_details") or {}
    payable = od.get("final_total_with_charges")
    if payable is None:
        payable = summ.get("total_with_charges")
    vd_on, vd_val = voucher_state(summ)
    fc_applied = applied_fc(summ)
    lines += [
        "",
        f"Basket: {rupee(summ.get('basket_value'))}",
        f"Charges: {rupee(summ.get('total_charges'))}",
    ]
    if vd_on:
        lines.append(f"🎟️ Voucher ({esc(vd_on.get('evoucher_code'))}): −{rupee(vd_val)}")
    if fc_applied:
        fc_sum = sum(float(o.get("amount") or 0) for o in fc_applied)
        lines.append(f"💸 Freecash: −{rupee(fc_sum)}")
    lines.append(f"<b>Total: {rupee(payable)}</b>")
    if offers and not fc_applied and not vd_on:
        best_amt = max(o["amount"] for o in offers)
        lines.append(f"💸 Freecash: {rupee(best_amt)} available (couldn't auto-apply)")
    kb = InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("📲 Pay via UPI QR", callback_data="pay:upi")],
            [InlineKeyboardButton("💳 View live payment methods", callback_data="pay:methods")],
            [InlineKeyboardButton("🎟️ Apply vouchers", callback_data="vc:list")],
            [InlineKeyboardButton("⬅️ Cart", callback_data="m:cart")],
        ]
    )
    if edit:
        await safe_edit(chat, "\n".join(lines), kb, "HTML")
    else:
        await chat.reply_text("\n".join(lines), reply_markup=kb, parse_mode="HTML")


async def after_slot(chat, ctx, idx):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    slots = ctx.user_data.get("slots") or []
    if idx >= len(slots) or not ctx.user_data.get("po"):
        await show_msg(
            chat,
            "⌛ Slot expired. Start again from your cart.",
            back_kb("m:cart"),
            edit=True,
        )
        return
    ctx.user_data["slot"] = slots[idx]
    await render_checkout(chat, ctx, edit=True)


async def start_upi(chat, ctx):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    po = ctx.user_data.get("po")
    jd = ctx.user_data.get("jd")
    slot = ctx.user_data.get("slot")
    if not (po and jd and slot):
        await chat.reply_text(
            "⌛ Checkout expired. Start again from your cart.",
            reply_markup=back_kb("m:cart"),
        )
        return
    status_msg = await chat.reply_text("⏳ Creating your order and UPI QR…")
    try:
        res = await call(bb.begin_upi, po, jd, slot)
    except Exception as e:
        await safe_edit(status_msg, f"⚠️ Payment setup failed: {err_text(e)}")
        return
    ctx.user_data["pay"] = res
    tg = int(ctx.user_data.get("tg_id") or 0)
    await db_add_order(
        tg,
        ctx.user_data.get("sid"),
        order_id=res.get("order_id"),
        order_number=res.get("order_number"),
        po=po,
        amount=res.get("amount"),
        txn_id=res.get("txn_id"),
        status=res.get("status"),
        jd=jd,
        token=res.get("token"),
    )
    lines = [
        "📲 <b>Pay for your BigBasket order</b>",
        "",
        f"Order: <code>{esc(res.get('order_number') or res.get('order_id'))}</code>",
        f"Amount: <b>{rupee(res.get('amount'))}</b>",
        f"UPI txn: <code>{esc(res.get('txn_id'))}</code>",
    ]
    kb = InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("✅ I've paid / check status", callback_data="pay:check")],
            [InlineKeyboardButton("❌ Cancel", callback_data="pay:cancel")],
        ]
    )
    uri = (res.get("uri") or "").strip()
    if not uri:
        try:
            await status_msg.delete()
        except Exception:
            pass
        await chat.reply_text(
            "\n".join(lines)
            + "\n\nThe payment gateway did not return a UPI link. Tap “check status” "
            "first; if it stays unpaid, cancel and try again.",
            reply_markup=kb,
            parse_mode="HTML",
        )
        return
    try:
        qr = segno.make(uri, error="m")
        buf = io.BytesIO()
        qr.save(buf, kind="png", scale=9, border=2)
        buf.seek(0)
        await chat.reply_photo(
            photo=InputFile(buf, filename="bb_upi_qr.png"),
            caption="\n".join(lines) + "\n\nScan with any UPI app. Pay within 10 minutes.",
            reply_markup=kb,
            parse_mode="HTML",
        )
    except Exception:
        await chat.reply_text(
            "\n".join(lines) + f"\n\nUPI link:\n<code>{esc(uri)}</code>",
            reply_markup=kb,
            parse_mode="HTML",
        )
    finally:
        try:
            await status_msg.delete()
        except Exception:
            pass


async def poll_payment(chat, ctx, q=None):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    res = ctx.user_data.get("pay")
    if not res:
        await chat.reply_text("No payment in progress.", reply_markup=menu_kb())
        return
    jd = ctx.user_data.get("jd") or {}
    try:
        st = await call(bb.payment_status, jd, res.get("token"))
    except Exception as e:
        await chat.reply_text(f"⚠️ Status check failed: {err_text(e)}")
        return
    status = (st.get("status") or "").upper()
    status_line = f"Payment status: <b>{esc(status or 'UNKNOWN')}</b>"
    on_qr = False
    if q is not None and getattr(q.message, "photo", None):
        try:
            base = re.sub(
                r"\n\nPayment status:.*$", "", q.message.caption or "", flags=re.S
            )
            await q.edit_message_caption(
                caption=base + "\n\n" + status_line, parse_mode="HTML"
            )
            on_qr = True
        except Exception:
            on_qr = False
    if not on_qr:
        await chat.reply_text(status_line, parse_mode="HTML")
    tg = int(ctx.user_data.get("tg_id") or 0)
    if status in ("CHARGED", "SUCCESS", "CAPTURED", "AUTHORIZED", "AUTHORISING", "PENDING_VBV"):
        if status in ("CHARGED", "SUCCESS", "CAPTURED"):
            v = None
            ps = ""
            for attempt in range(3):
                if attempt:
                    hint = await chat.reply_text(
                        f"⏳ BB is settling the payment… retry {attempt + 1}/3"
                    )
                    await asyncio.sleep(4)
                    try:
                        await hint.delete()
                    except Exception:
                        pass
                try:
                    v = await call(
                        bb.validate_payment, [res.get("order_id")], jd.get("bb_txn_id")
                    )
                except Exception as e:
                    if attempt == 2:
                        await chat.reply_text(f"⚠️ Validation failed: {err_text(e)}")
                        return
                    continue
                pd = v.get("payment_details") or {}
                ps = (pd.get("payment_status") or pd.get("status") or "").lower()
                if ps in ("success", "paid", "charged"):
                    break
            await db_update_order(tg, res.get("order_id"), status=ps or "PAID")
            if ps in ("success", "paid", "charged"):
                ctx.user_data.pop("pay", None)
                await chat.reply_text(
                    f"✅ <b>Payment successful</b>\n"
                    f"Order {esc(res.get('order_number') or res.get('order_id'))} is placed.",
                    parse_mode="HTML",
                    reply_markup=menu_kb(),
                )
            else:
                note = (v or {}).get("order_placement_dialog_message") or ""
                line = f"Payment status: <b>{esc(ps or 'unknown')}</b>"
                if note:
                    line += f"\n{esc(note)}"
                await chat.reply_text(
                    line,
                    parse_mode="HTML",
                    reply_markup=InlineKeyboardMarkup(
                        [[InlineKeyboardButton("🔄 Check again", callback_data="pay:check")]]
                    ),
                )
            return
        if not on_qr:
            await chat.reply_text(
                "Payment is still processing. Wait a few seconds, then check again."
            )
        return
    if status in ("FAILED", "DECLINED", "CANCELLED", "EXPIRED"):
        await db_update_order(tg, res.get("order_id"), status=status)
        await chat.reply_text(
            "❌ Payment did not go through. You can retry from checkout.",
            reply_markup=menu_kb(),
        )
        return
    if not on_qr:
        await chat.reply_text(
            "Still pending. Complete the payment in your UPI app, then check again."
        )


async def show_live_methods(chat, ctx, edit=False, back="m:menu"):
    bb = await require_api(chat, ctx)
    if not bb:
        return
    jd = ctx.user_data.get("jd")
    if jd and jd.get("signature"):
        try:
            pre = await call(bb.pre_init)
            methods = await call(bb.saved_methods, jd, pre)
            groups = bb.group_methods(methods)
        except Exception as e:
            groups = []
            log.warning("saved methods: %s", e)
        if groups:
            lines = ["💳 <b>Payment methods</b>", ""]
            for g in groups[:24]:
                lines.append(
                    f"• <b>{esc(g['name'])}</b> — {esc(g['type'])}"
                    + (f" ({esc(g['desc'])})" if g.get("desc") else "")
                )
            lines += ["", "UPI QR is generated live at checkout."]
            await show_msg(
                chat, "\n".join(lines), back_kb(back), html=True, edit=edit
            )
            return
    mpm = {}
    try:
        mpm = await call(bb.mpm)
    except Exception:
        mpm = {}
    pms = mpm.get("paymentMethods") or []
    found = []
    seen = set()
    for m in pms:
        refs = []
        for g in m.get("supported_gateways") or []:
            refs += g.get("supported_reference_ids") or []
        if refs and "bigbasket_b2c_checkout" not in refs:
            continue
        name = m.get("nick_name") or m.get("payment_method") or m.get("payment_method_type")
        ptype = (m.get("payment_method_type") or "").upper()
        key = (ptype, name)
        if not name or key in seen:
            continue
        seen.add(key)
        found.append((ptype, name, m.get("description") or ""))
    order = {"UPI": 0, "WALLET": 1, "CARD": 2, "NB": 3, "CASH": 4, "CONSUMER_FINANCE": 5}
    found.sort(key=lambda x: (order.get(x[0], 9), x[1]))
    rows = [
        f"• <b>{esc(n)}</b> — {esc(t)}" + (f" ({esc(d)})" if d else "")
        for t, n, d in found
    ]
    if rows:
        text = (
            "💳 <b>Payment methods</b>\n\n"
            + "\n".join(rows[:30])
            + "\n\nUPI QR is generated live per order."
        )
    else:
        text = "Payment methods are loaded live at checkout, after choosing a slot."
    await show_msg(chat, text, back_kb(back), html=True, edit=edit)


async def show_orders(chat, ctx, edit=False):
    tg = int(ctx.user_data.get("tg_id") or 0)
    rows = await db_list_orders(tg, 15)
    if not rows:
        await show_msg(chat, "📦 No orders yet.", menu_kb(), edit=edit)
        return
    lines = ["📦 <b>Recent orders</b>", ""]
    kb_rows = []
    for r in rows:
        lines.append(
            f"• <code>{esc(r.get('order_number') or r.get('order_id'))}</code> — "
            f"{rupee(r.get('amount'))} — {esc(r.get('status'))}"
        )
        kb_rows.append(
            [
                InlineKeyboardButton(f"🔄 {r.get('order_number') or r.get('order_id')}", callback_data=f"ord:ref:{r.get('order_id')}"),
                InlineKeyboardButton("🗺", callback_data=f"ord:track:{r.get('order_id')}"),
            ]
        )
    kb_rows.append([InlineKeyboardButton("⬅️ Menu", callback_data="m:menu")])
    text = "\n".join(lines)
    kb = InlineKeyboardMarkup(kb_rows)
    if edit:
        await safe_edit(chat, text, kb, "HTML")
    else:
        await chat.reply_text(text, reply_markup=kb, parse_mode="HTML")


async def refresh_order(chat, ctx, order_id):
    tg = int(ctx.user_data.get("tg_id") or 0)
    rec = await db_get_order(tg, order_id)
    if not rec:
        await chat.reply_text("Order not found.")
        return
    try:
        jd = json.loads(rec["jd"]) if rec.get("jd") else {}
    except Exception:
        jd = {}
    token = rec.get("token")
    if not jd.get("signature") or not token:
        await chat.reply_text("No live payment context stored for this order.")
        return
    bb = await require_api(chat, ctx)
    if not bb:
        return
    try:
        st = await call(bb.payment_status, jd, token)
    except Exception as e:
        await chat.reply_text(f"⚠️ Status check failed: {err_text(e)}")
        return
    status = (st.get("status") or "").upper()
    line = f"Order {esc(rec.get('order_number') or order_id)}\nStatus: <b>{esc(status or 'UNKNOWN')}</b>"
    if status in ("CHARGED", "SUCCESS", "CAPTURED"):
        try:
            v = await call(bb.validate_payment, [order_id], jd.get("bb_txn_id"))
            pd = v.get("payment_details") or {}
            line += f"\nPayment: {esc(pd.get('payment_status') or pd.get('status'))}"
            await db_update_order(
                tg, order_id, status=pd.get("payment_status") or pd.get("status") or "PAID"
            )
        except Exception as e:
            line += f"\nValidation failed: {err_text(e)}"
    await chat.reply_text(line, parse_mode="HTML")


async def on_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    bind(ctx, update)
    data = (q.data or "").strip()
    chat = q.message
    if data == "noop" or chat is None:
        try:
            await q.answer()
        except Exception:
            pass
        return
    try:
        await _callback_body(update, ctx, q, data, chat)
    except Exception:
        log.exception("callback %s failed", data)
        try:
            await chat.reply_text("⚠️ Something went wrong. Please try again.")
        except Exception:
            pass
    finally:
        try:
            await q.answer()
        except Exception:
            pass


async def _callback_body(update, ctx, q, data, chat):
    guard = ctx.user_data.setdefault("_cbt", {})
    now = time.time()
    for k in list(guard):
        if now - guard[k] > 5:
            guard.pop(k, None)
    if data.startswith(
        ("add:", "cc:", "pay:upi", "co:start", "sl:", "ad:delyes:", "sess:del")
    ):
        last = guard.get(data)
        if last and now - last < 1.2:
            return
    guard[data] = now
    if data == "m:menu":
        ctx.user_data.pop("state", None)
        await safe_edit(chat, "🛍 <b>BigBasket</b>\nChoose an action:", menu_kb(), "HTML")
    elif data == "m:help":
        await safe_edit(
            chat,
            "<b>Quick help</b>\n\n"
            "🔎 Search — send a product name or BigBasket product link.\n"
            "🛒 Cart — review items and quantities.\n"
            "📍 Addresses — manage your delivery location.\n"
            "🧾 Checkout — choose an available delivery slot.\n"
            "📦 Orders — view and track recent orders.\n"
            "🔐 Sessions — add, switch, or remove accounts.\n\n"
            "Use /cancel to stop the current step.",
            back_kb(),
            "HTML",
        )
    elif data == "m:sessions":
        await show_sessions(chat, ctx, edit=True)
    elif data == "sess:new":
        await start_login(chat, ctx, edit=True)
    elif data == "sess:paste":
        await start_login_json(chat, ctx, edit=True)
    elif data == "sess:claim":
        await claim_existing(chat, ctx)
    elif data.startswith("se:exp:"):
        sid = int(data.split(":")[2])
        tg = int(ctx.user_data.get("tg_id") or 0)
        try:
            await q.answer("Exporting…")
        except Exception:
            pass
        row = await db_get_session(tg, sid)
        if not row:
            await chat.reply_text("Session not found.")
            return
        try:
            ck = json.loads(row["cookies"])
        except Exception:
            ck = {}
        payload = session_export_payload(row, ck)
        try:
            await send_session_file(
                chat,
                payload,
                row,
                "🔑 Session JSON for "
                f"{esc(row.get('label') or row.get('mobile') or sid)}\n"
                "Re-import: /login → paste this file's contents.\n"
                "Tap 🔄 in Sessions first if you want fresh cookies.",
            )
        except Exception as e:
            await chat.reply_text(f"⚠️ Export failed: {err_text(e)}")
        return
    elif data.startswith("se:ref:"):
        sid = int(data.split(":")[2])
        tg = int(ctx.user_data.get("tg_id") or 0)
        try:
            await q.answer("Refreshing…")
        except Exception:
            pass
        row = await db_get_session(tg, sid)
        if not row:
            await chat.reply_text("Session not found.")
            return
        try:
            bb, _ = await _client_for(tg, sid)
            p = await call(bb.member_details)
        except Exception as e:
            await chat.reply_text(f"⚠️ Refresh failed (session may be dead): {err_text(e)}")
            return
        try:
            await db_update_session_cookies(tg, sid, bb.cookies)
        except Exception:
            pass
        row = dict(row)
        row["device_id"] = bb.device_id
        row["bucket"] = bb.bucket
        payload = session_export_payload(row, bb.cookies)
        name = " ".join(
            x for x in [(p or {}).get("first_name"), (p or {}).get("last_name")] if x
        ) or row.get("label") or row.get("mobile") or sid
        try:
            await send_session_file(
                chat,
                payload,
                row,
                f"♻️ Refreshed session JSON for {esc(name)}\n"
                "Cookies are current as of now (⚡ /login paste re-imports it).\n"
                "Keep it private — it signs in to your BigBasket account.",
            )
        except Exception as e:
            await chat.reply_text(f"⚠️ Export failed: {err_text(e)}")
        return
    elif data.startswith("sess:use:"):
        sid = int(data.split(":")[2])
        tg = int(ctx.user_data.get("tg_id") or 0)
        await persist_current(ctx)
        row = await db_get_session(tg, sid)
        if not row:
            await chat.reply_text("Session not found.")
            return
        await db_set_active(tg, sid)
        for k in ("po", "jd", "slot", "pay", "slots", "search", "cart_items"):
            ctx.user_data.pop(k, None)
        ctx.user_data["sid"] = sid
        bb = await get_api(ctx)
        p = await call(bb.member_details)
        await chat.reply_text(
            f"✅ Switched to {esc(row.get('label') or row.get('mobile'))}\n\n{profile_text(p)}",
            reply_markup=menu_kb(),
            parse_mode="HTML",
        )
    elif data.startswith("sess:delask:"):
        sid = int(data.split(":")[2])
        tg = int(ctx.user_data.get("tg_id") or 0)
        row = await db_get_session(tg, sid)
        label = (row or {}).get("label") or (row or {}).get("mobile") or str(sid)
        kb = InlineKeyboardMarkup(
            [
                [InlineKeyboardButton("🗑 Yes, remove session", callback_data=f"sess:del:{sid}")],
                [InlineKeyboardButton("↩️ Cancel", callback_data="m:sessions")],
            ]
        )
        await safe_edit(
            chat,
            f"Remove <b>{esc(label)}</b>?\nYou will need to log in again to restore it.",
            kb,
            "HTML",
        )
    elif data.startswith("sess:del:"):
        sid = int(data.split(":")[2])
        tg = int(ctx.user_data.get("tg_id") or 0)
        await persist_current(ctx)
        await db_delete_session(tg, sid)
        CLIENTS.pop((tg, sid), None)
        ctx.user_data.pop("sid", None)
        await show_sessions(chat, ctx, edit=True)
    elif data == "m:search":
        ctx.user_data["state"] = "search"
        await safe_edit(
            chat, "🔍 Send a product name (e.g. “amul milk”) or a BigBasket product link."
        )
    elif data == "m:cart":
        await show_cart(chat, ctx, edit=True)
    elif data == "m:addr":
        await show_addresses(chat, ctx, edit=True)
    elif data == "m:checkout":
        await begin_checkout(chat, ctx, edit=True)
    elif data == "m:pay":
        await show_live_methods(chat, ctx, edit=True)
    elif data == "m:profile":
        p = await get_profile(ctx)
        await safe_edit(chat, profile_text(p), back_kb("m:menu"), "HTML")
    elif data == "m:orders":
        await show_orders(chat, ctx, edit=True)
    elif data == "m:login":
        await start_login(chat, ctx, edit=True)
    elif data.startswith("add:"):
        bb = await require_api(chat, ctx)
        if not bb:
            return
        pid = data.split(":", 1)[1]
        p = await call(bb.product, pid) or {"id": pid}
        try:
            res = await call(bb.cart_add, p, 1)
        except Exception as e:
            await q.answer(f"Add failed: {err_text(e)}"[:200], show_alert=True)
            return
        if isinstance(res, dict) and (res.get("status") == "ERROR" or res.get("success") is False):
            msg = res.get("mesg") or res.get("message") or "Could not add item"
            await q.answer(str(msg)[:180], show_alert=True)
            return
        ctx.user_data.pop("po", None)
        ctx.user_data.pop("jd", None)
        await notify_added(chat, p)
    elif data.startswith("pg:"):
        s = ctx.user_data.get("search") or {}
        page = int(data.split(":")[1])
        if not s.get("q"):
            await q.answer("Search again", show_alert=True)
            return
        await show_search(chat, ctx, s["q"], page, edit=True)
    elif data == "cc:clear":
        items = ctx.user_data.get("cart_items") or []
        if not items:
            await q.answer("Cart is already empty", show_alert=True)
            return
        kb = InlineKeyboardMarkup(
            [
                [InlineKeyboardButton("✅ Yes, remove all", callback_data="cc:yes")],
                [InlineKeyboardButton("↩️ Cancel", callback_data="m:cart")],
            ]
        )
        text = f"🗑 Remove all {len(items)} item(s) from your cart?"
        await safe_edit(chat, text, kb)
    elif data == "cc:yes":
        bb = await require_api(chat, ctx)
        if not bb:
            return
        items = ctx.user_data.get("cart_items") or []
        if not items:
            await q.answer("Cart is already empty", show_alert=True)
            return
        failed = 0
        for it in items:
            try:
                await call(
                    bb.cart_decr,
                    {"id": it["id"]},
                    max(1, int(it.get("qty") or 1)),
                )
            except Exception:
                failed += 1
        ctx.user_data.pop("po", None)
        ctx.user_data.pop("jd", None)
        ctx.user_data.pop("cart_items", None)
        if failed:
            await chat.reply_text(f"⚠️ {failed} item(s) could not be removed.")
        await show_cart(chat, ctx, edit=True)
    elif data.startswith("cq:"):
        bb = await require_api(chat, ctx)
        if not bb:
            return
        _, pid, op = data.split(":")
        p = await call(bb.product, pid) or {"id": pid}
        qty = 0
        for item in ctx.user_data.get("cart_items") or []:
            if str(item.get("id")) == str(pid):
                try:
                    qty = max(1, int(item.get("qty") or 1))
                except Exception:
                    qty = 1
                break
        if not qty:
            try:
                info, _ = await call(bb.cart_summary)
                info = info or {}
                qty = int(info.get(pid) or info.get(str(pid)) or 1)
            except Exception:
                qty = 1
        try:
            if op == "inc":
                res = await call(bb.cart_add, p, 1)
                if isinstance(res, dict) and (
                    res.get("status") == "ERROR" or res.get("success") is False
                ):
                    await q.answer(str(res.get("mesg") or "Could not add")[:180], show_alert=True)
                    return
            elif op == "dec":
                if qty > 1:
                    await call(bb.cart_set, p, qty - 1)
                else:
                    await call(bb.cart_decr, p, 1)
            else:
                await call(bb.cart_decr, p, qty or 1)
        except Exception as e:
            await q.answer(f"Cart update failed: {err_text(e)}"[:200], show_alert=True)
            return
        ctx.user_data.pop("po", None)
        ctx.user_data.pop("jd", None)
        if op == "inc":
            await notify_added(chat, p)
        await show_cart(chat, ctx, edit=True)
    elif data == "co:start":
        await begin_checkout(chat, ctx)
    elif data == "ad:new":
        tg = int(ctx.user_data.get("tg_id") or chat_id_of(chat))
        sid = ctx.user_data.get("sid")
        if not sid:
            try:
                row = await db_active_session(tg)
                sid = row["id"] if row else None
            except Exception:
                sid = None
        t = new_web_token({"kind": "addr", "tg": tg, "sid": sid, "ptok": ""})
        pref = f"/{sid}" if sid else ""
        url = f"{WEB_URL_BASE}{pref}/addr?t={urllib.parse.quote(t)}"
        text = "\n".join(
            [
                "📍 <b>Add delivery address</b>",
                "",
                "Open the map, move the pin to your exact spot and save.",
                "The coordinates go straight to BigBasket.",
                "",
                url,
            ]
        )
        await show_msg(
            chat,
            text,
            InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("🗺 Open map", url=url)],
                    [
                        InlineKeyboardButton(
                            "✍️ Type pincode instead", callback_data="ad:manual"
                        )
                    ],
                    [InlineKeyboardButton("⬅️ Back", callback_data="m:addr")],
                ]
            ),
            html=True,
            edit=True,
            preview=True,
        )
    elif data == "ad:manual":
        ctx.user_data["state"] = "addr_pin"
        ctx.user_data.pop("addr_flow", None)
        await safe_edit(chat, "📍 Send the 6-digit pincode for the new address.")
    elif data.startswith("ad:use:"):
        bb = await require_api(chat, ctx)
        if not bb:
            return
        addr_id = data.split(":")[2]
        try:
            await call(bb.set_current_address, addr_id)
        except Exception as e:
            await q.answer(
                f"Switch failed: {err_text(e)}"[:200], show_alert=True
            )
            await show_addresses(chat, ctx, edit=True)
            return
        ctx.user_data["addr_id"] = addr_id
        ctx.user_data.pop("po", None)
        ctx.user_data.pop("jd", None)
        await q.answer("✅ Delivery address switched")
        await show_addresses(chat, ctx, edit=True)
    elif data.startswith("ad:del:"):
        addr_id = data.split(":")[2]
        await safe_edit(
            chat,
            f"Remove address <code>{esc(addr_id)}</code>? This cannot be undone.",
            InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("🗑 Yes, remove", callback_data=f"ad:delyes:{addr_id}")],
                    [InlineKeyboardButton("↩️ Cancel", callback_data="m:addr")],
                ]
            ),
            "HTML",
        )
    elif data.startswith("ad:delyes:"):
        bb = await require_api(chat, ctx)
        if not bb:
            return
        addr_id = data.split(":")[2]
        try:
            await call(bb.delete_address, addr_id)
        except Exception as e:
            await q.answer(
                f"Remove failed: {err_text(e)}"[:200], show_alert=True
            )
            await show_addresses(chat, ctx, edit=True)
            return
        if str(ctx.user_data.get("addr_id")) == addr_id:
            ctx.user_data.pop("addr_id", None)
            ctx.user_data.pop("po", None)
            ctx.user_data.pop("jd", None)
        await q.answer("🗑 Address removed")
        await show_addresses(chat, ctx, edit=True)
    elif data.startswith("ad:place:"):
        bb = await require_api(chat, ctx)
        if not bb:
            return
        idx = int(data.split(":")[2])
        flow = ctx.user_data.get("addr_flow") or {}
        preds = flow.get("preds") or []
        token = flow.get("token")
        if idx >= len(preds):
            await safe_edit(
                chat,
                "⌛ Place list expired. Start again.",
                back_kb("m:addr"),
            )
            return
        pr = preds[idx]
        status = await chat.reply_text("⏳ Checking that location…")
        try:
            det = await call(bb.place_details, pr.get("placeId"), token)
        except Exception as e:
            await safe_edit(status, f"⚠️ Place lookup failed: {err_text(e)}")
            return
        pin = ""
        for c in det.get("addressComponents") or []:
            if "POSTAL_CODE" in (c.get("types") or []):
                pin = c.get("longName") or ""
        lat = ((det.get("geometry") or {}).get("location") or {}).get("lat")
        lng = ((det.get("geometry") or {}).get("location") or {}).get("lng")
        flow.update(
            {
                "place": pr,
                "details": det,
                "pin": pin or flow.get("pin"),
                "lat": lat,
                "lng": lng,
                "area": pr.get("mainText") or pr.get("description"),
            }
        )
        ctx.user_data["addr_flow"] = flow
        ctx.user_data["state"] = "addr_house"
        await safe_edit(
            status,
            f"📍 {esc(pr.get('description'))}\nPincode: {esc(flow.get('pin'))}\n\n"
            "Send flat / house / building number.",
            parse_mode="HTML",
        )
    elif data.startswith("sl:"):
        await after_slot(chat, ctx, int(data.split(":")[1]))
    elif data == "pay:upi":
        await start_upi(chat, ctx)
    elif data == "pay:methods":
        await show_live_methods(chat, ctx, edit=True, back="m:cart")
    elif data == "vc:list":
        bb = await require_api(chat, ctx)
        if not bb:
            return
        po = ctx.user_data.get("po")
        if not po:
            await q.answer("Start checkout again", show_alert=True)
            return
        try:
            vl = await call(bb.voucher_list, po)
        except Exception as e:
            await q.answer(f"Vouchers failed: {err_text(e)}"[:200], show_alert=True)
            return
        rows, vlines = voucher_rows(vl)
        try:
            summ = await call(bb.summary, po)
        except Exception:
            summ = {}
        vd_on, vd_val = voucher_state(summ)
        lines = ["🎟️ <b>Vouchers</b>", ""]
        if vd_on:
            lines.append(
                f"Applied: <b>{esc(vd_on.get('evoucher_code'))}</b> (−{rupee(vd_val)})"
            )
            rows.append([InlineKeyboardButton("🗑 Remove voucher", callback_data="vc:rm")])
        if vlines:
            lines += [""] + vlines
        else:
            lines.append(esc(vl.get("msg") or "No vouchers available for this order."))
        rows.append([InlineKeyboardButton("✍️ Enter voucher code", callback_data="vc:code")])
        rows.append([InlineKeyboardButton("⬅️ Back to summary", callback_data="vc:back")])
        await safe_edit(chat, "\n".join(lines), InlineKeyboardMarkup(rows), "HTML")
    elif data.startswith("vc:use:"):
        bb = await require_api(chat, ctx)
        if not bb:
            return
        po = ctx.user_data.get("po")
        code = data.split(":", 2)[2]
        if not (po and code):
            await q.answer("Start checkout again", show_alert=True)
            return
        try:
            upd = await call(
                bb.apply_voucher,
                po,
                code,
                "apply",
                (ctx.user_data.get("jd") or {}).get("bb_txn_id"),
            )
        except Exception as e:
            await q.answer(f"Apply failed: {err_text(e)}"[:200], show_alert=True)
            return
        vd = upd.get("voucher_details") or {}
        if str(vd.get("state") or "").lower() == "on":
            await render_checkout(chat, ctx, edit=True)
            await q.answer(f"Voucher {vd.get('evoucher_code') or code} applied")
        else:
            await q.answer((vd.get("mesg") or "Voucher could not be applied")[:180], show_alert=True)
    elif data == "vc:rm":
        bb = await require_api(chat, ctx)
        if not bb:
            return
        po = ctx.user_data.get("po")
        if not po:
            await q.answer("Start checkout again", show_alert=True)
            return
        try:
            summ = await call(bb.summary, po)
        except Exception:
            summ = {}
        vd_on, _ = voucher_state(summ)
        code = vd_on.get("evoucher_code") or ""
        if not code:
            await q.answer("No voucher applied", show_alert=True)
            return
        try:
            await call(
                bb.apply_voucher,
                po,
                code,
                "remove",
                (ctx.user_data.get("jd") or {}).get("bb_txn_id"),
            )
        except Exception as e:
            await q.answer(f"Remove failed: {err_text(e)}"[:200], show_alert=True)
            return
        await render_checkout(chat, ctx, edit=True)
        await q.answer("Voucher removed")
    elif data == "vc:code":
        ctx.user_data["state"] = "voucher"
        await safe_edit(
            chat,
            "✍️ Send the voucher code as your next message.",
            back_kb("vc:back"),
        )
    elif data == "vc:back":
        ctx.user_data.pop("state", None)
        await render_checkout(chat, ctx, edit=True)
    elif data == "pay:check":
        await poll_payment(chat, ctx, q)
    elif data == "pay:cancel":
        ctx.user_data.pop("pay", None)
        await chat.reply_text(
            "Cancelled. Your pending order will expire automatically.", reply_markup=menu_kb()
        )
    elif data.startswith("ord:ref:"):
        await refresh_order(chat, ctx, data.split(":")[2])
    elif data.startswith("ord:track:"):
        oid = data.split(":")[2]
        tg = int(ctx.user_data.get("tg_id") or 0)
        rec = await db_get_order(tg, oid)
        try:
            await q.answer("Preparing link…")
        except Exception:
            pass
        if not rec:
            await chat.reply_text("Order not found.")
            return
        t = new_web_token(
            {"kind": "track", "tg": tg, "sid": ctx.user_data.get("sid"),
             "ptok": "", "order": oid}
        )
        pref = f"/{ctx.user_data.get('sid')}" if ctx.user_data.get("sid") else ""
        url = f"{WEB_URL_BASE}{pref}/track?t={urllib.parse.quote(t)}&order={oid}"
        kb = InlineKeyboardMarkup(
            [
                [InlineKeyboardButton("🗺 Open live tracking", url=url)],
                [InlineKeyboardButton("⬅️ Orders", callback_data="m:orders")],
            ]
        )
        await show_msg(
            chat,
            f"🗺 <b>Live tracking</b>\n"
            f"{esc(rec.get('order_number') or oid)}\n{url}",
            kb,
            html=True,
            edit=True,
            preview=True,
        )


async def handle_login_json(chat, ctx, text):
    """Add a session from pasted JSON or from an exported session file."""
    try:
        payload = json.loads(text)
    except Exception:
        await chat.reply_text("Send the full JSON object from the app login.")
        return
    if isinstance(payload, list) and payload:
        payload = payload[0]
    if not isinstance(payload, dict):
        await chat.reply_text("That file does not contain a login JSON object.")
        return
    seed = session_from_login(payload)
    if not seed:
        await chat.reply_text("That JSON is missing a valid bbAuthToken.")
        return
    status = await chat.reply_text("⏳ Verifying login…")
    try:
        temp = await asyncio.to_thread(BigBasket, session_data=seed, persist=False)
        p = await call(temp.member_details)
    except Exception as e:
        await safe_edit(status, f"⚠️ Login failed: {err_text(e)}")
        return
    p = p or {}
    tg = int(ctx.user_data.get("tg_id") or 0)
    mobile = (
        p.get("mobile_number") or seed.get("mobile") or payload.get("mobile") or "unknown"
    )
    label = (
        f"{p.get('first_name') or payload.get('firstName') or 'BigBasket'} · {mobile}"
    )
    sid = await db_add_session(
        tg, label, mobile, temp.cookies, temp.device_id, temp.bucket
    )
    CLIENTS[(tg, sid)] = temp
    ctx.user_data["sid"] = sid
    ctx.user_data.pop("state", None)
    ctx.user_data.pop("login_client", None)
    ctx.user_data.pop("otp", None)
    for key in ("po", "jd", "slot", "pay", "slots", "search", "cart_items"):
        ctx.user_data.pop(key, None)
    _SEED_CACHE["at"] = 0.0
    await safe_edit(
        status,
        "✅ Session added and activated.\n\n" + profile_text(p),
        menu_kb(),
        "HTML",
    )


async def on_document(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Accept the exported session .json — the round trip works both ways."""
    bind(ctx, update)
    chat = update.message
    doc = chat.document
    if doc is None:
        return
    name = (doc.file_name or "").lower()
    if not name.endswith(".json"):
        await chat.reply_text("Send /start to open the menu.")
        return
    if doc.file_size and doc.file_size > 200000:
        await chat.reply_text("That file is far too large to be a session JSON.")
        return
    try:
        tg_file = await doc.get_file()
        raw = await tg_file.download_as_bytearray()
        text = bytes(raw).decode("utf-8", "replace")
    except Exception as e:
        await chat.reply_text(f"⚠️ Could not read that file: {err_text(e)}")
        return
    ctx.user_data["state"] = "login_json"
    await handle_login_json(chat, ctx, text)


async def on_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    text = (update.message.text or "").strip()
    state = ctx.user_data.get("state")
    chat = update.message

    if state == "login_json":
        await handle_login_json(chat, ctx, text)
        return

    if state == "login_mobile":
        digits = "".join(ch for ch in text if ch.isdigit())
        if len(digits) != 10 or digits[0] not in "6789":
            await update.message.reply_text("Send a valid 10-digit mobile number.")
            return
        status = await update.message.reply_text("⏳ Sending OTP…")
        seed, dev, bucket = template_seed()
        try:
            temp = await asyncio.to_thread(
                BigBasket,
                session_data={"cookies": seed, "device_id": dev, "bucket": bucket},
                persist=False,
            )
            ref, _ = await call(temp.send_otp, digits)
        except Exception as e:
            await safe_edit(status, f"⚠️ OTP failed: {err_text(e)}")
            return
        ctx.user_data["login_client"] = temp
        ctx.user_data["otp"] = {"mobile": digits, "ref": ref}
        ctx.user_data["state"] = "login_otp"
        await safe_edit(status, "📩 Send the OTP you received.")
        return

    if state == "login_otp":
        otp = "".join(ch for ch in text if ch.isdigit())
        info = ctx.user_data.get("otp") or {}
        temp = ctx.user_data.get("login_client")
        if not temp or not info.get("mobile") or len(otp) < 4:
            await update.message.reply_text("Send the numeric OTP (or restart login).")
            return
        try:
            await call(temp.verify_otp, info["mobile"], otp, info.get("ref"))
            p = await call(temp.member_details)
        except Exception as e:
            await update.message.reply_text(f"⚠️ Login failed: {err_text(e)}")
            return
        tg = int(ctx.user_data.get("tg_id") or 0)
        mobile = p.get("mobile_number") or info["mobile"]
        label = f"{p.get('first_name') or 'BigBasket'} · {mobile}"
        sid = await db_add_session(
            tg, label, mobile, temp.cookies, temp.device_id, temp.bucket
        )
        CLIENTS[(tg, sid)] = temp
        ctx.user_data["sid"] = sid
        ctx.user_data.pop("state", None)
        ctx.user_data.pop("otp", None)
        ctx.user_data.pop("login_client", None)
        for k in ("po", "jd", "slot", "pay", "slots", "search", "cart_items"):
            ctx.user_data.pop(k, None)
        await update.message.reply_text(
            "✅ Session added and activated.\n\n" + profile_text(p),
            reply_markup=menu_kb(),
            parse_mode="HTML",
        )
        return

    if state == "addr_pin":
        pin = "".join(ch for ch in text if ch.isdigit())
        if len(pin) != 6:
            await update.message.reply_text("Send a valid 6-digit pincode.")
            return
        ctx.user_data["addr_flow"] = {"pin": pin}
        ctx.user_data["state"] = "addr_search"
        await update.message.reply_text(
            "Send the area / society / landmark name (e.g. “Connaught Place”)."
        )
        return

    if state == "addr_search":
        bb = await require_api(chat, ctx)
        if not bb:
            return
        flow = ctx.user_data.setdefault("addr_flow", {})
        status = await update.message.reply_text("⏳ Searching places…")
        try:
            preds, token = await call(bb.autocomplete, text)
        except Exception as e:
            await safe_edit(status, f"⚠️ Search failed: {err_text(e)}")
            return
        if not preds:
            await safe_edit(status, "No places found. Try a nearby landmark.")
            return
        flow["preds"] = preds
        flow["token"] = token
        rows = [
            [InlineKeyboardButton(p.get("description", "")[:60], callback_data=f"ad:place:{i}")]
            for i, p in enumerate(preds[:8])
        ]
        rows.append([InlineKeyboardButton("⬅️ Cancel", callback_data="m:addr")])
        await safe_edit(
            status, "Select the area:", InlineKeyboardMarkup(rows)
        )
        return

    if state == "addr_house":
        flow = ctx.user_data.get("addr_flow") or {}
        flow["house"] = text
        ctx.user_data["addr_flow"] = flow
        ctx.user_data["state"] = "addr_landmark"
        await update.message.reply_text("Send a landmark (or type - to skip).")
        return

    if state == "addr_landmark":
        flow = ctx.user_data.get("addr_flow") or {}
        flow["landmark"] = "" if text.strip() == "-" else text
        ctx.user_data["addr_flow"] = flow
        ctx.user_data["state"] = "addr_contact"
        await update.message.reply_text(
            "📞 Recipient for this address — send name and/or 10-digit phone\n"
            "(e.g. <code>Rahul 9876543210</code>), or <b>-</b> to use your account details.",
            parse_mode="HTML",
        )
        return

    if state == "addr_contact":
        bb = await require_api(chat, ctx)
        if not bb:
            return
        flow = ctx.user_data.get("addr_flow") or {}
        name, phone = parse_contact(text)
        p = await get_profile(ctx)
        if not name:
            name = " ".join(
                x for x in [p.get("first_name") or "", p.get("last_name") or ""] if x
            ).strip()
        if not phone:
            phone = p.get("mobile_number") or ""
        parts = name.split()
        payload = {
            "nick": (flow.get("area") or "Home").split(",")[0][:20],
            "first_name": parts[0] if parts else "",
            "last_name": " ".join(parts[1:]) if len(parts) > 1 else "",
            "contact_number": phone,
            "house_no": flow.get("house") or "",
            "apartment_name": flow.get("area") or "",
            "landmark": flow.get("landmark") or "",
            "pincode": flow.get("pin") or "",
            "area": flow.get("area") or "",
            "lat": flow.get("lat"),
            "lng": flow.get("lng"),
            "is_default": 0,
        }
        status = await update.message.reply_text("⏳ Saving address…")
        try:
            new = await call(bb.add_address, payload)
        except Exception as e:
            await safe_edit(status, f"⚠️ Save failed: {err_text(e)}")
            return
        addr_id = str(new.get("id") or "")
        try:
            for a in await call(bb.addresses):
                if a.get("is_current_delivery"):
                    addr_id = str(a.get("id"))
                    break
        except Exception:
            pass
        ctx.user_data.pop("addr_flow", None)
        ctx.user_data.pop("state", None)
        if addr_id:
            ctx.user_data["addr_id"] = addr_id
            ctx.user_data.pop("po", None)
            ctx.user_data.pop("jd", None)
        await safe_edit(
            status,
            f"✅ Address saved and set as current delivery address:\n"
            f"{esc(payload['house_no'])}, {esc(payload['area'])} — {esc(payload['pincode'])}\n"
            f"👤 {esc(name)} · 📞 {esc(phone)}",
            menu_kb(),
            "HTML",
        )
        return

    if state == "voucher":
        bb = await require_api(chat, ctx)
        if not bb:
            return
        po = ctx.user_data.get("po")
        code = text.strip().strip("\"'")
        if not po or not code:
            await update.message.reply_text(
                "Start checkout again.", reply_markup=back_kb("m:cart")
            )
            return
        ctx.user_data.pop("state", None)
        try:
            upd = await call(
                bb.apply_voucher,
                po,
                code,
                "apply",
                (ctx.user_data.get("jd") or {}).get("bb_txn_id"),
            )
        except Exception as e:
            await update.message.reply_text(f"⚠️ Apply failed: {err_text(e)}")
            return
        vd = upd.get("voucher_details") or {}
        if str(vd.get("state") or "").lower() == "on":
            await render_checkout(update.message, ctx)
        else:
            await update.message.reply_text(
                f"⚠️ {esc(vd.get('mesg') or 'Voucher could not be applied')}"
            )
        return

    if state == "search":
        ctx.user_data.pop("state", None)

    if "bigbasket.com/pd/" in text:
        bb = await require_api(chat, ctx)
        if not bb:
            return
        parsed = parse_bb_url(text)
        status = await update.message.reply_text("⏳ Fetching product…")
        if not parsed:
            await safe_edit(status, "Send a BigBasket product link like bigbasket.com/pd/…")
            return
        pid, hint = parsed
        try:
            p = await call(bb.product, pid)
            if not p and hint:
                items = await call(bb.search, hint, 1, 20)
                p = next((x for x in items if x["id"] == pid), None)
            if not p:
                p = await call(bb.product_from_url, pid)
        except Exception as e:
            log.exception("product link lookup failed")
            await safe_edit(status, f"⚠️ Product lookup failed: {err_text(e)}")
            return
        if not p:
            name = hint.title() if hint else f"Product {pid}"
            p = {
                "id": pid,
                "name": name,
                "brand": "",
                "weight": "",
                "price": None,
                "img": "",
            }
        caption = f"<b>{esc(p['name'])}</b>"
        meta = " ".join(x for x in (p.get("brand"), p.get("weight")) if x)
        if meta:
            caption += f"\n{esc(meta)}"
        if p.get("price") is not None:
            caption += f"\n⭐ {rupee(p['price'])}"
        kb = InlineKeyboardMarkup(
            [[InlineKeyboardButton("➕ Add to cart", callback_data=f"add:{p['id']}")]]
        )
        if p.get("img"):
            try:
                await status.delete()
            except Exception:
                pass
            try:
                await update.message.reply_photo(
                    photo=p["img"], caption=caption, reply_markup=kb, parse_mode="HTML"
                )
                return
            except Exception:
                pass
        await safe_edit(status, caption, kb, "HTML")
        return

    if len(text) >= 2:
        await show_search(chat, ctx, text, 1)
        return

    await update.message.reply_text("Send /start to open the menu.")


async def cmd_cart(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    await show_cart(update.message, ctx)


async def cmd_orders(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    await show_orders(update.message, ctx)


async def cmd_profile(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    p = await get_profile(ctx)
    await update.message.reply_text(
        profile_text(p), parse_mode="HTML", reply_markup=menu_kb()
    )


async def cmd_login(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    await start_login(update.message, ctx)


async def cmd_cancel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    for key in ("state", "otp", "login_client", "addr_flow"):
        ctx.user_data.pop(key, None)
    await update.message.reply_text(
        "👍 Cancelled. Send /menu to carry on.", reply_markup=menu_kb()
    )


async def on_location(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    bind(ctx, update)
    await update.message.reply_text("Please type the address details instead of sharing a location.")


# ---------- Web UI ----------

WEB_CSS = """
:root{color-scheme:light;--bg:#f5f8f5;--surface:#fff;--surface-2:#eef5ee;--ink:#17251b;--muted:#6b7b70;--line:#e1eae2;--brand:#16823b;--brand-dark:#0d6b2d;--brand-soft:#e7f5e9;--shadow:0 12px 34px rgba(25,75,40,.08);--radius:20px}
html[data-theme="dark"]{color-scheme:dark;--bg:#101713;--surface:#18231c;--surface-2:#202e24;--ink:#edf7ef;--muted:#a0b2a4;--line:#2c3b30;--brand:#64c982;--brand-dark:#8be0a2;--brand-soft:#203b29;--shadow:0 12px 34px rgba(0,0,0,.24)}
*{box-sizing:border-box}
html{min-height:100%;scroll-behavior:smooth}
body{margin:0;min-height:100vh;background:radial-gradient(900px 360px at 50% -180px,rgba(42,153,76,.14),transparent 75%),var(--bg);color:var(--ink);font-family:Inter,ui-sans-serif,system-ui,-apple-system,"Segoe UI",sans-serif;-webkit-font-smoothing:antialiased}
button,input,select{font:inherit}
button,a,select{-webkit-tap-highlight-color:transparent}
a{color:var(--brand-dark)}
.wrap{width:min(100% - 28px,760px);margin:0 auto;padding:18px 0 76px}
header{display:flex;align-items:center;gap:12px;margin:0 0 18px;padding:14px 16px;border:1px solid var(--line);border-radius:var(--radius);background:var(--surface);box-shadow:var(--shadow)}
header:before{content:"🛒";display:grid;place-items:center;width:42px;height:42px;flex:0 0 42px;border-radius:14px;background:var(--brand-soft);font-size:21px}
h1{font-size:18px;line-height:1.2;letter-spacing:-.35px;margin:0;flex:1}
.brand{display:inline-flex;align-items:center;gap:8px;padding:7px 11px;border-radius:999px;color:var(--brand-dark);background:var(--brand-soft);font-size:12px;font-weight:750}
.search{display:flex;gap:9px;margin:0 0 14px;padding:8px;border:1px solid var(--line);border-radius:18px;background:var(--surface);box-shadow:var(--shadow)}
.search input[type=text]{flex:1;min-width:0;padding:12px 13px;border:0;border-radius:12px;background:var(--surface-2);color:var(--ink);font-size:15px;outline:none}
.search input[type=text]:focus{box-shadow:0 0 0 3px rgba(22,130,59,.16)}
.search button,.addbtn{border:0;border-radius:13px;background:var(--brand);color:#fff;font-weight:750;cursor:pointer;transition:transform .15s ease,background .15s ease}
.search button{padding:0 18px}
.search button:hover,.addbtn:hover{background:var(--brand-dark)}
.search button:active,.addbtn:active{transform:scale(.96)}
.meta-line{margin:14px 3px 10px;color:var(--muted);font-size:13px}
.meta-line b{color:var(--ink)}
.limitbar{display:flex;align-items:center;gap:8px;margin:0 3px 13px;color:var(--muted);font-size:12px}
.limitbar select{padding:8px 10px;border:1px solid var(--line);border-radius:10px;background:var(--surface);color:var(--ink)}
.rows{display:grid;grid-template-columns:1fr;gap:10px}
.row{display:flex;align-items:center;gap:12px;min-width:0;padding:12px;border:1px solid var(--line);border-radius:18px;background:var(--surface);box-shadow:0 5px 18px rgba(25,75,40,.045);transition:border-color .15s,transform .15s}
.row:hover{border-color:rgba(22,130,59,.38);transform:translateY(-1px)}
.row img,.ph{width:64px;height:64px;flex:0 0 64px;object-fit:contain;border-radius:14px;background:var(--surface-2);padding:5px}
.ph{display:grid;place-items:center;color:var(--brand-dark);font-size:22px;font-weight:800}
.meta{flex:1;min-width:0}
.name{font-size:14px;line-height:1.35;font-weight:750;white-space:normal;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
.sub{margin-top:4px;color:var(--muted);font-size:12px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.price{font-size:14px;font-weight:800;text-align:right;white-space:nowrap;color:var(--ink)}
.old{display:block;margin-top:3px;color:var(--muted);font-size:11px;text-decoration:line-through;font-weight:500}
.addbtn{min-height:38px;padding:0 13px;font-size:12px;white-space:nowrap}
.pager{display:flex;flex-wrap:wrap;gap:7px;justify-content:center;margin:18px 0 4px}
.pager a,.pager span{display:inline-flex;align-items:center;justify-content:center;min-width:38px;height:38px;padding:0 11px;border:1px solid var(--line);border-radius:12px;background:var(--surface);color:var(--ink);text-decoration:none;font-size:13px;font-weight:650}
.pager .cur{background:var(--brand);border-color:var(--brand);color:#fff}
.pager .off{color:var(--muted)}
.toast{position:fixed;left:50%;bottom:18px;transform:translateX(-50%);z-index:9;max-width:calc(100vw - 28px);padding:12px 17px;border:1px solid var(--line);border-radius:14px;background:var(--ink);color:var(--surface);font-size:13px;font-weight:650;box-shadow:var(--shadow);text-align:center}
.empty{padding:34px 18px;border:1px dashed var(--line);border-radius:18px;background:var(--surface);color:var(--muted);font-size:14px;text-align:center}
footer{margin-top:18px;color:var(--muted);font-size:12px;text-align:center}
.card{padding:16px;border:1px solid var(--line);border-radius:var(--radius);background:var(--surface);box-shadow:var(--shadow)}
#themeBtn{position:fixed;right:16px;bottom:16px;z-index:10;width:46px;height:46px;border:1px solid var(--line);border-radius:16px;background:var(--surface);color:var(--ink);box-shadow:var(--shadow);font-size:18px;cursor:pointer}
:focus-visible{outline:3px solid rgba(22,130,59,.35);outline-offset:2px}
@media(min-width:620px){.wrap{padding-top:26px}.rows{grid-template-columns:1fr 1fr}.row{align-items:flex-start;flex-wrap:wrap}.row .meta{min-height:44px}.row .price{margin-left:76px;text-align:left}.row .addbtn{margin-left:auto}}
@media(max-width:420px){.wrap{width:min(100% - 20px,760px)}.row{gap:9px;padding:10px}.row img,.ph{width:54px;height:54px;flex-basis:54px}.price{font-size:13px}.addbtn{padding:0 10px}}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{scroll-behavior:auto!important;transition:none!important;animation:none!important}}
"""


async def web_track_data(tg, sid, order_id):
    client, _sid = await _client_for(tg, sid)
    oid = int(str(order_id).strip())
    eta_raw = await call(
        lambda: client._request(
            "GET", "/eta/v2/order/eta", params={"order_id": str(oid)}, retry=False
        )
    )
    eta, eta_info = {}, {}
    try:
        d = json.loads(eta_raw.text or "{}")
        eta = (d.get("order_list") or [None])[0] or {}
        eta_info = d.get("order_info") or {}
    except Exception:
        pass
    detail_raw = await call(
        lambda: client._request(
            "GET", f"/order/v3/order/{oid}/detail", retry=False
        )
    )
    try:
        detail = json.loads(detail_raw.text or "{}").get("order") or {}
    except Exception:
        detail = {}
    return {"eta": eta, "eta_info": eta_info, "detail": detail, "order_id": oid}


def web_shell(title, body, tail=""):
    head = (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">'
        '<meta name="theme-color" content="#16823b">'
        '<meta name="description" content="Browse BigBasket products and manage your shopping cart.">'
        '<meta name="color-scheme" content="light dark">'
        '<link rel="preconnect" href="https://www.bbassets.com" crossorigin>'
        '<link rel="preconnect" href="https://tile.openstreetmap.org" crossorigin>'
        f"<title>{hesc(title)}</title><style>{WEB_CSS}</style>"
        "<script>(function(){try{var t=localStorage.getItem('bbtheme');"
        "if(!t)t=matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light';"
        "document.documentElement.setAttribute('data-theme',t)}catch(e){}})()</script>"
        "</head><body><div id=loadbar></div>"
    )
    default_tail = (
        '<button id="themeBtn" type="button" title="Toggle colour theme" aria-label="Toggle colour theme" onClick="flipTheme()">◐</button>'
        '<script>function flipTheme(){var t=document.documentElement.getAttribute('
        "'data-theme')=='dark'?'light':'dark';document.documentElement."
        "setAttribute('data-theme',t);try{localStorage.setItem('bbtheme',t);}catch(e){}}"
        "var b=document.getElementById('themeBtn');if(b)b.style.transform='rotate(180deg)';"
        "setTimeout(function(){var b2=document.getElementById('themeBtn');if(b2)b2.style.transform='';},180);}"
        'document.addEventListener("submit",function(){document.body.classList.add("onnav")},true);'
        'document.addEventListener("click",function(e){var a=e.target.closest("a[href]");'
        'if(a&&!a.hash&&a.target!=="_blank")document.body.classList.add("onnav")},true);</script>'
    )
    return f"{head}<div class=wrap>{body}</div>{default_tail}{tail}</body></html>"


def web_product_row(token, p, q, page, limit, pref=""):
    pid = p.get("id")
    name = p.get("name") or f"#{pid}"
    short = hesc(name[:12] + ("…" if len(name) > 12 else ""))
    sub = " · ".join(x for x in [p.get("brand"), p.get("weight") or p.get("pack")] if x)
    price = rupee(p.get("price"))
    old_html = ""
    try:
        if p.get("mrp") is not None and float(p["mrp"]) > float(p.get("price") or 0):
            old_html = f'<span class="old">{rupee(p["mrp"])}</span>'
    except Exception:
        old_html = ""
    if p.get("img"):
        img = f'<img src="{hesc(p["img"])}" loading="lazy" alt="">'
    else:
        img = f'<div class="ph">{hesc((name[:1] or "?").upper())}</div>'
    if p.get("avail", True):
        btn = '<button class="addbtn" type="submit">➕ Add</button>'
    else:
        btn = '<span class="sub">unavailable</span>'
    return (
        f'<form class="row" method="get" action="{pref}/add">'
        f'<input type="hidden" name="t" value="{hesc(token)}">'
        f'<input type="hidden" name="pid" value="{hesc(str(pid))}">'
        f'<input type="hidden" name="q" value="{hesc(q)}">'
        f'<input type="hidden" name="page" value="{int(page)}">'
        f'<input type="hidden" name="limit" value="{int(limit)}">'
        f"{img}"
        f'<div class="meta"><div class="name" title="{hesc(name)}">{short}</div>'
        f'<div class="sub">{hesc(sub)}</div></div>'
        f'<div class="price">{price}{old_html}</div>'
        f"{btn}</form>"
    )


def web_pager(token, q, limit, page, npages, pref=""):
    def link(p, label, cur=False):
        cls = ' class="cur"' if cur else ""
        url = (
            f"{pref}/search?t={urllib.parse.quote(token)}&q={urllib.parse.quote(q)}"
            f"&limit={int(limit)}&page={int(p)}"
        )
        return f'<a href="{url}"{cls}>{label}</a>'

    parts = []
    if page > 1:
        parts.append(link(page - 1, "‹"))
    start = max(1, page - 2)
    end = min(npages, page + 2)
    if start > 1:
        parts.append(link(1, "1"))
        if start > 2:
            parts.append('<span class="off">…</span>')
    for p in range(start, end + 1):
        parts.append(link(p, str(p), cur=(p == page)))
    if end < npages:
        if end < npages - 1:
            parts.append('<span class="off">…</span>')
        parts.append(link(npages, str(npages)))
    if page < npages:
        parts.append(link(page + 1, "›"))
    return '<div class="pager">' + "".join(parts) + "</div>"


def web_limit_form(token, q, limit, pref=""):
    opts = "".join(
        f'<option value="{n}"{" selected" if n == limit else ""}>{n} / page</option>'
        for n in WEB_LIMITS
    )
    return (
        f'<form class="limitbar" method="get" action="{pref}/search">'
        f'<input type="hidden" name="t" value="{hesc(token)}">'
        f'<input type="hidden" name="q" value="{hesc(q)}">'
        f'<label>Show <select name="limit" onchange="this.form.submit()">{opts}</select></label>'
        "</form>"
    )


ADDR_PAGE = """<!doctype html><html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark light">
<title>Pick address</title>
<link rel="preconnect" href="https://unpkg.com" crossorigin>
<link rel="preconnect" href="https://tile.openstreetmap.org" crossorigin>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<script>(function(){try{var t=localStorage.getItem('bbtheme');if(!t)t=matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light';document.documentElement.setAttribute('data-theme',t)}catch(e){}})()</script>
<style>
:root{--bg:#f6f6f6;--ink:#0a0a0a;--ink2:#686c72;--hair:rgba(10,10,10,.08);--glass:rgba(255,255,255,.55);--glass2:rgba(255,255,255,.38);--glow:rgba(0,0,0,.12);--fill:#0f0f10;--fillink:#fff;--rad:16px}
html[data-theme="dark"]{--bg:#0b0b0d;--ink:#f4f4f6;--ink2:#9a9da4;--hair:rgba(255,255,255,.11);--glass:rgba(22,22,26,.52);--glass2:rgba(30,30,34,.34);--glow:rgba(0,0,0,.5);--fill:#f4f4f6;--fillink:#0b0b0d}
*{box-sizing:border-box}html,body{margin:0;font-family:system-ui,-apple-system,'Segoe UI',Roboto,sans-serif;background:var(--bg);color:var(--ink);-webkit-font-smoothing:antialiased}
#m{height:44vh;width:100%}
.search{display:flex;gap:8px;margin:-26px 10px 8px;position:relative;z-index:500;border-radius:13px;padding:7px;background:var(--glass);border:1px solid var(--hair);backdrop-filter:blur(16px) saturate(1.35);-webkit-backdrop-filter:blur(16px) saturate(1.35);box-shadow:0 10px 26px var(--glow);animation:in .35s both}
.search input{flex:1;min-width:0;padding:9px 11px;border:1px solid var(--hair);border-radius:10px;font-size:14.5px;background:var(--glass2);color:var(--ink);outline:none}
.search input:focus{border-color:var(--ink)}
.search button{padding:9px 14px;border:0;border-radius:10px;background:var(--fill);color:var(--fillink);font-size:14px;font-weight:600}
.wrap{padding:0 10px 22px;max-width:680px;margin:0 auto}
#res{list-style:none;margin:0 0 8px;padding:0;border-radius:13px;overflow:hidden;background:var(--glass);border:1px solid var(--hair);backdrop-filter:blur(14px) saturate(1.35);-webkit-backdrop-filter:blur(14px) saturate(1.35);box-shadow:0 8px 22px var(--glow)}
#res:empty{display:none}
#res li{padding:10px 12px;border-bottom:1px solid var(--hair);font-size:13.5px;cursor:pointer}
#res li:nth-last-child(1){border-bottom:0}
#svc{font-size:13px;margin:6px 3px;font-weight:600;color:var(--ink)}
form.a{border-radius:var(--rad);padding:12px;background:var(--glass);border:1px solid var(--hair);backdrop-filter:blur(16px) saturate(1.35);-webkit-backdrop-filter:blur(16px) saturate(1.35);box-shadow:0 10px 26px var(--glow);animation:in .4s .05s cubic-bezier(.2,.7,.25,1) both}
label{display:block;font-size:11px;color:var(--ink2);margin:8px 0 3px;text-transform:uppercase;letter-spacing:.4px}
input[type=text],input[type=tel]{width:100%;padding:10px 11px;border:1px solid var(--hair);border-radius:10px;font-size:14.5px;background:var(--glass2);color:var(--ink);outline:none;transition:border-color .2s}
input:focus{border-color:var(--ink)}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:8px}
button.save{width:100%;margin-top:13px;padding:13px;border:0;border-radius:12px;background:var(--fill);color:var(--fillink);font-size:15px;font-weight:600;transition:transform .12s}
button.save:active{transform:scale(.97)}
.hint{font-size:11.5px;color:var(--ink2);text-align:center;margin-top:11px}
#loadbar{position:fixed;top:0;left:0;height:2.5px;width:0;background:linear-gradient(90deg,transparent,var(--ink));z-index:99;opacity:0;transition:width .25s,opacity .5s}
body.sub #loadbar{width:82%;opacity:1;animation:np 1.1s cubic-bezier(.4,0,.2,1) infinite}
@keyframes np{0%{width:5%}55%{width:70%}100%{width:95%}}
#themeBtn{position:fixed;right:12px;bottom:12px;width:38px;height:38px;border-radius:50%;border:1px solid var(--hair);cursor:pointer;z-index:600;background:var(--glass);backdrop-filter:blur(14px) saturate(1.3);-webkit-backdrop-filter:blur(14px) saturate(1.3);box-shadow:0 8px 20px var(--glow);font-size:14px;color:var(--ink);transition:transform .15s}
@keyframes in{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
@media(prefers-reduced-motion:reduce){*{animation:none!important;transition:none!important}}
</style></head><body>
<div id="loadbar"></div>
<button id="themeBtn" type="button" onClick="flipTheme()">◐</button>
<script>function flipTheme(){var t=document.documentElement.getAttribute('data-theme')=='dark'?'light':'dark';document.documentElement.setAttribute('data-theme',t);try{localStorage.setItem('bbtheme',t)}catch(e){}}</script>dy>
<div id="m"></div>
<div class="search"><input id="q" type="text" placeholder="Search area, landmark, society…" autocomplete="off"><button type="button" onclick="go()">Search</button></div>
<div class="wrap">
<ul id="res"></ul>
<div id="svc">Move the pin to your exact location</div>
<form id="f" class="a" method="post" action="__PREFIX__/addr/save?t=__TOKEN__">
<label>Recipient name</label><input type="text" name="name" placeholder="Name">
<label>Phone (10-digit)</label><input type="tel" name="phone" placeholder="98XXXXXXXX" maxlength="10">
<label>Flat / house / building</label><input type="text" name="house" placeholder="e.g. 4B, Sunrise Apartments">
<label>Landmark (optional)</label><input type="text" name="landmark" placeholder="Near…">
<div class="grid"><div><label>Area</label><input type="text" id="area" name="area" value="__AREA__"></div><div><label>Pincode</label><input type="text" id="pin" name="pin" inputmode="numeric" maxlength="6" value="__PIN__"></div></div>
<input type="hidden" name="lat" id="lat"><input type="hidden" name="lng" id="lng">
<button class="save" type="submit">✅ Save address to BigBasket</button>
</form>
<p class="hint">Sends the exact coordinates + details to your BigBasket account and sets it as the current delivery address.</p>
</div>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script>
var T="__TOKEN__",lat=__LAT__,lng=__LNG__;
var map=L.map("m").setView([lat,lng],15);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png",{maxZoom:19,attribution:"© OpenStreetMap"}).addTo(map);
var mk=L.marker([lat,lng],{draggable:true}).addTo(map);
function pos(){return mk.getLatLng();}
function svc(){var p=pos(),el=document.getElementById("svc");el.style.color="#555";el.textContent="⏳ Checking serviceability…";
fetch("__PREFIX__/addr/check?t="+encodeURIComponent(T)+"&lat="+p.lat+"&lng="+p.lng).then(function(r){return r.json()}).then(function(j){
if(j.ok){el.style.color="#1a7f1a";el.textContent="✅ Serviceable here — "+j.label;}else{el.style.color="#b00020";el.textContent="❌ Not serviceable here"+(j.label&&j.label!=="unknown"?" — "+j.label:"");}}).catch(function(){el.textContent="—";});}
var tm;function bump(){clearTimeout(tm);tm=setTimeout(svc,500);}
map.on("click",function(e){mk.setLatLng(e.latlng);bump();});
mk.on("dragend",bump);
function go(){var q=document.getElementById("q").value.trim();if(!q)return;var ul=document.getElementById("res");ul.innerHTML="<li>Searching…</li>";
fetch("__PREFIX__/addr/search?t="+encodeURIComponent(T)+"&q="+encodeURIComponent(q)).then(function(r){return r.json()}).then(function(j){
ul.innerHTML="";var ps=j.preds||[];if(!ps.length){ul.innerHTML="<li>No matches — move the pin manually instead</li>";return;}
ps.forEach(function(p){var li=document.createElement("li");li.textContent=p.description;li.onclick=function(){pick(p.placeId);};ul.appendChild(li);});}).catch(function(){ul.innerHTML="<li>Search failed</li>";});}
function pick(id){fetch("__PREFIX__/addr/place?t="+encodeURIComponent(T)+"&pid="+encodeURIComponent(id)).then(function(r){return r.json()}).then(function(j){
if(j.lat&&j.lng){mk.setLatLng([j.lat,j.lng]);map.setView([j.lat,j.lng],17);}
if(j.pin)document.getElementById("pin").value=j.pin;
if(j.area)document.getElementById("area").value=j.area;
document.getElementById("res").innerHTML="";bump();});}
document.getElementById("f").addEventListener("submit",function(){document.body.classList.add("sub");var p=pos();document.getElementById("lat").value=p.lat;document.getElementById("lng").value=p.lng;});
bump();
</script></body></html>"""


def web_addr_page(token, lat, lng, area, pin, pref=""):
    try:
        lat = "%.6f" % float(lat)
    except Exception:
        lat = "28.613900"
    try:
        lng = "%.6f" % float(lng)
    except Exception:
        lng = "77.209000"
    return (
        ADDR_PAGE.replace("__TOKEN__", urllib.parse.quote(token))
        .replace("__PREFIX__", pref)
        .replace("__LAT__", lat)
        .replace("__LNG__", lng)
        .replace("__AREA__", hesc(area))
        .replace("__PIN__", hesc(pin))
    )


TRACK_PAGE = """<!doctype html><html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="dark light">
<title>Order tracking</title>
<link rel="preconnect" href="https://unpkg.com" crossorigin>
<link rel="preconnect" href="https://tile.openstreetmap.org" crossorigin>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<script>(function(){try{var t=localStorage.getItem('bbtheme');if(!t)t=matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light';document.documentElement.setAttribute('data-theme',t)}catch(e){}})()</script>
<style>
:root{--bg:#f6f6f6;--ink:#0a0a0a;--ink2:#686c72;--hair:rgba(10,10,10,.08);--glass:rgba(255,255,255,.55);--glass2:rgba(255,255,255,.38);--glow:rgba(0,0,0,.12);--fill:#0f0f10;--fillink:#fff;--rad:16px}
html[data-theme="dark"]{--bg:#0b0b0d;--ink:#f4f4f6;--ink2:#9a9da4;--hair:rgba(255,255,255,.11);--glass:rgba(22,22,26,.52);--glass2:rgba(30,30,34,.34);--glow:rgba(0,0,0,.5);--fill:#f4f4f6;--fillink:#0b0b0d}
*{box-sizing:border-box}html,body{margin:0;font-family:system-ui,-apple-system,'Segoe UI',Roboto,sans-serif;background:var(--bg);color:var(--ink);-webkit-font-smoothing:antialiased}
#m{height:47vh;width:100%}
.wrap{padding:0 12px 20px;max-width:680px;margin:0 auto}
.card{display:flex;align-items:center;gap:13px;margin:-14px 10px 0;position:relative;z-index:500;border-radius:var(--rad);padding:11px 12px;background:var(--glass);border:1px solid var(--hair);backdrop-filter:blur(16px) saturate(1.35);-webkit-backdrop-filter:blur(16px) saturate(1.35);box-shadow:0 10px 26px var(--glow);animation:in .4s cubic-bezier(.2,.7,.25,1) both}
#depot{width:52px;height:52px;border-radius:14px;background:var(--fill);color:var(--fillink);display:flex;align-items:center;justify-content:center;overflow:hidden;font-size:24px;flex:0 0 52px}
.card h2{margin:0;font-size:15.5px;letter-spacing:-.2px}
#oeta{color:var(--ink2);font-weight:600;font-size:13px}
#badge{display:block;font-size:11.5px;color:var(--ink2)}
.minis{list-style:none;margin:0;padding:0;font-size:12px;color:var(--ink);width:190px}
.minis li{margin:3px 0;display:flex;justify-content:space-between;line-height:1.4}
.minis b{font-size:10px;color:var(--ink2);text-transform:uppercase;font-weight:600;margin-right:9px;min-width:50px}
.bar{position:relative}
.bar .minis{position:absolute;right:10px;top:10px;border-radius:12px;padding:9px 10px;background:var(--glass);border:1px solid var(--hair);backdrop-filter:blur(14px) saturate(1.3);-webkit-backdrop-filter:blur(14px) saturate(1.3);box-shadow:0 8px 20px var(--glow);animation:din .35s .1s cubic-bezier(.2,.7,.25,1) both}
.head{display:none}
.facts{margin:9px 12px;border-radius:var(--rad);padding:11px 13px;background:var(--glass);border:1px solid var(--hair);backdrop-filter:blur(16px) saturate(1.35);-webkit-backdrop-filter:blur(16px) saturate(1.35);box-shadow:0 10px 26px var(--glow);
animation:in .38s .05s cubic-bezier(.2,.7,.25,1) both}
.facts .r{display:flex;gap:10px;padding:3px 0;font-size:13px;align-items:baseline}
.facts .k{min-width:74px;color:var(--ink2);font-size:10.5px;text-transform:uppercase;letter-spacing:.4px;font-weight:600;flex:0 0 74px}
.facts .v{flex:1;min-width:0;word-break:break-word}
.chip{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;background:var(--fill);color:var(--fillink);font-size:12.5px;font-weight:700}
.chip.live{animation:pulse 1.6s ease-in-out infinite}
.chip .dot{width:6px;height:6px;border-radius:50%;background:var(--fillink);opacity:.9}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.55}}
#err{display:none;padding:8px 12px 0;color:var(--ink);font-weight:600;font-size:13.5px}
#bad{display:none;position:fixed;inset:auto 0 0;background:var(--fill);color:var(--fillink);padding:13px;text-align:center;font-weight:700}
a.full{display:none}
#loadbar{position:fixed;top:0;left:0;height:2.5px;width:0;background:linear-gradient(90deg,transparent,var(--ink));z-index:99;opacity:0;transition:width .25s ease,opacity .5s}
#themeBtn{position:fixed;right:12px;bottom:12px;width:38px;height:38px;border-radius:50%;border:1px solid var(--hair);cursor:pointer;z-index:600;background:var(--glass);backdrop-filter:blur(14px) saturate(1.3);-webkit-backdrop-filter:blur(14px) saturate(1.3);box-shadow:0 8px 20px var(--glow);font-size:14px;color:var(--ink);transition:transform .15s}
@keyframes in{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
@keyframes din{from{opacity:0;transform:translateX(12px)}to{opacity:1;transform:none}}
@media(prefers-reduced-motion:reduce){*{animation:none!important;transition:none!important}}
</style></head><body>
<div id="loadbar"></div>
<div id="m" class="bar"><ul class="minis">
<li><b>ETA:</b><span id="eta">…</span></li>
</ul></div>
<div class="head" id="title">…</div>
<div class="wrap">
<div class="card"><div id="depot">🏬</div><div style="flex:1">
<h2 id="status-line">…</h2>
<span id="badge">…</span>
</div></div>
<div class="facts" id="facts"></div>
</div>
<div class="wrap"><div id="err"></div></div>
<div id="bad"></div>
<button id="themeBtn" type="button" onClick="flipTheme()">◐</button>
<script>function flipTheme(){var t=document.documentElement.getAttribute('data-theme')=='dark'?'light':'dark';document.documentElement.setAttribute('data-theme',t);try{localStorage.setItem('bbtheme',t)}catch(e){}}</script>dy>
<div id="m" class="bar"><ul class="minis">
<li><b>ETA:</b><span id="eta">—</span></li>
<li><b>Distance:</b><span id="km">—</span></li>
<li><b>Price:</b><span id="price">—</span></li>
<li><b>Products:</b><span id="items">—</span></li>
</ul></div>
<div class="head" id="title">…</div>
<div class="wrap">
<div class="card"><div id="depot">🏬</div><div style="flex:1">
<h2 id="status-line">…</h2>
<span id="badge">…</span>
</div></div>
</div>
<a class="full" href="#" id="switch" style="display:none">Refresh order tracking</a>
<div class="wrap"><div id="err"></div></div>
<div id="bad"></div>
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script>
var T="__TOKEN__",ORDER="__ORDER__",PREF="__PREFIX__",path=PREF+"/track-data";
var map=L.map("m");var markers={};var line=null;
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png",{maxZoom:19,attribution:"© OpenStreetMap"}).addTo(map);
map.setView([28.6139,77.2090],15);
function esc(s){var d=document.createElement("div");d.textContent=(s==null?"":String(s));return d.innerHTML}
function money(n){return n==null?"—":"₹"+(Math.round(n*100)/100)}
function icon(txt,bg){return L.divIcon({className:"",html:"<div style='width:42px;height:42px;display:flex;align-items:center;justify-content:center;font-size:24px;background:"+bg+";border:1px solid rgba(0,0,0,.15);border-radius:12px;box-shadow:0 2px 8px rgba(0,0,0,.3)'>"+txt+"</div>",iconSize:[42,42],iconAnchor:[21,21]})}
function diag(a,b){var R=6371,dLa=(b[0]-a[0])*Math.PI/180,dLo=(b[1]-a[1])*Math.PI/180,la1=a[0]*Math.PI/180,la2=b[0]*Math.PI/180,x=Math.sin(dLa/2)**2+Math.cos(la1)*Math.cos(la2)*Math.sin(dLo/2)**2;return 2*R*Math.asin(Math.sqrt(x))}
function set(k,v){var el=document.getElementById(k);if(el)el.innerHTML=v}
function detailFact(o){
  var add=[o.address1,o.address2||o.area,o.city,p(o.pin)].filter(Boolean).join(", ");
  var toWho=[o.first_name,o.last_name].filter(Boolean).join(" ");
  var rows=[
    ["To",esc(toWho)+" · "+esc(o.contact_number||"")],
    ["Address",esc(o.address1||"")+(o.address2?", "+esc(o.address2):"")+(o.landmark?" (near "+esc(o.landmark)+")":"")+"<br>"+esc(o.area||"")+", "+esc(o.city||"")+" — "+esc(o.pin||"")],
    ["Slot",esc((o.slot&&o.slot.display_slot)||o.display_slot||"")],
    ["Payment",esc(o.display_payment_status||o.payment_status||"")+(o.payment_method?" ("+esc(o.payment_method)+")":"")+" · "+money(o.final_total)],
    ["Items",esc(o.items_count!=null?o.items_count:"—")+(o.savings_msg?" · "+esc(o.savings_msg):"")],
  ];
  document.getElementById("facts").innerHTML=rows.map(function(x){return "<div class=r><span class=k>"+x[0]+":</span><span class=v>"+x[1]+"</span></div>"}).join("")+(o.order_number?"<div class=r style='margin-top:6px'><span class=chip><span class=dot></span>"+esc(o.order_number)+"</span></div>":"");
}
function p(n){return (n==null||n==="")?"":String(n)}
function render(j){
  try{var err=j.error;if(err){set("err","⚠️ "+esc(err));}else set("err","");
  var o=j.detail||{},k=j.eta||{},info=j.eta_info||{};
  var stage=o.display_status||o.status||"";
  var title="BigBasket · "+esc(o.order_number||ORDER)+" · "+esc(o.shipment_name||"Standard Delivery");
  document.getElementById("title").textContent=title;
  var sl=document.getElementById("status-line"),bd=document.getElementById("badge");
  var go=false;
  if(stage){
    var s=stage.toLowerCase();
    var color="#555",prefix="⏳ ";
    if(s.indexOf("cancel")>-1||s.indexOf("return")>-1||s.indexOf("refund")>-1){color="#b00020";prefix="🔴 ";}
    else if(s.indexOf("deliv")>-1){color="#1a7f1a";prefix="🟢 ";go=true;}
    else if(k.eta_display_str||(k.order_eta_in_mins>0)){color="#0a7f0a";prefix="🛵 ";go=true;}
    sl.innerHTML="<span style='color:"+color+"'>"+prefix+esc(stage)+"</span>";
  }else{sl.innerHTML="<span style='color:#555'>⏳ Loading…</span>";}
  var chip=headerMsg(o);
  var etaTxt="—";
  if(k.eta_display_str)etaTxt=k.eta_display_str;
  else if(k.order_eta_in_mins>0)etaTxt=k.order_eta_in_mins+" min";
  else if(info&&info.reached_status_msg&&!go)etaTxt=esc(info.reached_status_msg);
  if(!k.eta_display_str&&!(k.order_eta_in_mins>0)){etaTxt=etaTxt||"—";var dslot=(o.slot&&o.slot.display_slot)||(o.slot&&o.slot.slot_time);if(dslot)etaTxt="Slot "+dslot;}
  if(chip)sl.innerHTML+=" <span style='font-size:12px;color:#555'>· "+esc(chip)+"</span>"+" <span class=chip live style='position:absolute;right:14px;bottom:14px'><span class=dot></span>LIVE</span>";
  set("badge","");
  document.getElementById("eta").innerHTML=etaTxt;
  document.getElementById("price")&&(document.getElementById("price").textContent=money(o.final_total));
  detailFact(o);
  var store=(k.store_latitude!=null)?[parseFloat(k.store_latitude),parseFloat(k.store_longitude)]:null;
  var home=(k.destination_latitude!=null)?[parseFloat(k.destination_latitude),parseFloat(k.destination_longitude)]:null;
  if(!home&&o.lat!=null){home=[parseFloat(o.lat),parseFloat(o.lon)];}
  if(home){if(!markers.home)markers.home=L.marker(home,{icon:icon("🏠","#fff")}).addTo(map);else markers.home.setLatLng(home);}
  if(store){if(!markers.store)markers.store=L.marker(store,{icon:icon("🏬","#fff")}).addTo(map);else markers.store.setLatLng(store);}
  if(store&&home){
    try{map.fitBounds(L.latLngBounds([store,home]).pad(.28));}catch(e){map.setView([(store[0]+home[0])/2,(store[1]+home[1])/2],13);}
    if(!line)line=L.polyline([store,home],{color:"#0a0a0a",weight:3,dashArray:"6 7",opacity:.7}).addTo(map);else line.setLatLngs([store,home]);
  }
  var d=(store&&home)?diag(store,home):null;
  var minis=document.querySelector(".minis");
  if(minis&&d!=null){var li=document.createElement("li");var b=document.createElement("b");b.textContent="Distance:";var sp=document.createElement("span");sp.textContent=Math.round(d*10)/10+" km";li.appendChild(b);li.appendChild(sp);var ex=minis.querySelector("li.km");if(ex)ex.remove();li.className="km";minis.appendChild(li);}
  clearInterval(ETA);
  ETA=setInterval(ping,(k.order_eta_polling_interval_in_secs||10)*1000);
  }catch(e){set("err",esc(e.message||e));}
}
function headerMsg(o){try{return o.header_details&&o.header_details.msg?o.header_details.msg:(o.display_payment_status==="Paid (UPI)"?"Order confirmed":"")}catch(e){return ""}}
var ETA=null;
function ping(){
  fetch(path+"?t="+encodeURIComponent(T)+"&order="+encodeURIComponent(ORDER)).then(function(r){return r.json()}).then(render).catch(function(){set("err","Network glitch — retrying…");});
}
ping();
</script></body></html>"""


def web_track_page(token, order_id, pref=""):
    return (
        TRACK_PAGE.replace("__TOKEN__", urllib.parse.quote(token))
        .replace("__PREFIX__", pref)
        .replace("__ORDER__", hesc(str(order_id)))
    )


def _addr_done_page(ok, err, info):
    if not ok:
        body = (
            '<div class="empty">⚠️ %s</div>'
            '<p style="text-align:center;margin:18px 0">'
            '<a href="javascript:history.back()" style="padding:12px 20px;border-radius:10px;'
            'background:#3a9e3a;color:#fff;text-decoration:none">‹ Back to the map</a></p>'
        ) % hesc(err)
        return web_shell("Address not saved", body)
    info = info or {}
    gmaps = "https://www.google.com/maps?q=%s,%s" % (
        info.get("lat"),
        info.get("lng"),
    )
    svc = ""
    if info.get("svc"):
        svc = "<br>%s Serviceability: %s" % (
            "✅" if info.get("ok_svc") else "❌",
            hesc(info.get("svc")),
        )
    body = (
        '<div style="text-align:center;font-size:40px;margin:14px 0">✅</div>'
        '<div style="background:#fff;border-radius:12px;padding:14px;'
        'box-shadow:0 1px 6px rgba(0,0,0,.08);line-height:1.7">'
        "<b>Address saved &amp; set as current delivery address</b><br>"
        "📍 %s, %s — %s<br>"
        "👤 %s · 📞 %s<br>"
        "🗺 %s, %s%s</div>"
        '<p style="text-align:center;margin:18px 0">'
        '<a href="%s" target="_blank" style="padding:12px 20px;border-radius:10px;'
        'background:#3a9e3a;color:#fff;text-decoration:none">View pin on map</a></p>'
        '<p style="text-align:center;color:#666;font-size:13px">'
        "Return to Telegram — the bot already has this address selected for checkout.</p>"
        % (
            hesc(info.get("house")),
            hesc(info.get("area")),
            hesc(info.get("pin")),
            hesc(info.get("name")),
            hesc(info.get("phone")),
            info.get("lat"),
            info.get("lng"),
            svc,
            gmaps,
        )
    )
    return web_shell("Address saved", body)


class WebHandler(BaseHTTPRequestHandler):
    server_version = "BBBot/1.0"

    def log_message(self, fmt, *args):
        log.debug("web %s %s", self.address_string(), fmt % args)

    def _send(self, code, body, ctype="text/html; charset=utf-8"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        try:
            compressed = False
            if (
                len(body) > 800
                and ctype.startswith(("text/", "application/json"))
                and "gzip" in (self.headers.get("accept-encoding") or "")
            ):
                body = gzip.compress(body, 3)
                compressed = True
            self.send_response(code)
            self.send_header("content-type", ctype)
            self.send_header("content-length", str(len(body)))
            if compressed:
                self.send_header("content-encoding", "gzip")
            self.send_header("cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            pass

    def _redirect(self, url):
        try:
            self.send_response(302)
            self.send_header("location", url)
            self.send_header("content-length", "0")
            self.end_headers()
        except Exception:
            pass

    def _run(self, coro):
        loop = WEB_SERVER.get("loop")
        if loop is None:
            raise RuntimeError("web server starting")
        return asyncio.run_coroutine_threadsafe(coro, loop).result(timeout=180)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        path = parsed.path.rstrip("/") or "/"
        sid_url = None
        parts = [x for x in path.split("/") if x]
        if parts and parts[0].isdigit():
            sid_url = int(parts[0])
            parts = parts[1:]
        path = "/" + "/".join(parts) if parts else "/"

        def one(name, default=""):
            return (qs.get(name) or [default])[0]

        token = one("t")
        sess = WEB_TOKENS.get(token)
        if sess and sid_url is not None and sess.get("sid"):
            if int(sess["sid"]) != sid_url:
                self._send(
                    403,
                    web_shell(
                        "Wrong account link",
                        '<div class="empty">This link belongs to another account.<br>'
                        "Send a new search in the Telegram bot.</div>",
                    ),
                )
                return
        pref = ""
        if sess and sess.get("sid"):
            pref = "/%s" % sess["sid"]
        if path == "/" and sess:
            if sess.get("kind") == "addr":
                self._redirect("%s/addr?t=%s" % (pref, urllib.parse.quote(token)))
            elif sess.get("kind") == "track":
                self._redirect(
                    "%s/track?t=%s&order=%s"
                    % (
                        pref,
                        urllib.parse.quote(token),
                        urllib.parse.quote(str(sess.get("order") or "")),
                    )
                )
            else:
                self._redirect(
                    "%s/search?t=%s&q=%s"
                    % (
                        pref,
                        urllib.parse.quote(token),
                        urllib.parse.quote(sess.get("q") or ""),
                    )
                )
            return
        if not sess:
            self._send(
                403,
                web_shell(
                    "Link expired",
                    '<div class="empty">This link is no longer valid.<br>'
                    "Send a new search in the Telegram bot.</div>",
                ),
            )
            return

        if path == "/search":
            q = (one("q") or sess.get("q") or "").strip()
            try:
                page = max(1, int(one("page", "1")))
            except Exception:
                page = 1
            try:
                limit = int(one("limit", str(sess.get("limit") or 12)))
            except Exception:
                limit = 12
            if limit not in WEB_LIMITS:
                limit = 12
            msg = one("msg")
            if q:
                sess["q"] = q
            sess["limit"] = limit
            if not q:
                self._send(
                    200,
                    web_shell(
                        "Search",
                        '<div class="empty">Send a search from the Telegram bot first.</div>',
                    ),
                )
                return
            try:
                items, total, npages = self._run(
                    web_search(sess["tg"], sess.get("sid"), q, page, limit)
                )
            except NoSession:
                self._send(
                    200,
                    web_shell(
                        "No session",
                        '<div class="empty">No active BigBasket session.<br>'
                        "Open the Telegram bot and log in.</div>",
                    ),
                )
                return
            except Exception as e:
                self._send(
                    200,
                    web_shell(
                        "Search failed",
                        '<div class="empty">%s</div>'
                        % hesc(getattr(e, "args", [e])[0]),
                    ),
                )
                return
            npages = max(1, int(npages or 1))
            page = min(page, npages)
            found = total or ((page - 1) * limit + len(items))
            body = [
                "<header><h1>BigBasket</h1><span class=brand>● Shopping</span></header>",
                f'<form class="search" method="get" action="{pref}/search">'
                f'<input type="hidden" name="t" value="{hesc(token)}">'
                f'<input type="text" name="q" value="{hesc(q)}" placeholder="Search products…">'
                '<button type="submit">Search</button></form>',
                '<div class="meta-line"><b>%s</b> — %s results · page %s/%s</div>'
                % (hesc(q), found, page, npages),
                web_limit_form(token, q, limit, pref),
            ]
            if items:
                body.append('<div class="rows">')
                body.extend(
                    web_product_row(token, p, q, page, limit, pref) for p in items
                )
                body.append("</div>")
                body.append(web_pager(token, q, limit, page, npages, pref))
            else:
                body.append('<div class="empty">No products found.</div>')
            body.append(
                "<footer>Tap ➕ Add — your cart updates live in Telegram.</footer>"
            )
            if msg:
                body.append('<div class="toast">%s</div>' % hesc(msg))
            tail = (
                '<script>setTimeout(function(){var t=document.querySelector(".toast");'
                "if(t)t.remove()},2800)</script>"
            )
            self._send(200, web_shell("search: " + q, "".join(body), tail))
            return

        if path == "/add":
            pid = one("pid")
            q = (one("q") or sess.get("q") or "").strip()
            try:
                page = max(1, int(one("page", "1")))
            except Exception:
                page = 1
            try:
                limit = int(one("limit", str(sess.get("limit") or 12)))
            except Exception:
                limit = 12
            if limit not in WEB_LIMITS:
                limit = 12
            if not pid:
                msg = "Missing product."
            else:
                try:
                    p, err = self._run(web_add(sess["tg"], sess.get("sid"), pid))
                    if err:
                        msg = err
                    else:
                        name = p.get("name") or ("#" + str(pid))
                        price = p.get("price")
                        msg = "Added %s" % name[:40]
                        if price is not None:
                            msg += " · %s" % rupee(price)
                except NoSession:
                    msg = "No active session."
                except Exception as e:
                    msg = str(getattr(e, "args", [e])[0])[:150]
            url = "%s/search?t=%s&q=%s&page=%s&limit=%s&msg=%s" % (
                pref,
                urllib.parse.quote(token),
                urllib.parse.quote(q),
                page,
                limit,
                urllib.parse.quote(msg),
            )
            self._redirect(url)
            return

        if path in ("/track", "/track-data"):
            if sess.get("kind") != "track":
                self._send(
                    403,
                    web_shell(
                        "Link expired",
                        '<div class="empty">This tracking link is no longer valid.<br>'
                        "Tap 🔄 on the order in the Telegram bot for a new one.</div>",
                    ),
                )
                return
            order_id = one("order") or sess.get("order") or ""
            if path == "/track":
                if not order_id:
                    self._send(200, web_shell("Tracking", '<div class="empty">No order id on this link.</div>'))
                    return
                self._send(200, web_track_page(token, order_id, pref))
                return
            try:
                payload = self._run(web_track_data(sess["tg"], sess.get("sid"), order_id))
            except Exception as e:
                payload = {"error": str(getattr(e, "args", [e])[0])[:200]}
            self._send(
                200,
                json.dumps(payload, default=str),
                "application/json; charset=utf-8",
            )
            return

        if path in ("/addr", "/addr/search", "/addr/place", "/addr/check"):
            if sess.get("kind") != "addr":
                self._send(
                    403,
                    web_shell(
                        "Link expired",
                        '<div class="empty">This address link is no longer valid.<br>'
                        "Send a new address request in the Telegram bot.</div>",
                    ),
                )
                return
            if path == "/addr":
                lat, lng, area, pin = 28.6139, 77.2090, "", ""
                try:
                    addrs = self._run(
                        web_addr_defaults(sess["tg"], sess.get("sid"))
                    )
                    cur = next(
                        (a for a in addrs if a.get("is_current_delivery")),
                        addrs[0] if addrs else None,
                    )
                    if cur:
                        lat = cur.get("lat") or lat
                        lng = cur.get("lng") or lng
                        area = cur.get("area") or ""
                        pin = cur.get("pin") or ""
                except Exception:
                    pass
                self._send(200, web_addr_page(token, lat, lng, area, pin, pref))
                return
            if path == "/addr/search":
                q = (one("q") or "").strip()
                try:
                    preds, ptok = self._run(
                        web_addr_search(sess["tg"], sess.get("sid"), q)
                    )
                    sess["ptok"] = ptok
                    payload = {"preds": preds[:8]}
                except Exception as e:
                    payload = {
                        "preds": [],
                        "error": str(getattr(e, "args", [e])[0])[:200],
                    }
                self._send(
                    200,
                    json.dumps(payload, default=str),
                    "application/json; charset=utf-8",
                )
                return
            if path == "/addr/place":
                try:
                    payload = self._run(
                        web_addr_place(
                            sess["tg"],
                            sess.get("sid"),
                            sess.get("ptok") or "",
                            one("pid"),
                        )
                    )
                except Exception as e:
                    payload = {"error": str(getattr(e, "args", [e])[0])[:200]}
                self._send(
                    200,
                    json.dumps(payload, default=str),
                    "application/json; charset=utf-8",
                )
                return
            try:
                plat = float(one("lat"))
                plng = float(one("lng"))
                payload = self._run(
                    web_addr_check(sess["tg"], sess.get("sid"), plat, plng)
                )
            except Exception as e:
                payload = {"ok": False, "label": str(getattr(e, "args", [e])[0])[:120]}
            self._send(
                200,
                json.dumps(payload, default=str),
                "application/json; charset=utf-8",
            )
            return

        self._send(404, web_shell("Not found", '<div class="empty">Page not found.</div>'))

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        path = parsed.path.rstrip("/") or "/"
        sid_url = None
        parts = [x for x in path.split("/") if x]
        if parts and parts[0].isdigit():
            sid_url = int(parts[0])
            parts = parts[1:]
        path = "/" + "/".join(parts) if parts else "/"
        token = (qs.get("t") or [""])[0]
        sess = WEB_TOKENS.get(token)
        if sess and sid_url is not None and sess.get("sid"):
            if int(sess["sid"]) != sid_url:
                self._send(
                    403,
                    web_shell(
                        "Wrong account link",
                        '<div class="empty">This link belongs to another account.<br>'
                        "Send a new address request in the Telegram bot.</div>",
                    ),
                )
                return
        if path == "/addr/save":
            if not sess or sess.get("kind") != "addr":
                self._send(
                    403,
                    web_shell(
                        "Link expired",
                        '<div class="empty">This address link is no longer valid.<br>'
                        "Send a new address request in the Telegram bot.</div>",
                    ),
                )
                return
            try:
                n = int(self.headers.get("content-length") or 0)
            except Exception:
                n = 0
            body = self.rfile.read(min(n, 20000)).decode("utf-8", "replace")
            form = {
                k: (v or [""])[0]
                for k, v in urllib.parse.parse_qs(
                    body, keep_blank_values=True
                ).items()
            }
            try:
                out = self._run(web_addr_save(sess["tg"], sess.get("sid"), form))
            except NoSession:
                out = _addr_done_page(
                    False,
                    "No active BigBasket session. Log in via the Telegram bot.",
                    None,
                )
            except Exception as e:
                out = _addr_done_page(
                    False, str(getattr(e, "args", [e])[0])[:300], None
                )
            self._send(200, out)
            return
        self._send(404, web_shell("Not found", '<div class="empty">Page not found.</div>'))


async def web_search(tg, sid, query, page, page_size):
    client, _sid = await _client_for(tg, sid)
    return await call(client.search_page, query, page, page_size)


async def web_add(tg, sid, pid):
    client, _sid = await _client_for(tg, sid)
    p = await call(client.product, pid)
    if not p:
        return None, "Product not found — search again."
    if p.get("avail") is False:
        return None, "Product is unavailable."
    try:
        res = await call(client.cart_add, p, 1)
    except Exception as e:
        return None, str(getattr(e, "args", [e])[0])[:180]
    if isinstance(res, dict) and (res.get("status") == "ERROR" or res.get("success") is False):
        return None, str(res.get("mesg") or res.get("message") or "Could not add item")[:180]
    app = WEB_SERVER.get("app")
    if app is not None:
        try:
            await app.bot.send_message(tg, added_line(p), parse_mode="HTML")
        except Exception:
            pass
    return p, None


async def web_addr_defaults(tg, sid):
    client, _sid = await _client_for(tg, sid)
    return await call(client.addresses)


async def web_addr_search(tg, sid, q):
    client, _sid = await _client_for(tg, sid)
    return await call(client.autocomplete, q[:80])


def _parse_place(det):
    det = det or {}
    comps = det.get("addressComponents") or []

    def pick(*groups):
        for g in groups:
            for c in comps:
                if any(t in (c.get("types") or []) for t in g):
                    return c.get("longName") or c.get("shortName") or ""
        return ""

    loc = (det.get("geometry") or {}).get("location") or {}
    area = pick(
        ["SUBLOCALITY_LEVEL_1", "NEIGHBORHOOD", "LOCALITY"],
        ["ADMINISTRATIVE_AREA_LEVEL_3"],
    )
    return {
        "lat": loc.get("lat"),
        "lng": loc.get("lng"),
        "pin": pick(["POSTAL_CODE"]),
        "area": area or det.get("name") or "",
        "apt": pick(["PREMISE", "SUB_PREMISE", "POINT_OF_INTEREST", "ROUTE"]),
        "desc": det.get("formattedAddress") or det.get("name") or "",
    }


async def web_addr_place(tg, sid, ptok, place_id):
    client, _sid = await _client_for(tg, sid)
    det = await call(
        client.place_details, place_id, ptok or secrets.token_hex(8)
    )
    return _parse_place(det)


async def web_addr_check(tg, sid, lat, lng):
    client, _sid = await _client_for(tg, sid)
    d = await call(client.serviceable, lat, lng)
    ecs = d.get("serviceable_ecs_info") if isinstance(d, dict) else None
    info = (ecs or {}).get("bb-b2c") or {}
    val = str(info.get("serviceable") or "unknown")
    return {"ok": val.lower().startswith("bb2"), "label": val}


async def web_addr_save(tg, sid, form):
    client, _sid = await _client_for(tg, sid)
    name = (form.get("name") or "").strip()
    phone = "".join(ch for ch in (form.get("phone") or "") if ch.isdigit())[-10:]
    house = (form.get("house") or "").strip()
    area = (form.get("area") or "").strip()
    pin = (form.get("pin") or "").strip()
    landmark = (form.get("landmark") or "").strip()
    try:
        lat = round(float(form.get("lat")), 7)
        lng = round(float(form.get("lng")), 7)
    except Exception:
        return _addr_done_page(False, "Pin the exact location on the map first.", None)
    if not (-90 <= lat <= 90 and -180 <= lng <= 180) or (lat == 0 and lng == 0):
        return _addr_done_page(False, "Pin the exact location on the map first.", None)
    if not house:
        return _addr_done_page(False, "Enter the flat / house / building number.", None)
    if len(pin) != 6 or not pin.isdigit():
        return _addr_done_page(False, "Enter a valid 6-digit pincode.", None)
    if len(phone) != 10:
        return _addr_done_page(False, "Enter a valid 10-digit recipient phone.", None)
    if not name:
        try:
            p = await call(client.member_details)
            name = " ".join(
                x for x in [p.get("first_name") or "", p.get("last_name") or ""] if x
            ).strip()
        except Exception:
            name = ""
        if not name:
            name = "Customer"
    parts = name.split()
    payload = {
        "nick": (area or "Home").split(",")[0][:20] or "Home",
        "first_name": parts[0] if parts else "",
        "last_name": " ".join(parts[1:]) if len(parts) > 1 else "",
        "contact_number": phone,
        "house_no": house,
        "apartment_name": area,
        "landmark": landmark,
        "pincode": pin,
        "area": area or pin,
        "lat": lat,
        "lng": lng,
        "is_default": 0,
    }
    try:
        await call(client.add_address, payload)
    except SessionExpired:
        return _addr_done_page(
            False,
            "BigBasket session expired. Go back to Telegram, run /login, then reopen the map link.",
            None,
        )
    except Exception as e:
        text = str(getattr(e, "args", [e])[0])
        if "mid or ((aid" in text or "Unauthorized" in text:
            return _addr_done_page(
                False,
                "BigBasket session expired. Go back to Telegram, run /login, then reopen the map link.",
                None,
            )
        return _addr_done_page(
            False,
            "BigBasket rejected the address: %s" % text,
            None,
        )
    try:
        for a in await call(client.addresses):
            if a.get("is_current_delivery"):
                payload["id"] = a.get("id")
                break
    except Exception:
        pass
    svc = {}
    try:
        svc = await web_addr_check(tg, sid, lat, lng)
    except Exception:
        svc = {}
    app = WEB_SERVER.get("app")
    if app is not None:
        try:
            await app.bot.send_message(
                tg,
                "📍 <b>Address added from map</b>\n"
                "%s, %s — %s\n"
                "👤 %s · 📞 %s\n"
                "🗺 %s, %s%s"
                % (
                    esc(house),
                    esc(area),
                    esc(pin),
                    esc(name),
                    esc(phone),
                    lat,
                    lng,
                    (
                        "\n✅ Serviceable (%s)" % esc(svc.get("label"))
                        if svc.get("ok")
                        else ""
                    ),
                ),
                parse_mode="HTML",
            )
        except Exception:
            pass
    return _addr_done_page(
        True,
        None,
        {
            "name": name,
            "phone": phone,
            "house": house,
            "area": area,
            "pin": pin,
            "lat": lat,
            "lng": lng,
            "svc": svc.get("label") or "",
            "ok_svc": svc.get("ok"),
        },
    )


def start_web(application):
    port = int(WEB_PORT or 0)
    if not port:
        return
    try:
        srv = ThreadingHTTPServer(("0.0.0.0", port), WebHandler)
    except Exception as e:
        log.warning("web ui failed to start: %s", e)
        return
    srv.daemon_threads = True
    WEB_SERVER["app"] = application
    WEB_SERVER["loop"] = asyncio.get_running_loop()
    WEB_SERVER["srv"] = srv
    threading.Thread(target=srv.serve_forever, name="bb-web", daemon=True).start()
    log.info("web ui: %s (listening on 0.0.0.0:%s)", WEB_URL_BASE, port)


async def stop_web():
    srv = WEB_SERVER.get("srv")
    if srv is None:
        return
    try:
        await asyncio.to_thread(srv.shutdown)
        srv.server_close()
    except Exception:
        pass
    WEB_SERVER.clear()


async def post_init(application: Application):
    await db_init()
    start_web(application)
    try:
        await application.bot.set_my_commands(
            [
                ("start", "main menu"),
                ("menu", "main menu"),
                ("cart", "live cart"),
                ("orders", "recent orders"),
                ("profile", "account details"),
                ("login", "login / add an account"),
                ("signup", "create an account"),
                ("search", "find products"),
                ("cancel", "cancel the current step"),
                ("help", "how to use"),
            ]
        )
    except Exception as e:
        log.warning("could not publish the command menu: %s", e)
    owner = int(OWNER_CHAT_ID or 0)
    if not owner:
        return
    rows = await db_list_sessions(owner)
    if rows or not os.path.exists(TEMPLATE_FILE):
        return
    try:
        with open(TEMPLATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        client = await asyncio.to_thread(
            BigBasket,
            session_data={
                "cookies": data.get("cookies") or {},
                "device_id": data.get("device_id"),
                "bucket": data.get("bucket"),
            },
            persist=False,
        )
        p = await asyncio.to_thread(client.member_details)
        mobile = p.get("mobile_number") or "unknown"
        sid = await db_add_session(
            owner,
            f"{p.get('first_name') or 'BigBasket'} · {mobile}",
            mobile,
            client.cookies,
            client.device_id,
            client.bucket,
        )
        CLIENTS[(owner, sid)] = client
        log.info("seeded owner session %s", mobile)
    except Exception as e:
        log.warning("owner session seed failed: %s", e)


async def on_error(update: object, ctx: ContextTypes.DEFAULT_TYPE):
    err = getattr(ctx, "error", None)
    log.error(
        "handler error on update %s",
        getattr(update, "update_id", "?"),
        exc_info=err if isinstance(err, BaseException) else True,
    )


async def post_shutdown(application: Application):
    await stop_web()
    log.info("post_shutdown: persisting %d sessions", len(CLIENTS))
    for (tg, sid), client in list(CLIENTS.items()):
        try:
            await db_update_session_cookies(tg, sid, client.cookies)
        except Exception:
            pass
    log.info("post_shutdown: closing db")
    await db_close()
    log.info("post_shutdown: done")


def main():
    if not BOT_TOKEN or ":" not in BOT_TOKEN:
        raise SystemExit(
            "BOT_TOKEN is missing.\n"
            "Export it (export BOT_TOKEN=123456:ABC…) or put a line "
            "BOT_TOKEN=123456:ABC… in a .env file next to bot.py."
        )
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .connect_timeout(30)
        .read_timeout(30)
        .write_timeout(30)
        .pool_timeout(30)
        .get_updates_connect_timeout(30)
        .get_updates_read_timeout(60)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("menu", cmd_menu))
    app.add_handler(CommandHandler("cart", cmd_cart))
    app.add_handler(CommandHandler("orders", cmd_orders))
    app.add_handler(CommandHandler("profile", cmd_profile))
    app.add_handler(CommandHandler("login", cmd_login))
    app.add_handler(CommandHandler("signup", cmd_login))
    app.add_handler(CommandHandler("search", cmd_search))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("id", cmd_id))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.LOCATION, on_location))
    app.add_handler(MessageHandler(filters.Document.ALL, on_document))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    app.add_error_handler(on_error)
    log.info("Bot starting…")
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
