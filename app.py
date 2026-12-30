# -*- coding: utf-8 -*-
"""
⚡ SPYRO MASTER CONTROLLER — Production v3 (master_app_v3.py) ⚡
Developer : 🜲 𝗦𝗣𝗬𝗥𝗢 !!
Features  :
  - 100% English UI & Messages
  - Pinned Live System Dashboard (/repin & /start force_new=True, never auto-deleted)
  - Verified 20-account HTTP POST /ingest transfer to Guest Store (NO fake success)
  - Auto-clears pending_batch ONLY after HTTP 200 + {"ok": true} from Guest Store
  - Strict Cooldown: 35 consecutive retries with ZERO accounts in between OR 2m no-account timeout
  - Auto-Resume cycle: 10m -> 10m -> 3h
  - Auto-creates/starts worker polling loop when MasterBot sends action="start"
  - Neon Postgres storage (master_state JSONB) with local JSON fallback
  - Render / UptimeRobot ready (/ and /health GET/HEAD)
"""

import os
import sys
import json
import html
import time
import threading
from datetime import datetime
from typing import Dict, Any, List, Tuple

import requests
import telebot
from telebot import types
from flask import Flask, request, jsonify

try:
    import psycopg2
except ImportError:
    psycopg2 = None

# ==================== MASTER CONFIG (SET IN RENDER ENV) ====================
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_IDS = [
    int(v.strip())
    for v in os.environ.get("ADMIN_IDS", "").split(",")
    if v.strip().isdigit()
]
MASTER_API_SECRET = os.environ.get("MASTER_API_SECRET", "").strip()
STORE_INGEST_URL = os.environ.get("STORE_INGEST_URL", "").strip()  # e.g. https://store-bot.onrender.com/ingest
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()          # Neon Postgres URL
API_HOST = "0.0.0.0"
API_PORT = int(os.environ.get("PORT", "8080"))
# ===========================================================================

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(CURRENT_DIR, "SPYRO-MASTER")
DB_FILE = os.path.join(DATA_DIR, "master_data.json")
TEMP_DIR = os.path.join(DATA_DIR, "temp_updates")

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(TEMP_DIR, exist_ok=True)

_DB_LOCK = threading.Lock()

# Thresholds
HEARTBEAT_TIMEOUT_SEC = 45
AUTO_DELETE_SEC = 40
RETRY_COOLDOWNS = [10 * 60, 10 * 60, 3 * 60 * 60]  # 10m -> 10m -> 3h
RETRY_THRESHOLD = 35          # 35 consecutive retries with ZERO accounts in between
NO_ACCOUNT_TIMEOUT_SEC = 120  # 2 minutes with zero accounts generated -> cooldown
STORE_BATCH_SIZE = 20         # Auto-transfer package size (20 accounts)


# ==================== DATABASE HELPERS ====================
def _default_db() -> Dict[str, Any]:
    return {
        "bots": {},
        "total_collected": 0,
        "total_transferred": 0,
        "last_global_success": time.time(),
        "patch_alert_sent": False,
        "update_version": 1,
        "store_ingest_url": STORE_INGEST_URL,
        "pending_batch": [],
        "seen_uids": [],
        "last_transfer_error": "",
        "dashboard_chat_id": None,
        "dashboard_msg_id": None
    }


def _init_pg() -> None:
    if not DATABASE_URL or psycopg2 is None:
        return
    try:
        with psycopg2.connect(DATABASE_URL) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS master_state (
                        id INT PRIMARY KEY,
                        data JSONB NOT NULL
                    )
                """)
            conn.commit()
        print("Neon Postgres connected and ready.", flush=True)
    except Exception as e:
        print(f"Neon DB init error: {e}", flush=True)


_init_pg()


def _load_db() -> Dict[str, Any]:
    if DATABASE_URL and psycopg2 is not None:
        try:
            with psycopg2.connect(DATABASE_URL) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT data FROM master_state WHERE id = 1")
                    row = cur.fetchone()
                    if row and row[0]:
                        db = row[0] if isinstance(row[0], dict) else json.loads(row[0])
                        for k, v in _default_db().items():
                            db.setdefault(k, v)
                        return db
            return _default_db()
        except Exception as e:
            print(f"Neon DB load error: {e}", flush=True)

    if not os.path.exists(DB_FILE):
        return _default_db()
    try:
        with open(DB_FILE, "r", encoding="utf-8") as f:
            db = json.load(f)
            for k, v in _default_db().items():
                db.setdefault(k, v)
            return db
    except Exception:
        return _default_db()


def _save_db(db: Dict[str, Any]) -> None:
    if len(db.get("seen_uids", [])) > 15000:
        db["seen_uids"] = db["seen_uids"][-10000:]

    if DATABASE_URL and psycopg2 is not None:
        try:
            with psycopg2.connect(DATABASE_URL) as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO master_state (id, data)
                        VALUES (1, %s::jsonb)
                        ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data
                    """, (json.dumps(db, ensure_ascii=False),))
                conn.commit()
            return
        except Exception as e:
            print(f"Neon DB save error: {e}", flush=True)

    tmp = DB_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(db, f, indent=2, ensure_ascii=False)
    os.replace(tmp, DB_FILE)


# ==================== HELPERS ====================
def _is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


def _fmt_remaining(ts: float) -> str:
    rem = int(ts - time.time())
    if rem <= 0:
        return "0s"
    h, r = divmod(rem, 3600)
    m, s = divmod(r, 60)
    if h > 0:
        return f"{h}h {m}m"
    if m > 0:
        return f"{m}m {s}s"
    return f"{s}s"


def _safe_delete(chat_id: int, message_id: int):
    try:
        bot.delete_message(chat_id, message_id)
    except Exception:
        pass


def _schedule_delete(chat_id: int, message_id: int, delay: float = AUTO_DELETE_SEC):
    t = threading.Timer(delay, _safe_delete, args=(chat_id, message_id))
    t.daemon = True
    t.start()


def _send_temp(chat_id: int, text: str, req_msg_id: int = None, reply_markup=None):
    if req_msg_id:
        _schedule_delete(chat_id, req_msg_id, AUTO_DELETE_SEC)
    try:
        sent = bot.send_message(chat_id, text, reply_markup=reply_markup)
        _schedule_delete(chat_id, sent.message_id, AUTO_DELETE_SEC)
        return sent
    except Exception:
        return None


def _notify_admins(text: str):
    for aid in ADMIN_IDS:
        try:
            bot.send_message(aid, text)
        except Exception:
            pass


def _get_store_ingest_url(db: Dict[str, Any]) -> str:
    return str(db.get("store_ingest_url") or STORE_INGEST_URL or "").strip()


def _cleanup_temp_files() -> int:
    removed = 0
    for fname in os.listdir(TEMP_DIR):
        fpath = os.path.join(TEMP_DIR, fname)
        try:
            if os.path.isfile(fpath):
                os.remove(fpath)
                removed += 1
        except Exception:
            pass
    return removed


def _quality_badge(info: Dict[str, Any]) -> str:
    gen = info.get("total_gen", 0)
    retries = info.get("retry_count", 0)
    if info.get("status") == "cooldown":
        return "LOW (Cooldown)"
    if retries >= 20:
        return "POOR"
    if retries >= 8:
        return "FAIR"
    if gen > 0 and retries == 0:
        return "EXCELLENT"
    return "GOOD"


# ==================== VERIFIED 20-ACCOUNT HTTP TRANSFER ====================
def _flush_pending_batch(db: Dict[str, Any], force: bool = False) -> Tuple[bool, str]:
    """
    Transfers pending accounts ONLY to STORE_INGEST_URL (POST /ingest).
    Clears pending_batch ONLY after verified HTTP 200 + {"ok": true} from Guest Store.
    """
    batch: List[Dict[str, Any]] = db.get("pending_batch", [])
    if not batch:
        return False, "Pending package buffer is empty."
    if not force and len(batch) < STORE_BATCH_SIZE:
        return False, f"Waiting for {STORE_BATCH_SIZE} accounts ({len(batch)}/{STORE_BATCH_SIZE})."

    ingest_url = _get_store_ingest_url(db)
    if not ingest_url:
        err = "STORE_INGEST_URL is not set. Use /setstoreurl <url>."
        db["last_transfer_error"] = err
        return False, err

    try:
        r = requests.post(
            ingest_url,
            json={"secret": MASTER_API_SECRET, "records": batch},
            timeout=15
        )
        if r.status_code == 200:
            try:
                body = r.json()
            except Exception:
                body = {}
            if body.get("ok"):
                sent_cnt = len(batch)
                added = body.get("added", sent_cnt)
                db["total_transferred"] = db.get("total_transferred", 0) + sent_cnt
                db["pending_batch"] = []
                db["last_transfer_error"] = ""
                print(f"VERIFIED transfer: {sent_cnt} accounts saved in Guest Store (added={added}).", flush=True)
                return True, f"Verified transfer: {sent_cnt} accounts sent (Added: {added})."
            err = f"Store API rejected payload: {body.get('error', 'unknown error')}"
        else:
            err = f"Store API HTTP {r.status_code}: {(r.text or '')[:100]}"
    except Exception as e:
        err = f"Store API connection error: {str(e)[:120]}"

    db["last_transfer_error"] = err
    print(f"Store transfer FAILED (kept {len(batch)} in buffer): {err}", flush=True)
    return False, err


# ==================== VALIDATE CONFIG & INIT BOT ====================
if not TELEGRAM_BOT_TOKEN:
    print("ERROR: Set TELEGRAM_BOT_TOKEN in Render Environment.", flush=True)
    sys.exit(1)
if not ADMIN_IDS:
    print("ERROR: Set ADMIN_IDS in Render Environment (comma-separated numeric IDs).", flush=True)
    sys.exit(1)
if len(MASTER_API_SECRET) < 32:
    print("ERROR: Set MASTER_API_SECRET in Render Environment (at least 32 characters).", flush=True)
    sys.exit(1)

bot = telebot.TeleBot(TELEGRAM_BOT_TOKEN, parse_mode="HTML")


# ==================== PINNED LIVE SYSTEM DASHBOARD ====================
def _dashboard_kb() -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("🔄 Refresh", callback_data="dash_refresh"),
        types.InlineKeyboardButton("📦 Flush Package", callback_data="dash_flush"),
        types.InlineKeyboardButton("🟢 Start All", callback_data="dash_startall"),
        types.InlineKeyboardButton("🛑 Stop All", callback_data="dash_stopall"),
    )
    return kb


def _build_dashboard_text(db: Dict[str, Any] = None) -> str:
    now = time.time()
    if db is None:
        with _DB_LOCK:
            db = _load_db()

    bots = db.get("bots", {})
    total_col = db.get("total_collected", 0)
    total_tr = db.get("total_transferred", 0)
    pending_cnt = len(db.get("pending_batch", []))
    last_ok_min = int(now - db.get("last_global_success", now)) // 60
    db_mode = "Neon Postgres" if (DATABASE_URL and psycopg2 is not None) else "Local JSON"
    store_url = _get_store_ingest_url(db) or "Not Set (/setstoreurl)"
    tr_err = db.get("last_transfer_error", "")
    upd_ver = db.get("update_version", 1)
    now_str = datetime.now().strftime("%d-%m %I:%M:%S %p")

    lines = [
        "⚡ <b>𝗦𝗣𝗬𝗥𝗢 𝗠𝗔𝗦𝗧𝗘𝗥 — 𝗟𝗜𝗩𝗘 𝗦𝗬𝗦𝗧𝗘𝗠</b> ⚡",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🗄 <b>Database        :</b> <code>{db_mode}</code>",
        f"🔄 <b>Script Version  :</b> <code>v{upd_ver}</code>",
        f"📦 <b>Collected       :</b> <code>{total_col}</code>  |  🚚 <b>Verified Sent:</b> <code>{total_tr}</code>",
        f"📤 <b>Current Package :</b> <code>{pending_cnt}/{STORE_BATCH_SIZE}</code>",
        f"🔗 <b>Store API URL   :</b> <code>{html.escape(store_url)}</code>",
    ]
    if tr_err:
        lines.append(f"⚠️ <b>Transfer Error  :</b> <code>{html.escape(tr_err[:90])}</code>")
    lines.append(f"🕒 <b>Last Account    :</b> <code>{last_ok_min}m ago</code>  |  <b>Updated:</b> <code>{now_str}</code>")
    lines.append("━━━━━━━━━━━━━━━━━━━━━━")

    if not bots:
        lines.append("<i>No worker bots have connected yet.</i>")
    else:
        for name, info in bots.items():
            last_hb = info.get("last_heartbeat", 0)
            is_alive = (now - last_hb) <= HEARTBEAT_TIMEOUT_SEC
            desired = info.get("desired_status", "running")
            st = info.get("status", "idle")
            quality = _quality_badge(info)

            if st == "cooldown" and info.get("resume_at", 0) > now:
                icon = "🟡"
                stage = info.get("cooldown_stage", 0)
                label = f"COOLDOWN ({_fmt_remaining(info['resume_at'])}, S{stage+1}/3)"
            elif not is_alive:
                icon = "⚫"
                ago = int(now - last_hb) if last_hb else -1
                label = f"OFFLINE ({ago}s ago)" if ago >= 0 else "OFFLINE (No HB)"
            elif desired == "stopped":
                icon = "🔴"
                label = "OFF"
            else:
                icon = "🟢"
                label = "ON"

            ver = info.get("version", 0)
            lines.append(
                f"{icon} <b>{html.escape(name)}</b> — <code>{label}</code> (v{ver})\n"
                f"   ├ Quality: <code>{quality}</code> | Gen: <code>{info.get('total_gen', 0)}</code>\n"
                f"   └ Consecutive Retries: <code>{info.get('retry_count', 0)}/{RETRY_THRESHOLD}</code>"
            )
    lines.append("━━━━━━━━━━━━━━━━━━━━━━")
    lines.append("<i>Pinned live dashboard • Use /help for commands • /repin to re-pin</i>")
    return "\n".join(lines)


def _update_live_dashboard(chat_id: int = None, force_new: bool = False):
    with _DB_LOCK:
        db = _load_db()
        target_chat = chat_id or db.get("dashboard_chat_id")
        msg_id = db.get("dashboard_msg_id")
        if not target_chat:
            return
        text = _build_dashboard_text(db)

    if msg_id and not force_new:
        try:
            bot.edit_message_text(text, target_chat, msg_id, reply_markup=_dashboard_kb())
            return
        except Exception:
            pass

    try:
        sent = bot.send_message(target_chat, text, reply_markup=_dashboard_kb())
        try:
            bot.pin_chat_message(target_chat, sent.message_id, disable_notification=True)
        except Exception:
            pass
        with _DB_LOCK:
            db = _load_db()
            db["dashboard_chat_id"] = target_chat
            db["dashboard_msg_id"] = sent.message_id
            _save_db(db)
    except Exception:
        pass


# ==================== BACKGROUND WATCHDOG (2m NO-ACCOUNT RULE) ====================
def _watchdog_loop():
    last_dash_refresh = 0.0
    while True:
        time.sleep(20)
        now = time.time()
        restarted_names: List[str] = []
        cooldown_alerts: List[str] = []
        send_patch_alert = False

        with _DB_LOCK:
            db = _load_db()
            bots = db.get("bots", {})
            active_bots = 0
            cd_count = 0

            for name, info in bots.items():
                st = info.get("status", "idle")
                desired = info.get("desired_status", "running")
                last_hb = info.get("last_heartbeat", 0)
                is_alive = (now - last_hb) <= HEARTBEAT_TIMEOUT_SEC

                if is_alive or st == "cooldown":
                    active_bots += 1

                if st == "cooldown":
                    cd_count += 1
                    if info.get("resume_at", 0) <= now:
                        info["status"] = "running"
                        info["desired_status"] = "running"
                        info["retry_count"] = 0
                        info["last_ok"] = now
                        info["resume_at"] = 0
                        restarted_names.append(name)
                elif desired == "running" and is_alive:
                    last_ok = info.get("last_ok") or info.get("started_at") or now
                    if (now - last_ok) >= NO_ACCOUNT_TIMEOUT_SEC:
                        stage = info.get("cooldown_stage", 0)
                        wait_s = RETRY_COOLDOWNS[min(stage, len(RETRY_COOLDOWNS) - 1)]
                        info["status"] = "cooldown"
                        info["desired_status"] = "stopped"
                        info["resume_at"] = now + wait_s
                        info["cooldown_stage"] = min(stage + 1, len(RETRY_COOLDOWNS) - 1)
                        info["retry_count"] = 0
                        cooldown_alerts.append(
                            f"🛑 <b>COOLDOWN (2m No Account):</b> <code>{html.escape(name)}</code>\n"
                            f"Zero accounts generated in the last 2 minutes.\n"
                            f"Paused. Auto-retry in <b>{_fmt_remaining(info['resume_at'])}</b>."
                        )

            if (
                active_bots >= 1
                and cd_count >= max(1, active_bots // 2)
                and (now - db.get("last_global_success", now)) > 25 * 60
                and not db.get("patch_alert_sent", False)
            ):
                db["patch_alert_sent"] = True
                send_patch_alert = True

            if restarted_names or cooldown_alerts or send_patch_alert:
                _save_db(db)

        for name in restarted_names:
            _notify_admins(
                f"♻️ <b>AUTO-RESUME:</b> Worker <code>{html.escape(name)}</code> finished cooldown and is now <b>ON (RUNNING)</b>."
            )
        for alert in cooldown_alerts:
            _notify_admins(alert)
        if send_patch_alert:
            _notify_admins(
                "🚨 <b>PATCH UPDATE ALERT</b> 🚨\n"
                "━━━━━━━━━━━━━━━━━━━━━━\n"
                "No accounts have been generated in the last <b>25+ minutes</b>.\n"
                "Update <code>worker.py</code> on GitHub and send <code>/update</code> to reload all workers."
            )

        if now - last_dash_refresh >= 60:
            last_dash_refresh = now
            _update_live_dashboard()

        _cleanup_temp_files()


threading.Thread(target=_watchdog_loop, daemon=True).start()


# ==================== TELEGRAM COMMANDS (100% ENGLISH) ====================
def _help_text() -> str:
    return (
        "⚡ <b>𝗦𝗣𝗬𝗥𝗢 𝗠𝗔𝗦𝗧𝗘𝗥 — 𝗖𝗢𝗠𝗠𝗔𝗡𝗗 𝗚𝗨𝗜𝗗𝗘</b> ⚡\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "🔹 <code>/start</code> — Boot system, pin live dashboard &amp; turn all bots ON\n"
        "🔹 <code>/repin</code> — Force-send &amp; pin a fresh live dashboard\n"
        "🔹 <code>/help</code> — Show this command guide\n"
        "🔹 <code>/condition</code> — Refresh pinned live dashboard\n"
        "🔹 <code>/update</code> — Trigger remote GitHub update on all workers\n"
        "🔹 <code>/startall</code> | <code>/stopall</code> — Turn all bots ON / OFF\n"
        "🔹 <code>/startbot &lt;name&gt;</code> | <code>/stop &lt;name&gt;</code> — Control one bot\n"
        "🔹 <code>/setstoreurl &lt;url&gt;</code> — Set Guest Store HTTP /ingest URL\n"
        "🔹 <code>/flushstore</code> — Force-send current package (verified)\n"
        "🔹 <code>/bots</code> | <code>/delbot &lt;name&gt;</code> — List or remove workers\n"
        "🔹 <code>/cleanup</code> — Delete temporary files\n"
        "🔹 <code>/backup</code> — Download master state JSON backup\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "<i>Temp messages auto-delete after 40s. Dashboard stays pinned.</i>"
    )


@bot.message_handler(commands=["repin"])
def handle_repin(message):
    if not _is_admin(message.from_user.id):
        return
    _schedule_delete(message.chat.id, message.message_id, AUTO_DELETE_SEC)
    _update_live_dashboard(chat_id=message.chat.id, force_new=True)


@bot.message_handler(commands=["start"])
def handle_start(message):
    if not _is_admin(message.from_user.id):
        return
    _schedule_delete(message.chat.id, message.message_id, AUTO_DELETE_SEC)
    now = time.time()
    with _DB_LOCK:
        db = _load_db()
        for info in db.get("bots", {}).values():
            info["desired_status"] = "running"
            info["status"] = "running"
            info["retry_count"] = 0
            info["last_ok"] = now
            info["started_at"] = now
            info["cooldown_stage"] = 0
            info["resume_at"] = 0
        _save_db(db)

    _update_live_dashboard(chat_id=message.chat.id, force_new=True)
    _send_temp(
        message.chat.id,
        "🟢 <b>Master System Started!</b>\n"
        "All connected workers are set to <b>ON</b> and the live dashboard is pinned.\n"
        "Use <code>/help</code> anytime to view commands."
    )


@bot.message_handler(commands=["help"])
def handle_help(message):
    if not _is_admin(message.from_user.id):
        return
    _send_temp(message.chat.id, _help_text(), message.message_id)


@bot.message_handler(commands=["condition", "status"])
def handle_condition(message):
    if not _is_admin(message.from_user.id):
        return
    _schedule_delete(message.chat.id, message.message_id, AUTO_DELETE_SEC)
    _update_live_dashboard(chat_id=message.chat.id, force_new=False)


@bot.message_handler(commands=["update"])
def handle_update(message):
    if not _is_admin(message.from_user.id):
        return
    with _DB_LOCK:
        db = _load_db()
        new_ver = int(db.get("update_version", 1)) + 1
        db["update_version"] = new_ver
        _save_db(db)
    _update_live_dashboard(chat_id=message.chat.id)
    _send_temp(
        message.chat.id,
        f"🔄 <b>Remote update triggered (v{new_ver}).</b>\n"
        "Workers will pull the latest <code>worker.py</code> from GitHub and restart within ~15 seconds.",
        message.message_id
    )


@bot.message_handler(commands=["setstoreurl"])
def handle_setstoreurl(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        _send_temp(message.chat.id, "Usage: <code>/setstoreurl https://your-store.onrender.com/ingest</code>", message.message_id)
        return
    url = parts[1].strip()
    with _DB_LOCK:
        db = _load_db()
        db["store_ingest_url"] = url
        db["last_transfer_error"] = ""
        _save_db(db)
    _update_live_dashboard(chat_id=message.chat.id)
    _send_temp(message.chat.id, f"✅ Store API URL updated:\n<code>{html.escape(url)}</code>", message.message_id)


@bot.message_handler(commands=["flushstore"])
def handle_flushstore(message):
    if not _is_admin(message.from_user.id):
        return
    with _DB_LOCK:
        db = _load_db()
        ok, msg = _flush_pending_batch(db, force=True)
        _save_db(db)
    _update_live_dashboard(chat_id=message.chat.id)
    _send_temp(message.chat.id, f"{'✅' if ok else '❌'} {html.escape(msg)}", message.message_id)


@bot.message_handler(commands=["bots"])
def handle_bots(message):
    if not _is_admin(message.from_user.id):
        return
    now = time.time()
    with _DB_LOCK:
        bots = _load_db().get("bots", {})
    if not bots:
        _send_temp(message.chat.id, "📭 No bots are currently connected.", message.message_id)
        return
    lines = ["🤖 <b>𝗖𝗢𝗡𝗡𝗘𝗖𝗧𝗘𝗗 𝗪𝗢𝗥𝗞𝗘𝗥𝗦</b>\n━━━━━━━━━━━━━━━━━━━━━━"]
    for name, info in bots.items():
        alive = "ONLINE" if (now - info.get("last_heartbeat", 0)) <= HEARTBEAT_TIMEOUT_SEC else "OFFLINE"
        lines.append(
            f"• <b>{html.escape(name)}</b> | {alive} | Target: <code>{info.get('desired_status', 'running').upper()}</code> | Quality: <code>{_quality_badge(info)}</code>"
        )
    _send_temp(message.chat.id, "\n".join(lines), message.message_id)


@bot.message_handler(commands=["delbot"])
def handle_delbot(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 2:
        _send_temp(message.chat.id, "Usage: <code>/delbot &lt;name&gt;</code>", message.message_id)
        return
    name = parts[1].strip()
    with _DB_LOCK:
        db = _load_db()
        if name not in db["bots"]:
            _send_temp(message.chat.id, f"⚠️ Bot <code>{html.escape(name)}</code> not found.", message.message_id)
            return
        del db["bots"][name]
        _save_db(db)
    _update_live_dashboard(chat_id=message.chat.id)
    _send_temp(message.chat.id, f"🗑 Bot <b>{html.escape(name)}</b> removed.", message.message_id)


@bot.message_handler(commands=["startall", "stopall"])
def handle_all_control(message):
    if not _is_admin(message.from_user.id):
        return
    now = time.time()
    action = "running" if message.text.startswith("/startall") else "stopped"
    with _DB_LOCK:
        db = _load_db()
        for info in db["bots"].values():
            info["desired_status"] = action
            info["status"] = action
            if action == "running":
                info["retry_count"] = 0
                info["last_ok"] = now
                info["started_at"] = now
                info["cooldown_stage"] = 0
                info["resume_at"] = 0
        _save_db(db)
    _update_live_dashboard(chat_id=message.chat.id)
    _send_temp(message.chat.id, f"✅ All bots set to <b>{'ON' if action == 'running' else 'OFF'}</b>.", message.message_id)


@bot.message_handler(commands=["startbot", "stop"])
def handle_single_control(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 2:
        _send_temp(message.chat.id, "Usage: <code>/stop &lt;name&gt;</code> or <code>/startbot &lt;name&gt;</code>", message.message_id)
        return
    now = time.time()
    name = parts[1].strip()
    action = "running" if message.text.startswith("/startbot") else "stopped"
    with _DB_LOCK:
        db = _load_db()
        if name not in db["bots"]:
            _send_temp(message.chat.id, f"⚠️ Bot <code>{html.escape(name)}</code> not found.", message.message_id)
            return
        info = db["bots"][name]
        info["desired_status"] = action
        info["status"] = action
        if action == "running":
            info["retry_count"] = 0
            info["last_ok"] = now
            info["started_at"] = now
            info["cooldown_stage"] = 0
            info["resume_at"] = 0
        _save_db(db)
    _update_live_dashboard(chat_id=message.chat.id)
    _send_temp(message.chat.id, f"✅ Bot <b>{html.escape(name)}</b> set to <b>{'ON' if action == 'running' else 'OFF'}</b>.", message.message_id)


@bot.message_handler(commands=["cleanup"])
def handle_cleanup(message):
    if not _is_admin(message.from_user.id):
        return
    removed = _cleanup_temp_files()
    _send_temp(message.chat.id, f"🧹 Cleanup complete. Removed <code>{removed}</code> temporary files.", message.message_id)


@bot.message_handler(commands=["backup"])
def handle_backup(message):
    if not _is_admin(message.from_user.id):
        return
    _schedule_delete(message.chat.id, message.message_id, AUTO_DELETE_SEC)
    with _DB_LOCK:
        db = _load_db()
    backup_path = os.path.join(TEMP_DIR, f"SPYRO_MASTER_BACKUP_{int(time.time())}.json")
    try:
        with open(backup_path, "w", encoding="utf-8") as f:
            json.dump(db, f, indent=2, ensure_ascii=False)
        with open(backup_path, "rb") as f:
            bot.send_document(message.chat.id, f, caption="💾 <b>SPYRO Master State Backup</b>")
    finally:
        if os.path.exists(backup_path):
            os.remove(backup_path)


# ==================== DASHBOARD CALLBACKS ====================
@bot.callback_query_handler(func=lambda call: call.data.startswith("dash_"))
def handle_dash_callbacks(call):
    if not _is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "Unauthorized.", show_alert=True)
        return

    action = call.data
    chat_id = call.message.chat.id

    if action == "dash_refresh":
        _update_live_dashboard(chat_id=chat_id, force_new=False)
        bot.answer_callback_query(call.id, "Dashboard refreshed.")
        return

    if action == "dash_flush":
        with _DB_LOCK:
            db = _load_db()
            ok, msg = _flush_pending_batch(db, force=True)
            _save_db(db)
        _update_live_dashboard(chat_id=chat_id, force_new=False)
        bot.answer_callback_query(call.id, msg[:180], show_alert=not ok)
        return

    if action in ("dash_startall", "dash_stopall"):
        now = time.time()
        target = "running" if action == "dash_startall" else "stopped"
        with _DB_LOCK:
            db = _load_db()
            for info in db["bots"].values():
                info["desired_status"] = target
                info["status"] = target
                if target == "running":
                    info["retry_count"] = 0
                    info["last_ok"] = now
                    info["started_at"] = now
                    info["cooldown_stage"] = 0
                    info["resume_at"] = 0
            _save_db(db)
        _update_live_dashboard(chat_id=chat_id, force_new=False)
        bot.answer_callback_query(call.id, f"All bots set to {'ON' if target == 'running' else 'OFF'}.")


# ==================== MASTER HTTP API ====================
app = Flask(__name__)


@app.route("/", methods=["GET", "HEAD"])
@app.route("/health", methods=["GET", "HEAD"])
def api_health():
    return jsonify({"ok": True, "service": "SPYRO_MASTER"})


@app.route("/report", methods=["POST"])
def api_report():
    data = request.get_json(silent=True) or {}
    if data.get("secret") != MASTER_API_SECRET:
        return jsonify({"ok": False, "error": "unauthorized"}), 401

    bot_name = str(data.get("bot_name", "unknown")).strip()
    event = str(data.get("event", "")).strip()
    now = time.time()
    should_refresh_dash = False

    with _DB_LOCK:
        db = _load_db()
        if bot_name not in db["bots"]:
            db["bots"][bot_name] = {
                "desired_status": "running",
                "status": "running",
                "last_heartbeat": now,
                "started_at": now,
                "version": 0,
                "retry_count": 0,
                "cooldown_stage": 0,
                "resume_at": 0,
                "total_gen": 0,
                "last_ok": now,
                "last_err": ""
            }
            should_refresh_dash = True

        info = db["bots"][bot_name]
        info["last_heartbeat"] = now

        if event == "heartbeat":
            ver = data.get("version")
            if ver is not None:
                info["version"] = int(ver)

        elif event == "account":
            uid = str(data.get("uid", "")).strip()
            pw = str(data.get("password", "")).strip()
            if uid and uid not in db["seen_uids"]:
                db["seen_uids"].append(uid)
                db["total_collected"] = db.get("total_collected", 0) + 1
                info["total_gen"] = info.get("total_gen", 0) + 1
                info["retry_count"] = 0
                info["cooldown_stage"] = 0
                info["last_ok"] = now
                db["last_global_success"] = now
                db["patch_alert_sent"] = False

                record = {
                    "uid": uid,
                    "password": pw,
                    "account_id": data.get("account_id", ""),
                    "nickname": data.get("nickname", ""),
                    "region": data.get("region", ""),
                    "level": data.get("level"),
                    "status": data.get("status", "ACTIVE"),
                    "bio_status": data.get("bio_status", False),
                    "equip_status": data.get("equip_status", {})
                }
                db["pending_batch"].append(record)
                if len(db["pending_batch"]) >= STORE_BATCH_SIZE:
                    _flush_pending_batch(db, force=False)
                should_refresh_dash = True

        elif event == "retry":
            info["retry_count"] = info.get("retry_count", 0) + 1
            info["last_err"] = str(data.get("error", ""))[:120]

            if info["retry_count"] >= RETRY_THRESHOLD and info.get("status") != "cooldown":
                stage = info.get("cooldown_stage", 0)
                wait_s = RETRY_COOLDOWNS[min(stage, len(RETRY_COOLDOWNS) - 1)]
                info["status"] = "cooldown"
                info["desired_status"] = "stopped"
                info["resume_at"] = now + wait_s
                info["cooldown_stage"] = min(stage + 1, len(RETRY_COOLDOWNS) - 1)
                info["retry_count"] = 0
                should_refresh_dash = True
                _notify_admins(
                    f"🛑 <b>COOLDOWN ({RETRY_THRESHOLD} Consecutive Retries):</b> <code>{html.escape(bot_name)}</code>\n"
                    f"Hit {RETRY_THRESHOLD} retries with zero accounts generated in between.\n"
                    f"Paused. Auto-retry in <b>{_fmt_remaining(info['resume_at'])}</b>."
                )

        if info.get("status") == "cooldown" or info.get("desired_status") == "stopped":
            action = "stop"
        else:
            action = "start"

        update_version = int(db.get("update_version", 1))
        _save_db(db)

    if should_refresh_dash:
        _update_live_dashboard()

    return jsonify({
        "ok": True,
        "action": action,
        "update_version": update_version
    })


def _run_api():
    app.run(host=API_HOST, port=API_PORT, debug=False, use_reloader=False)


if __name__ == "__main__":
    print(f"SPYRO MASTER v3 API listening on {API_HOST}:{API_PORT}", flush=True)
    threading.Thread(target=_run_api, daemon=True).start()
    print("SPYRO MASTER v3 Telegram Bot is running...", flush=True)
    bot.infinity_polling(timeout=30, long_polling_timeout=30)
