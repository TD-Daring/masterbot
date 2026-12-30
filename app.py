# -*- coding: utf-8 -*-
"""
⚡ SPYRO MASTER CONTROLLER — Production Edition (master_app.py) ⚡
Developer : 🜲 𝗦𝗣𝗬𝗥𝗢 !!
Features  :
  - Neon Postgres Storage (master_state JSONB) with local JSON fallback
  - Remote /update Trigger (bumps update_version -> boot.py pulls latest worker.py)
  - 45s Heartbeat Offline Detector (accurate RUNNING vs OFFLINE status)
  - 40s Auto-Delete on all commands & normal replies
  - Central Guest Store Forwarder (/setstore, /flushstore, auto-batch TXT every 25 IDs)
  - Strict UID Deduplication (seen_uids)
  - Smart 10m-10m-3h Cooldown (20 back-to-back retries within 3 minutes)
  - Patch Update Detector + Auto Cleanup + Secured Admin-Only Panel
  - UptimeRobot-ready / and /health (GET & HEAD)
"""

# ==================== MASTER CONFIG (SET IN RENDER ENV) ====================
import os

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_IDS = [
    int(v.strip())
    for v in os.environ.get("ADMIN_IDS", "").split(",")
    if v.strip().isdigit()
]
MASTER_API_SECRET = os.environ.get("MASTER_API_SECRET", "").strip()
STORE_BOT_CHAT_ID = os.environ.get("STORE_BOT_CHAT_ID", "").strip()  # Optional default
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()            # Neon Postgres URL
API_HOST = "0.0.0.0"
API_PORT = int(os.environ.get("PORT", "8080"))
# ===========================================================================

import sys
import json
import html
import time
import zipfile
import threading
from typing import Dict, Any, List

import requests
import telebot
from flask import Flask, request, jsonify

try:
    import psycopg2
except ImportError:
    psycopg2 = None

# ==================== PATHS ====================
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(CURRENT_DIR, "SPYRO-MASTER")
DB_FILE = os.path.join(DATA_DIR, "master_data.json")
TEMP_DIR = os.path.join(DATA_DIR, "temp_updates")

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(TEMP_DIR, exist_ok=True)

_DB_LOCK = threading.Lock()
_WAITING_UPDATE: Dict[int, bool] = {}

# Thresholds
HEARTBEAT_TIMEOUT_SEC = 45    # No heartbeat in 45s -> OFFLINE
AUTO_DELETE_SEC = 40          # Auto-delete commands & normal bot replies after 40s
RETRY_COOLDOWNS = [10 * 60, 10 * 60, 3 * 60 * 60]  # 10m -> 10m -> 3h
RETRY_THRESHOLD = 20          # 20 back-to-back retries
RETRY_WINDOW_SEC = 180        # within 3 minutes
STORE_BATCH_SIZE = 25         # Auto-send deduplicated .txt batch every 25 new accounts


# ==================== DATABASE HELPERS (NEON POSTGRES + FALLBACK) ====================
def _default_db() -> Dict[str, Any]:
    return {
        "bots": {},               # name -> {token, api_url, desired_status, status, last_heartbeat, retry_count, retry_window_start, cooldown_stage, resume_at, total_gen, last_ok, last_err, version}
        "total_collected": 0,
        "last_global_success": time.time(),
        "patch_alert_sent": False,
        "update_version": 1,      # Incremented on /update -> triggers boot.py reload
        "store_chat_id": STORE_BOT_CHAT_ID,
        "pending_batch": [],      # List of "uid:password" waiting for next .txt batch
        "seen_uids": []           # Strict deduplication list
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
        print("✅ Neon Postgres connected and ready!", flush=True)
    except Exception as e:
        print(f"⚠️ Neon DB init error: {e}", flush=True)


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
                        # Ensure all newer keys exist
                        for k, v in _default_db().items():
                            db.setdefault(k, v)
                        return db
            return _default_db()
        except Exception as e:
            print(f"⚠️ Neon DB load error: {e}", flush=True)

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
    # Keep seen_uids capped to prevent memory/DB bloat
    if len(db.get("seen_uids", [])) > 20000:
        db["seen_uids"] = db["seen_uids"][-15000:]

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
            print(f"⚠️ Neon DB save error: {e}", flush=True)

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


def _send_temp(chat_id: int, text: str, req_msg_id: int = None):
    """Reply send karta hai aur command + reply dono ko 40s baad delete karta hai."""
    if req_msg_id:
        _schedule_delete(chat_id, req_msg_id, AUTO_DELETE_SEC)
    try:
        sent = bot.send_message(chat_id, text)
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


def _get_store_chat_id(db: Dict[str, Any]) -> str:
    return str(db.get("store_chat_id") or STORE_BOT_CHAT_ID or "").strip()


def _flush_pending_batch(db: Dict[str, Any], force: bool = False) -> bool:
    """Deduplicated pending_batch ko .txt file ke roop mein store chat/admins ko bhejta hai."""
    batch: List[str] = db.get("pending_batch", [])
    if not batch:
        return False
    if not force and len(batch) < STORE_BATCH_SIZE:
        return False

    target_chat = _get_store_chat_id(db)
    targets = [target_chat] if target_chat else [str(aid) for aid in ADMIN_IDS]
    fname = f"SPYRO_STORE_BATCH_{int(time.time())}_{len(batch)}.txt"
    fpath = os.path.join(TEMP_DIR, fname)

    try:
        with open(fpath, "w", encoding="utf-8") as f:
            f.write("\n".join(batch) + "\n")
        for tid in targets:
            try:
                with open(fpath, "rb") as f:
                    bot.send_document(
                        tid, f,
                        caption=f"📦 <b>SPYRO Store Batch</b> — <code>{len(batch)}</code> unique accounts"
                    )
            except Exception as e:
                print(f"⚠️ Store batch send error to {tid}: {e}", flush=True)
        db["pending_batch"] = []
        return True
    finally:
        try:
            if os.path.exists(fpath):
                os.remove(fpath)
        except Exception:
            pass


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


# ==================== VALIDATE CONFIG & INIT BOT ====================
if not TELEGRAM_BOT_TOKEN:
    print("ERROR: Set TELEGRAM_BOT_TOKEN in Render Environment.", flush=True)
    sys.exit(1)
if not ADMIN_IDS:
    print("ERROR: Set ADMIN_IDS in Render Environment (comma-separated numeric Telegram IDs).", flush=True)
    sys.exit(1)
if len(MASTER_API_SECRET) < 32:
    print("ERROR: Set MASTER_API_SECRET in Render Environment (at least 32 characters).", flush=True)
    sys.exit(1)

bot = telebot.TeleBot(TELEGRAM_BOT_TOKEN, parse_mode="HTML")


# ==================== STATUS DASHBOARD ====================
def _build_condition_text() -> str:
    now = time.time()
    with _DB_LOCK:
        db = _load_db()
    bots = db.get("bots", {})
    total_col = db.get("total_collected", 0)
    pending_cnt = len(db.get("pending_batch", []))
    last_ok_min = int(now - db.get("last_global_success", now)) // 60
    db_mode = "Neon Postgres" if (DATABASE_URL and psycopg2 is not None) else "Local JSON"
    store_id = _get_store_chat_id(db) or "Not Set (/setstore)"
    upd_ver = db.get("update_version", 1)

    lines = [
        "⚡ <b>𝗦𝗣𝗬𝗥𝗢 𝗠𝗔𝗦𝗧𝗘𝗥 — 𝗟𝗜𝗩𝗘 𝗖𝗢𝗡𝗗𝗜𝗧𝗜𝗢𝗡</b> ⚡",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🗄 <b>Database        :</b> <code>{db_mode}</code>",
        f"🔄 <b>Script Version  :</b> <code>v{upd_ver}</code>",
        f"📦 <b>Total Collected :</b> <code>{total_col}</code> (Batch: <code>{pending_cnt}/{STORE_BATCH_SIZE}</code>)",
        f"🏪 <b>Store Chat ID   :</b> <code>{html.escape(store_id)}</code>",
        f"🕒 <b>Last Global ID  :</b> <code>{last_ok_min}m ago</code>",
        "━━━━━━━━━━━━━━━━━━━━━━",
    ]
    if not bots:
        lines.append("<i>Abhi koi worker bot connect nahi hua hai.</i>")
    else:
        for name, info in bots.items():
            last_hb = info.get("last_heartbeat", 0)
            is_alive = (now - last_hb) <= HEARTBEAT_TIMEOUT_SEC
            desired = info.get("desired_status", "running")
            st = info.get("status", "idle")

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
                label = "STOPPED"
            else:
                icon = "🟢"
                label = "RUNNING"

            ver = info.get("version", 0)
            lines.append(
                f"{icon} <b>{html.escape(name)}</b> — <code>{label}</code> (v{ver})\n"
                f"   ├ Gen: <code>{info.get('total_gen', 0)}</code> | Retries: <code>{info.get('retry_count', 0)}/{RETRY_THRESHOLD}</code>"
            )
    lines.append("━━━━━━━━━━━━━━━━━━━━━━")
    lines.append("<i>(Ye message 40s mein auto-delete ho jayega)</i>")
    return "\n".join(lines)


# ==================== BACKGROUND WATCHDOG ====================
def _watchdog_loop():
    while True:
        time.sleep(20)
        now = time.time()
        restarted_names: List[str] = []
        send_patch_alert = False

        with _DB_LOCK:
            db = _load_db()
            bots = db.get("bots", {})
            active_bots = 0
            cd_count = 0

            for name, info in bots.items():
                st = info.get("status", "idle")
                last_hb = info.get("last_heartbeat", 0)
                if (now - last_hb) <= HEARTBEAT_TIMEOUT_SEC or st == "cooldown":
                    active_bots += 1
                if st == "cooldown":
                    cd_count += 1
                    if info.get("resume_at", 0) <= now:
                        info["status"] = "running"
                        info["desired_status"] = "running"
                        info["retry_count"] = 0
                        info["retry_window_start"] = 0
                        info["resume_at"] = 0
                        restarted_names.append(name)

            if (
                active_bots >= 1
                and cd_count >= max(1, active_bots // 2)
                and (now - db.get("last_global_success", now)) > 25 * 60
                and not db.get("patch_alert_sent", False)
            ):
                db["patch_alert_sent"] = True
                send_patch_alert = True

            if restarted_names or send_patch_alert:
                _save_db(db)

        for name in restarted_names:
            _notify_admins(
                f"♻️ <b>AUTO-RESUME:</b> Worker bot <code>{html.escape(name)}</code> cooldown ke baad wapas <b>RUNNING</b> signal par aa gaya hai!"
            )

        if send_patch_alert:
            _notify_admins(
                "🚨 <b>𝗣𝗔𝗧𝗖𝗛 𝗨𝗣𝗗𝗔𝗧𝗘 𝗔𝗟𝗘𝗥𝗧 !!</b> 🚨\n"
                "━━━━━━━━━━━━━━━━━━━━━━\n"
                "Shayad Garena ne <b>patch update</b> kar diya hai!\n"
                "Pichhle <b>25+ minutes</b> se ek bhi account generate nahi hua aur bots cooldown mein ja rahe hain.\n\n"
                "💡 GitHub par <code>worker.py</code> update karke <code>/update</code> bhejein."
            )

        _cleanup_temp_files()


threading.Thread(target=_watchdog_loop, daemon=True).start()


# ==================== TELEGRAM COMMANDS ====================
@bot.message_handler(commands=["start", "help"])
def handle_start(message):
    if not _is_admin(message.from_user.id):
        return
    txt = (
        "⚡ <b>𝗦𝗣𝗬𝗥𝗢 𝗠𝗔𝗦𝗧𝗘𝗥 𝗖𝗢𝗡𝗧𝗥𝗢𝗟𝗟𝗘𝗥</b> ⚡\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "📌 <b>Commands (Auto-delete: 40s):</b>\n"
        "🔹 <code>/condition</code> — Live accurate status (45s HB check)\n"
        "🔹 <code>/update</code> — Saare bots ko GitHub se latest script pull karwayein\n"
        "🔹 <code>/startall</code> | <code>/stopall</code> — Sab bots start/stop karein\n"
        "🔹 <code>/startbot &lt;name&gt;</code> | <code>/stop &lt;name&gt;</code>\n"
        "🔹 <code>/setstore &lt;chat_id&gt;</code> — Guest Store channel/group set karein\n"
        "🔹 <code>/flushstore</code> — Pending accounts ki .txt file turant bhejein\n"
        "🔹 <code>/bots</code> | <code>/delbot &lt;name&gt;</code>\n"
        "🔹 <code>/cleanup</code> — Temp files delete karein\n"
        "🔹 <code>/backup</code> — Master DB backup download karein\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "👑 <i>Developed by 🜲 𝗦𝗣𝗬𝗥𝗢 !!</i>"
    )
    _send_temp(message.chat.id, txt, message.message_id)


@bot.message_handler(commands=["condition", "status"])
def handle_condition(message):
    if not _is_admin(message.from_user.id):
        return
    _send_temp(message.chat.id, _build_condition_text(), message.message_id)


@bot.message_handler(commands=["update"])
def handle_update(message):
    """Remote /update: increments update_version so all boot.py workers re-pull from GitHub."""
    if not _is_admin(message.from_user.id):
        return
    with _DB_LOCK:
        db = _load_db()
        new_ver = int(db.get("update_version", 1)) + 1
        db["update_version"] = new_ver
        _save_db(db)
    _send_temp(
        message.chat.id,
        f"🔄 <b>REMOTE UPDATE TRIGGERED (v{new_ver})!</b>\n"
        f"Agle <b>15 seconds</b> mein sabhi connected worker bots GitHub se latest <code>worker.py</code> pull karke khud restart ho jayenge.",
        message.message_id
    )


@bot.message_handler(commands=["setstore"])
def handle_setstore(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 2:
        _send_temp(message.chat.id, "❌ <b>Use:</b> <code>/setstore &lt;channel_or_group_chat_id&gt;</code>", message.message_id)
        return
    cid = parts[1].strip()
    with _DB_LOCK:
        db = _load_db()
        db["store_chat_id"] = cid
        _save_db(db)
    _send_temp(message.chat.id, f"✅ Store Chat ID set to <code>{html.escape(cid)}</code>!", message.message_id)


@bot.message_handler(commands=["flushstore"])
def handle_flushstore(message):
    if not _is_admin(message.from_user.id):
        return
    with _DB_LOCK:
        db = _load_db()
        ok = _flush_pending_batch(db, force=True)
        if ok:
            _save_db(db)
    msg = "✅ Pending batch `.txt` file store par bhej di gayi hai!" if ok else "📭 Pending batch abhi empty hai."
    _send_temp(message.chat.id, msg, message.message_id)


@bot.message_handler(commands=["bots"])
def handle_bots(message):
    if not _is_admin(message.from_user.id):
        return
    now = time.time()
    with _DB_LOCK:
        bots = _load_db().get("bots", {})
    if not bots:
        _send_temp(message.chat.id, "📭 Koi bot registered/connected nahi hai.", message.message_id)
        return
    lines = ["🤖 <b>𝗖𝗢𝗡𝗡𝗘𝗖𝗧𝗘𝗗 𝗕𝗢𝗧𝗦</b>\n━━━━━━━━━━━━━━━━━━━━━━"]
    for name, info in bots.items():
        alive = "🟢 LIVE" if (now - info.get("last_heartbeat", 0)) <= HEARTBEAT_TIMEOUT_SEC else "⚫ OFFLINE"
        lines.append(f"• <b>{html.escape(name)}</b> | {alive} | Target: <code>{info.get('desired_status', 'running').upper()}</code>")
    _send_temp(message.chat.id, "\n".join(lines), message.message_id)


@bot.message_handler(commands=["delbot"])
def handle_delbot(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 2:
        _send_temp(message.chat.id, "❌ <b>Use:</b> <code>/delbot &lt;name&gt;</code>", message.message_id)
        return
    name = parts[1].strip()
    with _DB_LOCK:
        db = _load_db()
        if name not in db["bots"]:
            _send_temp(message.chat.id, f"⚠️ Bot <code>{html.escape(name)}</code> nahi mila.", message.message_id)
            return
        del db["bots"][name]
        _save_db(db)
    _send_temp(message.chat.id, f"🗑 Bot <b>{html.escape(name)}</b> remove kar diya gaya.", message.message_id)


@bot.message_handler(commands=["startall", "stopall"])
def handle_all_control(message):
    if not _is_admin(message.from_user.id):
        return
    action = "running" if message.text.startswith("/startall") else "stopped"
    with _DB_LOCK:
        db = _load_db()
        for info in db["bots"].values():
            info["desired_status"] = action
            info["status"] = action
            if action == "running":
                info["retry_count"] = 0
                info["retry_window_start"] = 0
                info["cooldown_stage"] = 0
                info["resume_at"] = 0
        _save_db(db)
    icon = "🟢" if action == "running" else "🛑"
    _send_temp(message.chat.id, f"{icon} Sabhi bots ko <b>{action.upper()}</b> signal set kar diya gaya (15s mein apply hoga)!", message.message_id)


@bot.message_handler(commands=["startbot", "stop"])
def handle_single_control(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 2:
        _send_temp(message.chat.id, "❌ <b>Use:</b> <code>/stop &lt;name&gt;</code> ya <code>/startbot &lt;name&gt;</code>", message.message_id)
        return
    name = parts[1].strip()
    action = "running" if message.text.startswith("/startbot") else "stopped"
    with _DB_LOCK:
        db = _load_db()
        if name not in db["bots"]:
            _send_temp(message.chat.id, f"⚠️ Bot <code>{html.escape(name)}</code> nahi mila.", message.message_id)
            return
        info = db["bots"][name]
        info["desired_status"] = action
        info["status"] = action
        if action == "running":
            info["retry_count"] = 0
            info["retry_window_start"] = 0
            info["cooldown_stage"] = 0
            info["resume_at"] = 0
        _save_db(db)
    _send_temp(message.chat.id, f"✅ Bot <b>{html.escape(name)}</b> → <code>{action.upper()}</code> (15s mein apply hoga)", message.message_id)


@bot.message_handler(commands=["cleanup"])
def handle_cleanup(message):
    if not _is_admin(message.from_user.id):
        return
    removed = _cleanup_temp_files()
    _send_temp(message.chat.id, f"🧹 <b>Cleanup Done!</b> <code>{removed}</code> temp files delete kar di gayi.", message.message_id)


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
            bot.send_document(message.chat.id, f, caption="💾 <b>SPYRO MASTER DB Backup</b>")
        _cleanup_temp_files()
    except Exception as e:
        _send_temp(message.chat.id, f"❌ Backup error: <code>{html.escape(str(e))}</code>")


# ==================== MASTER HTTP API ====================
app = Flask(__name__)


@app.route("/", methods=["GET", "HEAD"])
@app.route("/health", methods=["GET", "HEAD"])
def api_health():
    return jsonify({"ok": True, "service": "SPYRO_MASTER"})


@app.route("/report", methods=["POST"])
def api_report():
    """
    Worker bots (boot.py + worker.py) call POST /report with JSON:
    - event: "heartbeat" | "account" | "retry"
    Returns: {"ok": True, "action": "start"|"stop"|"continue", "update_version": N}
    """
    data = request.get_json(silent=True) or {}
    if data.get("secret") != MASTER_API_SECRET:
        return jsonify({"ok": False, "error": "unauthorized"}), 401

    bot_name = str(data.get("bot_name", "unknown")).strip()
    event = str(data.get("event", "")).strip()
    now = time.time()

    with _DB_LOCK:
        db = _load_db()
        if bot_name not in db["bots"]:
            db["bots"][bot_name] = {
                "desired_status": "running",
                "status": "running",
                "last_heartbeat": now,
                "version": 0,
                "retry_count": 0,
                "retry_window_start": 0,
                "cooldown_stage": 0,
                "resume_at": 0,
                "total_gen": 0,
                "last_ok": 0,
                "last_err": ""
            }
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
                info["retry_window_start"] = 0
                info["cooldown_stage"] = 0
                info["last_ok"] = now
                db["last_global_success"] = now
                db["patch_alert_sent"] = False

                # Real-time single message forward to store (if set)
                store_id = _get_store_chat_id(db)
                if store_id:
                    try:
                        bot.send_message(store_id, f"<code>{uid}:{pw}</code>")
                    except Exception as e:
                        print(f"⚠️ Store forward error: {e}", flush=True)

                # Add to deduplicated batch TXT queue
                db["pending_batch"].append(f"{uid}:{pw}")
                if len(db["pending_batch"]) >= STORE_BATCH_SIZE:
                    _flush_pending_batch(db, force=False)

        elif event == "retry":
            win_start = info.get("retry_window_start", 0)
            if not win_start or (now - win_start) > RETRY_WINDOW_SEC:
                info["retry_window_start"] = now
                info["retry_count"] = 1
            else:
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
                info["retry_window_start"] = 0
                _notify_admins(
                    f"🛑 <b>COOLDOWN TRIGGERED:</b> <code>{html.escape(bot_name)}</code>\n"
                    f"3 min mein {RETRY_THRESHOLD}+ back-to-back retries detect hue! Bot rok diya gaya hai.\n"
                    f"⏳ Next auto-restart: <b>{_fmt_remaining(info['resume_at'])}</b> baad."
                )

        # Decide action for worker
        if info.get("status") == "cooldown" or info.get("desired_status") == "stopped":
            action = "stop"
        else:
            action = "start"

        update_version = int(db.get("update_version", 1))
        _save_db(db)

    return jsonify({
        "ok": True,
        "action": action,
        "update_version": update_version
    })


def _run_api():
    app.run(host=API_HOST, port=API_PORT, debug=False, use_reloader=False)


if __name__ == "__main__":
    print(f"⚡ SPYRO MASTER API listening on {API_HOST}:{API_PORT}", flush=True)
    threading.Thread(target=_run_api, daemon=True).start()
    print("⚡ SPYRO MASTER Telegram Bot is running...", flush=True)
    bot.infinity_polling(timeout=30, long_polling_timeout=30)