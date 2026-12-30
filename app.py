# -*- coding: utf-8 -*-
"""
⚡ SPYRO MASTER CONTROLLER — Central Multi-Bot Manager ⚡
Developer : 🜲 𝗦𝗣𝗬𝗥𝗢 !!
Features  : Neon Postgres Storage | Smart 10m-10m-3h Cooldown (20 retries / 3m)
            Patch Detector | Auto Token Injector (/update) | Central Store Forwarder
            Auto Cleanup | Secured Admin-Only Panel
"""

# ==================== MASTER CONFIG ====================
# Set these values in Render -> Environment. Never commit real secrets.
import os

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_IDS = [
    int(value.strip())
    for value in os.environ.get("ADMIN_IDS", "").split(",")
    if value.strip()
]
MASTER_API_SECRET = os.environ.get("MASTER_API_SECRET", "").strip()
STORE_BOT_CHAT_ID = os.environ.get("STORE_BOT_CHAT_ID", "").strip()  # Optional
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()            # Neon Postgres URL
API_HOST = "0.0.0.0"
API_PORT = int(os.environ.get("PORT", "8080"))
# =======================================================

import sys
import json
import html
import time
import zipfile
import threading
from datetime import datetime
from typing import Dict, Any, List, Optional

import requests
import telebot
from telebot import types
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
BUFFER_TXT = os.path.join(DATA_DIR, "collected_buffer.txt")

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(TEMP_DIR, exist_ok=True)

_DB_LOCK = threading.Lock()
_WAITING_UPDATE: Dict[int, bool] = {}

# Cooldown stages in seconds: 10m, 10m, then 3h
RETRY_COOLDOWNS = [10 * 60, 10 * 60, 3 * 60 * 60]
RETRY_THRESHOLD = 20      # Consecutive retries required before cooldown
RETRY_WINDOW_SEC = 180    # Must happen within 3 minutes (ignores minor/random retries)


# ==================== DATABASE HELPERS (NEON POSTGRES + FALLBACK) ====================
def _default_db() -> Dict[str, Any]:
    return {
        "bots": {},          # name -> {token, api_url, status, retry_count, retry_window_start, cooldown_stage, resume_at, total_gen, last_ok, last_err}
        "total_collected": 0,
        "last_global_success": time.time(),
        "patch_alert_sent": False,
        "seen_uids": []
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
                        return row[0] if isinstance(row[0], dict) else json.loads(row[0])
            return _default_db()
        except Exception as e:
            print(f"⚠️ Neon DB load error: {e}", flush=True)

    # Local JSON fallback
    if not os.path.exists(DB_FILE):
        return _default_db()
    try:
        with open(DB_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return _default_db()


def _save_db(db: Dict[str, Any]) -> None:
    # Keep seen_uids capped to prevent memory/disk bloat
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
            print(f"⚠️ Neon DB save error: {e}", flush=True)

    # Local JSON fallback
    tmp = DB_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(db, f, indent=2, ensure_ascii=False)
    os.replace(tmp, DB_FILE)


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


def _notify_admins(text: str):
    for aid in ADMIN_IDS:
        try:
            bot.send_message(aid, text)
        except Exception:
            pass


# ==================== TELEGRAM BOT ====================
if not TELEGRAM_BOT_TOKEN:
    print("ERROR: Set TELEGRAM_BOT_TOKEN in Render Environment.", flush=True)
    sys.exit(1)
if not ADMIN_IDS:
    print("ERROR: Set ADMIN_IDS in Render Environment (comma-separated numeric Telegram IDs).", flush=True)
    sys.exit(1)
if len(MASTER_API_SECRET) < 32:
    print("ERROR: Set MASTER_API_SECRET in Render Environment to a random secret of at least 32 characters.", flush=True)
    sys.exit(1)

bot = telebot.TeleBot(TELEGRAM_BOT_TOKEN, parse_mode="HTML")


def _cleanup_temp_files() -> int:
    removed = 0
    for folder in (TEMP_DIR,):
        for fname in os.listdir(folder):
            fpath = os.path.join(folder, fname)
            try:
                if os.path.isfile(fpath):
                    os.remove(fpath)
                    removed += 1
            except Exception:
                pass
    # Truncate buffer if huge
    if os.path.exists(BUFFER_TXT) and os.path.getsize(BUFFER_TXT) > 2 * 1024 * 1024:
        try:
            os.remove(BUFFER_TXT)
            removed += 1
        except Exception:
            pass
    return removed


def _build_condition_text() -> str:
    with _DB_LOCK:
        db = _load_db()
    bots = db.get("bots", {})
    total_col = db.get("total_collected", 0)
    last_ok_ago = int(time.time() - db.get("last_global_success", time.time()))
    last_ok_min = last_ok_ago // 60
    db_mode = "Neon Postgres" if (DATABASE_URL and psycopg2 is not None) else "Local JSON"

    lines = [
        "⚡ <b>𝗦𝗣𝗬𝗥𝗢 𝗠𝗔𝗦𝗧𝗘𝗥 — 𝗟𝗜𝗩𝗘 𝗖𝗢𝗡𝗗𝗜𝗧𝗜𝗢𝗡</b> ⚡",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🗄 <b>Database        :</b> <code>{db_mode}</code>",
        f"📦 <b>Total Collected :</b> <code>{total_col}</code>",
        f"🤖 <b>Registered Bots :</b> <code>{len(bots)}</code>",
        f"🕒 <b>Last Global ID  :</b> <code>{last_ok_min}m ago</code>",
        "━━━━━━━━━━━━━━━━━━━━━━",
    ]
    if not bots:
        lines.append("<i>Abhi koi worker bot add nahi hai. Use</i> <code>/addbot &lt;name&gt; &lt;token&gt; [api_url]</code>")
    else:
        for name, info in bots.items():
            st = info.get("status", "idle")
            icon = "🟢" if st == "running" else ("🟡" if st == "cooldown" else "🔴")
            extra = ""
            if st == "cooldown" and info.get("resume_at", 0) > time.time():
                stage = info.get("cooldown_stage", 0)
                extra = f" (Wait: {_fmt_remaining(info['resume_at'])}, S{stage+1}/3)"
            lines.append(
                f"{icon} <b>{html.escape(name)}</b> — <code>{st.upper()}</code>{extra}\n"
                f"   ├ Gen: <code>{info.get('total_gen', 0)}</code> | Retries: <code>{info.get('retry_count', 0)}/{RETRY_THRESHOLD}</code>"
            )
    lines.append("━━━━━━━━━━━━━━━━━━━━━━")
    lines.append("👑 <i>Powered by 🜲 𝗦𝗣𝗬𝗥𝗢 !!</i>")
    return "\n".join(lines)


def _control_worker(name: str, info: Dict[str, Any], action: str) -> bool:
    """Calls worker bot's optional HTTP control endpoint if api_url is configured."""
    api_url = (info.get("api_url") or "").rstrip("/")
    if not api_url:
        return False
    try:
        r = requests.post(
            f"{api_url}/control",
            json={"action": action, "secret": MASTER_API_SECRET},
            timeout=6
        )
        return r.status_code == 200
    except Exception:
        return False


# ==================== BACKGROUND WATCHDOG ====================
def _watchdog_loop():
    while True:
        time.sleep(20)
        now = time.time()
        to_restart: List[str] = []
        send_patch_alert = False

        with _DB_LOCK:
            db = _load_db()
            bots = db.get("bots", {})
            running_or_cd = 0

            for name, info in bots.items():
                st = info.get("status", "idle")
                if st in ("running", "cooldown"):
                    running_or_cd += 1
                if st == "cooldown" and info.get("resume_at", 0) <= now:
                    info["status"] = "running"
                    info["retry_count"] = 0
                    info["retry_window_start"] = 0
                    info["resume_at"] = 0
                    to_restart.append(name)

            # Patch update detection: active bots exist, 0 accounts in 25 mins, and at least half hitting cooldown
            cd_count = sum(1 for b in bots.values() if b.get("status") == "cooldown")
            if (
                running_or_cd >= 1
                and cd_count >= max(1, len(bots) // 2)
                and (now - db.get("last_global_success", now)) > 25 * 60
                and not db.get("patch_alert_sent", False)
            ):
                db["patch_alert_sent"] = True
                send_patch_alert = True

            if to_restart or send_patch_alert:
                _save_db(db)

        for name in to_restart:
            with _DB_LOCK:
                info = _load_db().get("bots", {}).get(name, {})
            _control_worker(name, info, "start")
            _notify_admins(
                f"♻️ <b>AUTO-RESTART:</b> Worker bot <code>{html.escape(name)}</code> cooldown ke baad restart kar diya gaya hai!"
            )

        if send_patch_alert:
            _notify_admins(
                "🚨 <b>𝗣𝗔𝗧𝗖𝗛 𝗨𝗣𝗗𝗔𝗧𝗘 𝗔𝗟𝗘𝗥𝗧 !!</b> 🚨\n"
                "━━━━━━━━━━━━━━━━━━━━━━\n"
                "Shayad Garena ne <b>patch update</b> kar diya hai!\n"
                "Pichhle <b>25+ minutes</b> se ek bhi account generate nahi hua aur bots cooldown mein ja rahe hain.\n\n"
                "💡 Updated script milte hi <code>/update</code> command use karke sabhi bots update karein."
            )

        # Auto-clean old temp files every cycle
        _cleanup_temp_files()


threading.Thread(target=_watchdog_loop, daemon=True).start()


# ==================== COMMANDS ====================
@bot.message_handler(commands=["start", "help"])
def handle_start(message):
    if not _is_admin(message.from_user.id):
        return
    txt = (
        "⚡ <b>𝗦𝗣𝗬𝗥𝗢 𝗠𝗔𝗦𝗧𝗘𝗥 𝗖𝗢𝗡𝗧𝗥𝗢𝗟𝗟𝗘𝗥</b> ⚡\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "🤖 <b>Neon Postgres • 20-Retry (3m) Cooldown • Patch Alert</b>\n\n"
        "📌 <b>Commands:</b>\n"
        "🔹 <code>/condition</code> — Live dashboard &amp; bot status\n"
        "🔹 <code>/addbot &lt;name&gt; &lt;token&gt; [api_url]</code> — Bot register karein\n"
        "🔹 <code>/bots</code> — Saved bots list\n"
        "🔹 <code>/delbot &lt;name&gt;</code> — Bot remove karein\n"
        "🔹 <code>/startall</code> | <code>/stopall</code> — Sab bots control karein\n"
        "🔹 <code>/startbot &lt;name&gt;</code> | <code>/stop &lt;name&gt;</code>\n"
        "🔹 <code>/update</code> — Updated script upload karke saare tokens auto-inject karein\n"
        "🔹 <code>/cleanup</code> — Faltu temp files delete karein\n"
        "🔹 <code>/backup</code> — Master DB backup download karein\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "👑 <i>Developed by 🜲 𝗦𝗣𝗬𝗥𝗢 !!</i>"
    )
    bot.reply_to(message, txt)


@bot.message_handler(commands=["condition", "status"])
def handle_condition(message):
    if not _is_admin(message.from_user.id):
        return
    bot.reply_to(message, _build_condition_text())


@bot.message_handler(commands=["addbot"])
def handle_addbot(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 3:
        bot.reply_to(message, "❌ <b>Use:</b> <code>/addbot &lt;name&gt; &lt;token&gt; [api_url]</code>")
        return
    name = parts[1].strip()
    token = parts[2].strip()
    api_url = parts[3].strip() if len(parts) >= 4 else ""

    with _DB_LOCK:
        db = _load_db()
        db["bots"][name] = {
            "token": token,
            "api_url": api_url,
            "status": "idle",
            "retry_count": 0,
            "retry_window_start": 0,
            "cooldown_stage": 0,
            "resume_at": 0,
            "total_gen": 0,
            "last_ok": 0,
            "last_err": ""
        }
        _save_db(db)
    bot.reply_to(message, f"✅ Bot <b>{html.escape(name)}</b> successfully registered!")


@bot.message_handler(commands=["bots"])
def handle_bots(message):
    if not _is_admin(message.from_user.id):
        return
    with _DB_LOCK:
        bots = _load_db().get("bots", {})
    if not bots:
        bot.reply_to(message, "📭 Koi bot registered nahi hai. <code>/addbot</code> use karein.")
        return
    lines = ["🤖 <b>𝗥𝗘𝗚𝗜𝗦𝗧𝗘𝗥𝗘𝗗 𝗕𝗢𝗧𝗦</b>\n━━━━━━━━━━━━━━━━━━━━━━"]
    for name, info in bots.items():
        tok = info.get("token", "")
        masked = f"{tok[:6]}...{tok[-4:]}" if len(tok) > 12 else "****"
        lines.append(f"• <b>{html.escape(name)}</b> | <code>{masked}</code> | {info.get('status', 'idle').upper()}")
    bot.reply_to(message, "\n".join(lines))


@bot.message_handler(commands=["delbot"])
def handle_delbot(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 2:
        bot.reply_to(message, "❌ <b>Use:</b> <code>/delbot &lt;name&gt;</code>")
        return
    name = parts[1].strip()
    with _DB_LOCK:
        db = _load_db()
        if name not in db["bots"]:
            bot.reply_to(message, f"⚠️ Bot <code>{html.escape(name)}</code> nahi mila.")
            return
        del db["bots"][name]
        _save_db(db)
    bot.reply_to(message, f"🗑 Bot <b>{html.escape(name)}</b> remove kar diya gaya.")


@bot.message_handler(commands=["startall", "stopall"])
def handle_all_control(message):
    if not _is_admin(message.from_user.id):
        return
    action = "start" if message.text.startswith("/startall") else "stop"
    new_status = "running" if action == "start" else "stopped"
    with _DB_LOCK:
        db = _load_db()
        for name, info in db["bots"].items():
            info["status"] = new_status
            if action == "start":
                info["retry_count"] = 0
                info["retry_window_start"] = 0
                info["cooldown_stage"] = 0
                info["resume_at"] = 0
            _control_worker(name, info, action)
        _save_db(db)
    icon = "🟢" if action == "start" else "🛑"
    bot.reply_to(message, f"{icon} Sabhi bots ko <b>{new_status.upper()}</b> signal bhej diya gaya hai!")


@bot.message_handler(commands=["startbot", "stop"])
def handle_single_control(message):
    if not _is_admin(message.from_user.id):
        return
    parts = message.text.split()
    if len(parts) < 2:
        bot.reply_to(message, "❌ <b>Use:</b> <code>/stop &lt;name&gt;</code> ya <code>/startbot &lt;name&gt;</code>")
        return
    name = parts[1].strip()
    action = "start" if message.text.startswith("/startbot") else "stop"
    with _DB_LOCK:
        db = _load_db()
        if name not in db["bots"]:
            bot.reply_to(message, f"⚠️ Bot <code>{html.escape(name)}</code> nahi mila.")
            return
        info = db["bots"][name]
        info["status"] = "running" if action == "start" else "stopped"
        if action == "start":
            info["retry_count"] = 0
            info["retry_window_start"] = 0
            info["cooldown_stage"] = 0
            info["resume_at"] = 0
        _control_worker(name, info, action)
        _save_db(db)
    bot.reply_to(message, f"✅ Bot <b>{html.escape(name)}</b> → <code>{info['status'].upper()}</code>")


@bot.message_handler(commands=["cleanup"])
def handle_cleanup(message):
    if not _is_admin(message.from_user.id):
        return
    removed = _cleanup_temp_files()
    bot.reply_to(message, f"🧹 <b>Cleanup Done!</b> <code>{removed}</code> temp/kachra files delete kar di gayi.")


@bot.message_handler(commands=["backup"])
def handle_backup(message):
    if not _is_admin(message.from_user.id):
        return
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
        bot.reply_to(message, f"❌ Backup error: <code>{html.escape(str(e))}</code>")


# ==================== /UPDATE AUTO-TOKEN INJECTOR ====================
@bot.message_handler(commands=["update"])
def handle_update_cmd(message):
    if not _is_admin(message.from_user.id):
        return
    _WAITING_UPDATE[message.chat.id] = True
    bot.reply_to(
        message,
        "🔄 <b>𝗦𝗣𝗬𝗥𝗢 𝗔𝗨𝗧𝗢-𝗨𝗣𝗗𝗔𝗧𝗘𝗥</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "Ab apni updated Python file (<code>.py</code>) yahan upload karein.\n"
        "File mein <code>TELEGRAM_BOT_TOKEN = \"YOUR_BOT_TOKEN_HERE\"</code> hona chahiye.\n\n"
        "<i>Main har saved bot ke token ke saath alag-alag files bana kar bhej dunga!</i>"
    )


@bot.message_handler(content_types=["document"])
def handle_doc(message):
    if not _is_admin(message.from_user.id):
        return
    if not _WAITING_UPDATE.get(message.chat.id):
        return
    doc = message.document
    fname = doc.file_name or "app.py"
    if not fname.lower().endswith(".py"):
        bot.reply_to(message, "⚠️ Sirf <code>.py</code> file bhejein.")
        return

    _WAITING_UPDATE[message.chat.id] = False
    with _DB_LOCK:
        bots = _load_db().get("bots", {})
    if not bots:
        bot.reply_to(message, "⚠️ Pehle <code>/addbot</code> se bots add karein!")
        return

    try:
        file_info = bot.get_file(doc.file_id)
        template_code = bot.download_file(file_info.file_path).decode("utf-8", errors="ignore")
        zip_path = os.path.join(TEMP_DIR, f"SPYRO_UPDATED_BOTS_{int(time.time())}.zip")

        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for name, info in bots.items():
                tok = info.get("token", "")
                updated = template_code.replace("YOUR_BOT_TOKEN_HERE", tok)
                out_name = f"app_{name}.py"
                zf.writestr(out_name, updated)

        with open(zip_path, "rb") as f:
            bot.send_document(
                message.chat.id, f,
                caption=f"✅ <b>{len(bots)} bots ke updated files ready hain!</b>\nZip extract karke apni hosting par upload kar dein."
            )
        _cleanup_temp_files()
    except Exception as e:
        bot.reply_to(message, f"❌ Update error: <code>{html.escape(str(e))}</code>")


# ==================== MASTER HTTP API (FOR WORKER BOTS) ====================
app = Flask(__name__)


@app.route("/", methods=["GET", "HEAD"])
@app.route("/health", methods=["GET", "HEAD"])
def api_health():
    return jsonify({"ok": True, "service": "SPYRO_MASTER"})


@app.route("/report", methods=["POST"])
def api_report():
    """
    Worker bots call POST /report with JSON:
    { "secret": "...", "bot_name": "bot1", "event": "account"|"retry", "uid": "...", "password": "...", "account": {...}, "error": "..." }
    """
    data = request.get_json(silent=True) or {}
    if data.get("secret") != MASTER_API_SECRET:
        return jsonify({"ok": False, "error": "unauthorized"}), 401

    bot_name = str(data.get("bot_name", "unknown"))
    event = str(data.get("event", ""))
    action = "continue"
    now = time.time()

    with _DB_LOCK:
        db = _load_db()
        if bot_name not in db["bots"]:
            db["bots"][bot_name] = {
                "token": "", "api_url": "", "status": "running",
                "retry_count": 0, "retry_window_start": 0,
                "cooldown_stage": 0, "resume_at": 0,
                "total_gen": 0, "last_ok": 0, "last_err": ""
            }
        info = db["bots"][bot_name]

        if event == "account":
            uid = str(data.get("uid", ""))
            pw = str(data.get("password", ""))
            if uid and uid not in db["seen_uids"]:
                db["seen_uids"].append(uid)
                db["total_collected"] = db.get("total_collected", 0) + 1
                info["total_gen"] = info.get("total_gen", 0) + 1
                info["retry_count"] = 0
                info["retry_window_start"] = 0
                info["cooldown_stage"] = 0
                info["status"] = "running"
                info["last_ok"] = now
                db["last_global_success"] = now
                db["patch_alert_sent"] = False

                # Forward to store bot/channel if configured
                if STORE_BOT_CHAT_ID:
                    try:
                        bot.send_message(STORE_BOT_CHAT_ID, f"<code>{uid}:{pw}</code>")
                    except Exception:
                        pass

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
                info["resume_at"] = now + wait_s
                info["cooldown_stage"] = min(stage + 1, len(RETRY_COOLDOWNS) - 1)
                info["retry_count"] = 0
                info["retry_window_start"] = 0
                action = "stop"
                _notify_admins(
                    f"🛑 <b>COOLDOWN TRIGGERED:</b> <code>{html.escape(bot_name)}</code>\n"
                    f"3 min mein {RETRY_THRESHOLD}+ back-to-back retries detect hue! Bot rok diya gaya hai.\n"
                    f"⏳ Next auto-restart: <b>{_fmt_remaining(info['resume_at'])}</b> baad."
                )

        if info.get("status") in ("stopped", "cooldown"):
            action = "stop"

        _save_db(db)

    return jsonify({"ok": True, "action": action})


def _run_api():
    app.run(host=API_HOST, port=API_PORT, debug=False, use_reloader=False)


if __name__ == "__main__":
    print(f"⚡ SPYRO MASTER API listening on {API_HOST}:{API_PORT}", flush=True)
    threading.Thread(target=_run_api, daemon=True).start()
    print("⚡ SPYRO MASTER Telegram Bot is running...", flush=True)
    bot.infinity_polling(timeout=30, long_polling_timeout=30)
