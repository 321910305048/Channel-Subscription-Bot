"""Telegram subscription bot using Neon PostgreSQL DB1 + DB2.

DB1: imported bank credits and extracted UTR references (30-day retention).
DB2: subscription/payment history, contact details, usage counters, daily totals,
     slot state, admin settings and durable activation/expiry jobs.

Run exactly ONE polling instance for a BOT_TOKEN. PostgreSQL is authoritative;
RAM is used only for short-lived UI cooldowns and non-authoritative performance caches.
"""

from __future__ import annotations
import csv
import io
import logging
import os
import re
import tempfile
import subprocess
import threading
import time
from collections import OrderedDict, defaultdict, deque
from contextlib import contextmanager
from datetime import date, datetime, time as dtime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2 import pool, sql
from psycopg2.extras import execute_values, RealDictCursor
import telebot
from telebot import types
from flask import Flask, jsonify

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BOT_TOKEN = os.environ["BOT_TOKEN"].strip()
ADMIN_ID = int(os.environ["ADMIN_ID"])
DB1_URL = os.environ["NEON_DB1_URL"].strip()
DB2_URL = os.environ["NEON_DB2_URL"].strip()
TZ = ZoneInfo("Asia/Kolkata")
PORT = int(os.getenv("PORT", "10000"))
CHECK_SECONDS = max(10, int(os.getenv("CHECK_INTERVAL_SECONDS", "30")))

# Current approved user window. Admin bypasses it.
USER_OPEN = dtime(12, 15)
USER_CLOSE = dtime(22, 45)

PLANS = {15: Decimal("30.00"), 25: Decimal("60.00")}
START_DAILY_LIMIT = 4
STATUS_DAILY_LIMIT = 2
DAILY_UTR_UPLOAD_LIMIT = 2
INVALID_UTR_LIMIT = 8
INVALID_UTR_MUTE_MINUTES = 20
BUTTON_COOLDOWN_SECONDS = 2
SPAM_MUTE_SECONDS = INVALID_UTR_MUTE_MINUTES * 60
SPAM_STRIKE_THRESHOLD = INVALID_UTR_LIMIT
SPAM_STRIKE_WINDOW = 20 * 60
UTR_BATCH_SIZE = 50
PENDING_UTR_DAYS = 30
BANK_RETENTION_DAYS = 30
CACHE_TTL_SECONDS = 30
CACHE_MAX_ITEMS = 2000

# New explicit A/B variables are preferred. Legacy comma-separated variables
# are accepted for migration, but this build requires exactly two channels.
def _channel_id(primary: str, legacy: str, index: int):
    raw = os.getenv(primary, "").strip()
    if raw:
        return int(raw)
    values = [x.strip() for x in os.getenv(legacy, "").split(",") if x.strip()]
    return int(values[index]) if len(values) > index else None

CHANNEL_A_ID = _channel_id("CHANNEL_A_ID", "CHANNEL_IDS", 0)
CHANNEL_B_ID = _channel_id("CHANNEL_B_ID", "BACKUP_CHANNEL_IDS", 0)
if CHANNEL_A_ID is None or CHANNEL_B_ID is None:
    raise RuntimeError("Set CHANNEL_A_ID and CHANNEL_B_ID in Render environment variables.")
if CHANNEL_A_ID == CHANNEL_B_ID:
    raise RuntimeError("Channel A and Channel B must have different Telegram channel IDs.")
CHANNELS = {"A": CHANNEL_A_ID, "B": CHANNEL_B_ID}

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(threadName)s %(message)s")
log = logging.getLogger("subscription-bot")

# Start with the existing 16 threads. The deployment guide requires a load test
# at 8 and 16 threads before changing this value.
HANDLER_THREADS = max(4, int(os.getenv("BOT_HANDLER_THREADS", "16")))
bot = telebot.TeleBot(BOT_TOKEN, parse_mode="HTML", threaded=True,
                      num_threads=HANDLER_THREADS)
app = Flask(__name__)

# Keep pool sizes conservative on a small Render instance; override only after
# measuring Neon connection use and handler wait time.

DB1_POOL_MAX = max(2, int(os.getenv("DB1_POOL_MAX", "4")))
DB2_POOL_MAX = max(2, int(os.getenv("DB2_POOL_MAX", "8")))

db1_pool = pool.ThreadedConnectionPool(
    1, DB1_POOL_MAX, DB1_URL,
    connect_timeout=10,
    application_name="telegram-subscription-db1"
)

db2_pool = pool.ThreadedConnectionPool(
    1, DB2_POOL_MAX, DB2_URL,
    connect_timeout=10,
    application_name="telegram-subscription-db2"
)

# Bounded waiting before borrowing a database connection.
db1_pool_gate = threading.BoundedSemaphore(DB1_POOL_MAX)
db2_pool_gate = threading.BoundedSemaphore(DB2_POOL_MAX)


# Bounded process-local optimizations. Never authoritative for payment state.
_cache_lock = threading.RLock()
_settings_cache: OrderedDict[str, tuple[float, str | None]] = OrderedDict()
_user_cooldowns: dict[tuple[int, str], float] = {}
_spam_mutes: dict[int, float] = {}
_invalid_activity: dict[int, deque[float]] = defaultdict(deque)
_pending_start_messages: OrderedDict[int, tuple[int, int]] = OrderedDict()  # bounded uid -> (chat_id, /start message id)
_temp_exports: dict[int, list[str]] = {}

# ---------------------------------------------------------------------------
# Database helpers and schema
# ---------------------------------------------------------------------------

@contextmanager
def db_conn(db_pool, pool_gate):
    """Borrow a pooled connection with bounded waiting and safe cleanup."""
    conn = None
    broken = False
    acquired = pool_gate.acquire(timeout=10)

    if not acquired:
        raise psycopg2.pool.PoolError(
            "Timed out waiting for a PostgreSQL connection."
        )

    try:
        conn = db_pool.getconn()
        conn.autocommit = False

        # Apply timeout inside the transaction, not during connection startup.
        with conn.cursor() as timeout_cur:
            timeout_cur.execute("SET LOCAL statement_timeout = '30s'")

        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield conn, cur

        conn.commit()

    except Exception:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                broken = True
        raise

    finally:
        if conn is not None:
            db_pool.putconn(conn, close=broken)
        pool_gate.release()



def db1_conn():
    return db_conn(db1_pool, db1_pool_gate)


def db2_conn():
    return db_conn(db2_pool, db2_pool_gate)


def local_now() -> datetime:
    return datetime.now(TZ)


def local_today() -> date:
    return local_now().date()


def utc_now() -> datetime:
    return datetime.now(ZoneInfo("UTC"))


def ist_text(dt: datetime | date | None) -> str:
    if dt is None:
        return "—"
    if isinstance(dt, datetime):
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZoneInfo("UTC"))
        return dt.astimezone(TZ).strftime("%d-%m-%Y %I:%M %p IST")
    return dt.strftime("%d-%m-%Y")


def is_admin(uid: int) -> bool:
    return int(uid) == ADMIN_ID


def support_text() -> str:
    name = os.getenv("CONTACT_USERNAME", "").strip().lstrip("@")
    return f"\nSupport: @{name}" if name else ""


def _create_tables():
    """Create the approved DB1/DB2 tables and small internal retry tables."""
    with db1_conn() as (_, c):
        # Preserve the older live DB1 layout before creating the approved schema.
        # Its legacy NOT NULL columns would otherwise make new canonical inserts fail.
        c.execute("""SELECT column_name FROM information_schema.columns
                     WHERE table_schema=current_schema() AND table_name='bank_transactions'""")
        old_cols = {r["column_name"] for r in c.fetchall()}
        if old_cols and ({"utr", "credit", "particular"} & old_cols):
            c.execute("SELECT to_regclass('public.bank_transactions_legacy') AS found")
            if not c.fetchone()["found"]:
                c.execute("ALTER TABLE bank_transactions RENAME TO bank_transactions_legacy")
            else:
                raise RuntimeError("Legacy DB1 table already exists; refusing an unsafe automatic migration.")

        c.execute("""
            CREATE TABLE IF NOT EXISTS bank_transactions (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                tran_date DATE NOT NULL,
                credit_amt NUMERIC(12,2) NOT NULL CHECK (credit_amt > 0),
                particular_utr VARCHAR(12) NOT NULL UNIQUE
                    CHECK (particular_utr ~ '^[0-9]{12}$')
            )
        """)
        c.execute("""SELECT column_name FROM information_schema.columns
                     WHERE table_schema=current_schema() AND table_name='bank_transactions_legacy'""")
        legacy_cols = {r["column_name"] for r in c.fetchall()}
        if legacy_cols:
            credit_expr = "COALESCE(credit_amt, credit)" if {"credit_amt", "credit"} <= legacy_cols else ("credit" if "credit" in legacy_cols else "credit_amt")
            utr_parts = [name for name in ("particular_utr", "utr") if name in legacy_cols]
            if "particular" in legacy_cols:
                utr_parts.append("substring(particular from '([0-9]{12})')")
            utr_expr = "COALESCE(" + ", ".join(utr_parts) + ")" if len(utr_parts) > 1 else (utr_parts[0] if utr_parts else "NULL")
            if "tran_date" in legacy_cols and utr_parts and ({"credit", "credit_amt"} & legacy_cols):
                c.execute(f"""INSERT INTO bank_transactions(tran_date,credit_amt,particular_utr)
                             SELECT tran_date, {credit_expr}, {utr_expr}
                             FROM bank_transactions_legacy
                             WHERE tran_date IS NOT NULL AND {credit_expr} > 0
                               AND {utr_expr} ~ '^[0-9]{{12}}$'
                             ON CONFLICT(particular_utr) DO NOTHING""")
                c.execute("DELETE FROM bank_transactions_legacy WHERE tran_date < %s",
                          (local_today() - timedelta(days=BANK_RETENTION_DAYS),))
        c.execute("CREATE INDEX IF NOT EXISTS idx_bank_transactions_tran_date ON bank_transactions(tran_date)")
        c.execute("DELETE FROM bank_transactions WHERE tran_date < %s", (local_today() - timedelta(days=BANK_RETENTION_DAYS),))

    with db2_conn() as (_, c):
        c.execute("""
            CREATE TABLE IF NOT EXISTS user_subscriptions (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                telegram_id BIGINT NOT NULL,
                utr_reference VARCHAR(12) NOT NULL UNIQUE
                    CHECK (utr_reference ~ '^[0-9]{12}$'),
                row_created_on DATE NOT NULL,
                amount NUMERIC(12,2) NOT NULL CHECK (amount IN (30,60)),
                total_amount NUMERIC(16,2) NOT NULL DEFAULT 0,
                plan_days INT NOT NULL CHECK (plan_days IN (15,25)),
                utr_status TEXT NOT NULL CHECK (utr_status IN ('pending','active','expired')),
                tran_date DATE,
                expiry_date DATE,
                channel_id TEXT CHECK (channel_id IN ('A','B') OR channel_id IS NULL)
            )
        """)
        c.execute("CREATE INDEX IF NOT EXISTS idx_user_subscriptions_user ON user_subscriptions(telegram_id, utr_status)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_user_subscriptions_expiry ON user_subscriptions(expiry_date) WHERE utr_status='active'")
        c.execute("CREATE INDEX IF NOT EXISTS idx_user_subscriptions_pending ON user_subscriptions(sn) WHERE utr_status='pending'")
        c.execute("""CREATE TABLE IF NOT EXISTS subscription_channel_access (
            sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            subscription_sn BIGINT NOT NULL REFERENCES user_subscriptions(sn) ON DELETE CASCADE,
            telegram_id BIGINT NOT NULL,
            channel_id TEXT NOT NULL CHECK (channel_id IN ('A','B')),
            expiry_date DATE NOT NULL,
            invite_link TEXT,
            invite_expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE(subscription_sn, channel_id)
        )""")
        c.execute("ALTER TABLE subscription_channel_access ADD COLUMN IF NOT EXISTS invite_link TEXT")
        c.execute("ALTER TABLE subscription_channel_access ADD COLUMN IF NOT EXISTS invite_expires_at TIMESTAMPTZ")
        c.execute("CREATE INDEX IF NOT EXISTS idx_channel_access_user_channel ON subscription_channel_access(telegram_id,channel_id,expiry_date)")
        c.execute("""INSERT INTO subscription_channel_access(subscription_sn,telegram_id,channel_id,expiry_date)
                     SELECT sn,telegram_id,channel_id,expiry_date FROM user_subscriptions
                     WHERE utr_status IN ('active','expired') AND channel_id IN ('A','B') AND expiry_date IS NOT NULL
                     ON CONFLICT(subscription_sn,channel_id) DO NOTHING""")
        c.execute("""CREATE TABLE IF NOT EXISTS daily_utr_uploads (
            telegram_id BIGINT NOT NULL,
            usage_date DATE NOT NULL,
            upload_count INTEGER NOT NULL DEFAULT 0 CHECK(upload_count BETWEEN 0 AND 2),
            PRIMARY KEY(telegram_id,usage_date)
        )""")

        c.execute("""
            CREATE TABLE IF NOT EXISTS user_contact_info (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                telegram_id BIGINT NOT NULL,
                user_name TEXT,
                row_created_on DATE NOT NULL,
                contact_details VARCHAR(20) NOT NULL,
                expiry_date DATE,
                channel_id TEXT
            )
        """)
        c.execute("CREATE INDEX IF NOT EXISTS idx_contact_telegram_id ON user_contact_info(telegram_id)")

        c.execute("""
            CREATE TABLE IF NOT EXISTS users_count (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                telegram_id BIGINT NOT NULL,
                start_count INTEGER NOT NULL DEFAULT 0,
                status_count INTEGER NOT NULL DEFAULT 0
            )
        """)
        c.execute("CREATE INDEX IF NOT EXISTS idx_users_count_telegram_id ON users_count(telegram_id)")
        c.execute("ALTER TABLE users_count ADD COLUMN IF NOT EXISTS count_date DATE")

        c.execute("""
            CREATE TABLE IF NOT EXISTS payment_count (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                tran_date DATE NOT NULL,
                total_payments INTEGER NOT NULL DEFAULT 0,
                total_30_payments INTEGER NOT NULL DEFAULT 0,
                total_60_payments INTEGER NOT NULL DEFAULT 0,
                total_sum NUMERIC(16,2) NOT NULL DEFAULT 0,
                channel_id TEXT NOT NULL CHECK (channel_id IN ('A','B')),
                UNIQUE(tran_date, channel_id)
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS slot_phase_count (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                slot_date DATE NOT NULL UNIQUE,
                successful_count INTEGER NOT NULL DEFAULT 0,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        c.execute("""
            CREATE TABLE IF NOT EXISTS activation_jobs (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                subscription_sn BIGINT NOT NULL UNIQUE REFERENCES user_subscriptions(sn) ON DELETE CASCADE,
                status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','retry')),
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_error TEXT,
                successful_counted BOOLEAN NOT NULL DEFAULT FALSE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        c.execute("ALTER TABLE activation_jobs ADD COLUMN IF NOT EXISTS confirmation_sent BOOLEAN NOT NULL DEFAULT FALSE")
        c.execute("ALTER TABLE activation_jobs ADD COLUMN IF NOT EXISTS contact_prompt_sent BOOLEAN NOT NULL DEFAULT FALSE")
        # Older builds sent the confirmation, then retried because successful_counted
        # was referenced without being selected. Mark those already-delivered messages.
        c.execute("UPDATE activation_jobs SET confirmation_sent=TRUE WHERE last_error LIKE '%successful_counted%'")
        c.execute("""
            CREATE TABLE IF NOT EXISTS expiry_jobs (
                sn BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                subscription_sn BIGINT NOT NULL UNIQUE REFERENCES user_subscriptions(sn) ON DELETE CASCADE,
                status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','retry')),
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_error TEXT
            )
        """)

        # Migrate only safe legacy settings. Existing payment/UTR tables are not
        # silently dropped or rewritten; the new schema is additive.
        c.execute("""INSERT INTO settings(key,value) VALUES('active_channel','A')
                     ON CONFLICT(key) DO NOTHING""")
        c.execute("""INSERT INTO settings(key,value) VALUES('daily_stop_date',%s)
                     ON CONFLICT(key) DO NOTHING""", (local_today().isoformat(),))
        c.execute("""INSERT INTO settings(key,value) VALUES('daily_stop_active','false')
                     ON CONFLICT(key) DO NOTHING""")
        # Preserve records from the earlier payments/subscriptions/contacts schema.
        # Legacy rows had no per-channel association; assign them to Channel A as
        # the original primary channel. Admin can correct records if historical
        # Channel B membership was used before channel-specific tracking existed.
        c.execute("""DO $$ BEGIN
          IF to_regclass('public.payments') IS NOT NULL THEN
            INSERT INTO user_subscriptions
              (telegram_id,utr_reference,row_created_on,amount,total_amount,plan_days,utr_status,tran_date,expiry_date,channel_id)
            SELECT p.telegram_id,p.utr,COALESCE((p.submitted_at AT TIME ZONE 'Asia/Kolkata')::date,CURRENT_DATE),
                   p.amount,0,p.plan_days,
                   CASE WHEN upper(p.status)='PENDING' THEN 'pending'
                        WHEN upper(p.status) IN ('ACTIVE','VERIFIED') AND p.expires_at IS NOT NULL AND p.expires_at::date < CURRENT_DATE THEN 'expired'
                        WHEN upper(p.status) IN ('ACTIVE','VERIFIED') THEN 'active'
                        WHEN upper(p.status)='EXPIRED' THEN 'expired' ELSE NULL END,
                   p.bank_date,CASE WHEN p.expires_at IS NOT NULL THEN (p.expires_at AT TIME ZONE 'Asia/Kolkata')::date ELSE NULL END,
                   CASE WHEN upper(p.status) IN ('ACTIVE','VERIFIED','EXPIRED') THEN 'A' ELSE NULL END
            FROM payments p
            WHERE upper(p.status) IN ('PENDING','ACTIVE','VERIFIED','EXPIRED')
            ON CONFLICT(utr_reference) DO NOTHING;
          END IF;
          IF to_regclass('public.contacts') IS NOT NULL THEN
            INSERT INTO user_contact_info(telegram_id,user_name,row_created_on,contact_details,expiry_date,channel_id)
            SELECT DISTINCT ON (ct.telegram_id) ct.telegram_id,
                   COALESCE(u.username,u.first_name,''),
                   COALESCE((ct.created_at AT TIME ZONE 'Asia/Kolkata')::date,CURRENT_DATE),
                   LEFT(ct.contact_detail,20),NULL,'A'
            FROM contacts ct LEFT JOIN users u ON u.telegram_id=ct.telegram_id
            WHERE ct.contact_detail IS NOT NULL AND ct.contact_detail<>''
              AND NOT EXISTS (SELECT 1 FROM user_contact_info n WHERE n.telegram_id=ct.telegram_id)
            ORDER BY ct.telegram_id,ct.created_at;
          END IF;
          IF to_regclass('public.daily_slots') IS NOT NULL THEN
            INSERT INTO slot_phase_count(slot_date,successful_count,updated_at)
            SELECT slot_date,successful_count,COALESCE(updated_at,NOW()) FROM daily_slots
            WHERE slot_date=CURRENT_DATE
            ON CONFLICT(slot_date) DO UPDATE SET successful_count=GREATEST(slot_phase_count.successful_count,EXCLUDED.successful_count),updated_at=NOW();
          END IF;
        END $$""")
        # total_amount is the same global lifetime successful-payment total
        # across every Telegram user, not a per-user running subtotal.
        c.execute("""UPDATE user_subscriptions SET total_amount=(
            SELECT COALESCE(SUM(amount),0) FROM user_subscriptions
            WHERE utr_status IN ('active','expired'))""")


def init_db():
    _create_tables()
    # Startup cache warm-up is deliberately non-critical.
    for key in ("payment_upi_id", "payment_qr_file_id", "active_channel"):
        try:
            get_setting(key)
        except Exception:
            log.exception("Could not warm setting cache: %s", key)


def get_setting(key: str, default: str | None = None) -> str | None:
    now_mono = time.monotonic()
    with _cache_lock:
        item = _settings_cache.get(key)
        if item and now_mono - item[0] < CACHE_TTL_SECONDS:
            _settings_cache.move_to_end(key)
            return item[1]
    with db2_conn() as (_, c):
        c.execute("SELECT value FROM settings WHERE key=%s", (key,))
        row = c.fetchone()
    value = row["value"] if row else default
    with _cache_lock:
        _settings_cache[key] = (now_mono, value)
        _settings_cache.move_to_end(key)
        while len(_settings_cache) > CACHE_MAX_ITEMS:
            _settings_cache.popitem(last=False)
    return value


def set_setting(key: str, value: str):
    with db2_conn() as (_, c):
        c.execute("""INSERT INTO settings(key,value,updated_at) VALUES(%s,%s,NOW())
                     ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()""", (key, str(value)))
    with _cache_lock:
        _settings_cache[key] = (time.monotonic(), str(value))
        _settings_cache.move_to_end(key)
        while len(_settings_cache) > CACHE_MAX_ITEMS:
            _settings_cache.popitem(last=False)


def current_channel_key() -> str:
    # Read the live DB value so channel switches take effect immediately across bot instances.
    with db2_conn() as (_,c):
        c.execute("SELECT value FROM settings WHERE key='active_channel'")
        row=c.fetchone()
    value=row["value"] if row else "A"
    return value if value in CHANNELS else "A"


def daily_stop_active() -> bool:
    today = local_today().isoformat()
    with db2_conn() as (_, c):
        c.execute("SELECT value FROM settings WHERE key='daily_stop_date'")
        d = c.fetchone()
        c.execute("SELECT value FROM settings WHERE key='daily_stop_active'")
        s = c.fetchone()
        if not d or d["value"] != today:
            c.execute("""INSERT INTO settings(key,value,updated_at) VALUES('daily_stop_date',%s,NOW())
                         ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()""", (today,))
            c.execute("""INSERT INTO settings(key,value,updated_at) VALUES('daily_stop_active','false',NOW())
                         ON CONFLICT(key) DO UPDATE SET value='false',updated_at=NOW()""")
            return False
        return bool(s and s["value"].lower() == "true")


def user_access_open() -> bool:
    current = local_now().time().replace(tzinfo=None)
    return USER_OPEN <= current < USER_CLOSE


def phase_info(count: int) -> tuple[str, int, int]:
    if count < 180:
        return "Phase 1", 180, 180 - count
    if count < 250:
        return "Phase 2", 250, 250 - count
    if count < 350:
        return "Phase 3", 350, 350 - count
    return "Closed", 350, 0


def get_slot_count(c=None) -> int:
    today = local_today()
    if c is not None:
        c.execute("SELECT successful_count FROM slot_phase_count WHERE slot_date=%s", (today,))
        row = c.fetchone()
        return int(row["successful_count"]) if row else 0
    with db2_conn() as (_, cur):
        cur.execute("SELECT successful_count FROM slot_phase_count WHERE slot_date=%s", (today,))
        row = cur.fetchone()
        return int(row["successful_count"]) if row else 0


def user_block_reason(for_new_request: bool = True) -> str | None:
    if not user_access_open():
        if local_now().time() < USER_OPEN:
            return ("🌞 <b>Hello!</b>\n\nOur services are currently unavailable.\n\n"
                    "Please come back in the afternoon. We'll be happy to assist you!\n\n"
                    "Thank you for your patience. ❤️")
        return ("<b>Thank You for Visiting!</b>\n\nOur services are currently closed for today.\n\n"
                "Please come back tomorrow afternoon. We'll be happy to assist you!\n\nHave a wonderful day! ❤️")
    if for_new_request and daily_stop_active():
        return "Today's payment slots are full. Please try again tomorrow."
    count = get_slot_count()
    if for_new_request and count >= 350:
        return "Today's payment slots are full. Please try again tomorrow."
    return None


def save_user_count_event(uid: int, field: str, limit: int) -> tuple[bool, int]:
    """Atomically count a user's actions and reset their counters on IST date change."""
    if field not in ("start_count", "status_count"):
        raise ValueError("Unsupported counter")
    today = local_today()
    with db2_conn() as (_, c):
        c.execute("SELECT pg_advisory_xact_lock(%s)", (int(uid),))
        c.execute("SELECT sn,start_count,status_count,count_date FROM users_count WHERE telegram_id=%s ORDER BY sn LIMIT 1 FOR UPDATE", (uid,))
        row = c.fetchone()
        if not row:
            c.execute("INSERT INTO users_count(telegram_id,start_count,status_count,count_date) VALUES(%s,0,0,%s) RETURNING sn,start_count,status_count,count_date", (uid,today))
            row = c.fetchone()
        elif row["count_date"] != today:
            c.execute("UPDATE users_count SET start_count=0,status_count=0,count_date=%s WHERE sn=%s RETURNING sn,start_count,status_count,count_date", (today,row["sn"]))
            row = c.fetchone()
        used = int(row[field])
        if used >= limit:
            return False, used
        c.execute(f"UPDATE users_count SET {field}={field}+1 WHERE sn=%s RETURNING {field}", (row["sn"],))
        return True, int(c.fetchone()[field])


def reserve_daily_utr_upload(c, uid: int, today: date) -> bool:
    """Reserve one of two daily new-UTR submissions inside the payment transaction."""
    c.execute("INSERT INTO daily_utr_uploads(telegram_id,usage_date,upload_count) VALUES(%s,%s,0) ON CONFLICT DO NOTHING", (uid,today))
    c.execute("SELECT upload_count FROM daily_utr_uploads WHERE telegram_id=%s AND usage_date=%s FOR UPDATE", (uid,today))
    row = c.fetchone()
    if not row or int(row["upload_count"]) >= DAILY_UTR_UPLOAD_LIMIT:
        return False
    c.execute("UPDATE daily_utr_uploads SET upload_count=upload_count+1 WHERE telegram_id=%s AND usage_date=%s", (uid,today))
    return True


def register_invalid_utr_attempt(uid: int) -> tuple[bool, int]:
    """Persist consecutive invalid-UTR attempts in DB2; mute for 20 minutes on attempt eight."""
    now=local_now()
    count_key=f"invalid_utr:{uid}:count"
    mute_key=f"invalid_utr:{uid}:muted_until"
    with db2_conn() as (_,c):
        c.execute("SELECT pg_advisory_xact_lock(%s)",(int(uid),))
        c.execute("SELECT key,value FROM settings WHERE key=ANY(%s)",([count_key,mute_key],))
        vals={r["key"]:r["value"] for r in c.fetchall()}
        try:
            until=datetime.fromisoformat(vals.get(mute_key,""))
            if until>now: return True,INVALID_UTR_LIMIT
            if until<=now: count=0
        except (ValueError,TypeError):
            try: count=int(vals.get(count_key,"0"))
            except ValueError: count=0
        count+=1
        c.execute("INSERT INTO settings(key,value,updated_at) VALUES(%s,%s,NOW()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()",(count_key,str(count)))
        if count>=INVALID_UTR_LIMIT:
            until=now+timedelta(minutes=INVALID_UTR_MUTE_MINUTES)
            c.execute("INSERT INTO settings(key,value,updated_at) VALUES(%s,%s,NOW()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()",(mute_key,until.isoformat()))
    with _cache_lock:
        _settings_cache.pop(count_key,None); _settings_cache.pop(mute_key,None)
    return count>=INVALID_UTR_LIMIT,count


def clear_invalid_utr_attempts(uid: int):
    keys = [f"invalid_utr:{uid}:count",f"invalid_utr:{uid}:muted_until"]
    with db2_conn() as (_, c):
        c.execute("DELETE FROM settings WHERE key=ANY(%s)",(keys,))
    with _cache_lock:
        for key in keys: _settings_cache.pop(key,None)


def post_contact_stage(uid: int) -> int:
    value = get_setting(_state_key(uid,"post_contact_stage"),"0")
    try: return int(value or 0)
    except ValueError: return 0


def handle_post_contact_message(message) -> bool:
    """After contact collection, allow /start and /status; guide then silence other input."""
    uid = message.from_user.id
    stage = post_contact_stage(uid)
    if stage <= 0:
        return False
    if message.content_type == "text" and (message.text or "").split("@",1)[0].split()[0:1] in (["/start"],["/renew"],["/status"]):
        clear_flow(uid,"post_contact_stage")
        return False
    if stage == 1:
        set_flow(uid,"post_contact_stage","2")
        bot.send_message(message.chat.id,"Please use the /start or /status options for further assistance.")
    elif stage == 2:
        set_flow(uid,"post_contact_stage","3")
        bot.send_message(message.chat.id,"You can only use these 3 options now: 1) /start or /status, 2) restart the bot, or 3) wait until the next day for your message limit to reset.")
    return True


def record_user(message):
    # Telegram user profile is fetched live for the contact row; no extra user
    # table is needed. This function is intentionally lightweight.
    return message.from_user

# ---------------------------------------------------------------------------
# Workflow state, rate limiting and reusable UI
# ---------------------------------------------------------------------------
def _state_key(uid: int, name: str) -> str:
    return f"flow:{uid}:{name}"


def get_flow(uid: int, name: str) -> str | None:
    return get_setting(_state_key(uid, name))


def set_flow(uid: int, name: str, value: str):
    set_setting(_state_key(uid, name), value)


def clear_flow(uid: int, name: str):
    with db2_conn() as (_, c):
        c.execute("DELETE FROM settings WHERE key=%s", (_state_key(uid, name),))
    with _cache_lock:
        _settings_cache.pop(_state_key(uid, name), None)


def _cooldown(uid: int, kind: str) -> bool:
    now_mono = time.monotonic()
    key = (uid, kind)
    with _cache_lock:
        last = _user_cooldowns.get(key, 0)
        if now_mono - last < BUTTON_COOLDOWN_SECONDS:
            return True
        _user_cooldowns[key] = now_mono
        if len(_user_cooldowns) > CACHE_MAX_ITEMS:
            cutoff = now_mono - BUTTON_COOLDOWN_SECONDS * 2
            for k, v in list(_user_cooldowns.items()):
                if v < cutoff:
                    _user_cooldowns.pop(k, None)
        return False


def is_muted(uid: int) -> bool:
    with _cache_lock:
        expiry = _spam_mutes.get(uid, 0)
        if expiry > time.monotonic():
            return True
        _spam_mutes.pop(uid, None)
    # Read DB2 directly: the 20-minute lock must survive restarts and be visible across bot instances.
    try:
        with db2_conn() as (_,c):
            c.execute("SELECT value FROM settings WHERE key=%s",(f"invalid_utr:{uid}:muted_until",))
            row=c.fetchone()
        return bool(row and datetime.fromisoformat(row["value"]) > local_now())
    except Exception:
        log.exception("Could not check persisted invalid-UTR mute for user %s",uid)
        return False


def mark_invalid_activity(uid: int):
    """Strike collection is dormant until threshold is finalized by owner."""
    if SPAM_STRIKE_THRESHOLD <= 0:
        return
    now_mono = time.monotonic()
    with _cache_lock:
        q = _invalid_activity[uid]
        q.append(now_mono)
        while q and now_mono - q[0] > SPAM_STRIKE_WINDOW:
            q.popleft()
        if len(q) >= SPAM_STRIKE_THRESHOLD:
            _spam_mutes[uid] = now_mono + SPAM_MUTE_SECONDS
            q.clear()


def welcome_text(user) -> str:
    name = (user.first_name or "there").replace("<", "&lt;").replace(">", "&gt;")
    return (f"👋 <b>Welcome! {name}</b>\nWe're Happy to Have You Here ❤️\n\n"
            "Thank you for choosing us!\n\nGet started with our simple and affordable subscription plans.\n\n"
            "💎 <b>Available Plans</b>\n\n"
            "📌 <b>How to Get Access:</b>\n1. Select your preferred plan.\n"
            "2. Complete your UPI payment.\n3. Enter your 12-digit UTR number.\n"
            "4. Get access after automatic payment verification.\n\n"
            "Your Choice. Your Convenience.\nThank you for being with us! ❤️\n\n"
            "<i>(If you have already paid, select your plan and enter your already-paid 12-digit UTR reference number.)</i>")


def plan_keyboard():
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("🔵 15 Days — ₹30", callback_data="plan:15"),
        types.InlineKeyboardButton("🟢 25 Days — ₹60", callback_data="plan:25"),
    )
    return markup


def admin_keyboard():
    k = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    labels = [
        "1. Upload bank statements", "2. Today's total payments",
        "3. Admin slot phase details", "4. Upload any other file",
        "5. Stop receiving payments today", "6. Download DB2 files",
        "7. Update main channel",
    ]
    for label in labels:
        k.add(types.KeyboardButton(label))
    if daily_stop_active():
        k.add(types.KeyboardButton("Resume Payments"))
    return k


def payment_screen_text(uid: int, days: int) -> tuple[str, str | None]:
    amount = PLANS[days]
    upi = get_setting("payment_upi_id", os.getenv("UPI_ID", "").strip()) or "Not configured"
    qr_id = get_setting("payment_qr_file_id")
    body = (
        "💳 <b>Complete Your Payment</b>\n\nPlease review your order details before making the payment.\n\n"
        "📋 <b>Order Details</b>\n"
        f"Telegram ID: <code>{uid}</code>\nSelected Plan: <b>{days} Days</b>\nTotal Amount: <b>₹{amount:.0f}</b>\n\n"
        "📱 <b>Scan QR Code to Pay</b>\nScan using any supported UPI app.\n\n"
        f"🏦 <b>UPI ID</b>\n<code>{upi}</code>\n\n"
        "📌 <b>Payment Instructions</b>\n1. Scan this QR code or use the UPI ID.\n"
        "2. Pay the exact amount displayed above.\n3. Enter your 12-digit UTR number.\n\n"
        "✨ Automatic payment verification"
    )
    return body, qr_id


def send_payment_screen(chat_id: int, uid: int, days: int, welcome_message_id: int | None = None):
    body, qr_id = payment_screen_text(uid,days)
    if welcome_message_id is not None:
        try:
            bot.edit_message_text(body,chat_id,welcome_message_id,reply_markup=None,disable_web_page_preview=True)
        except Exception:
            log.exception("Could not edit welcome message into payment screen for %s",uid)
            try: bot.delete_message(chat_id,welcome_message_id)
            except Exception: pass
            bot.send_message(chat_id,body,disable_web_page_preview=True,protect_content=True)
    else:
        bot.send_message(chat_id,body,disable_web_page_preview=True,protect_content=True)
    if qr_id:
        bot.send_photo(chat_id,qr_id,caption="📌 Scan this QR code and pay the exact amount for your selected plan.",protect_content=True)
    bot.send_message(chat_id,"Please paste your 12-digit UTR here.")

# ---------------------------------------------------------------------------
# Channel checks and access delivery
# ---------------------------------------------------------------------------
def channel_membership(uid: int, channel_key: str) -> bool | None:
    try:
        member = bot.get_chat_member(CHANNELS[channel_key], uid)
        return member.status in ("creator", "administrator", "member") or (
            member.status == "restricted" and bool(getattr(member, "is_member", False)))
    except Exception:
        log.exception("Membership check failed: user=%s channel=%s", uid, channel_key)
        return None


def bot_can_manage_channel(channel_key: str) -> bool:
    try:
        me = bot.get_me()
        member = bot.get_chat_member(CHANNELS[channel_key], me.id)
        if member.status not in ("creator", "administrator"):
            return False
        return bool(getattr(member, "can_invite_users", False) and getattr(member, "can_restrict_members", False))
    except Exception:
        log.exception("Could not verify bot permissions for channel %s", channel_key)
        return False


def create_personal_invite(uid: int, channel_key: str) -> str | None:
    member = channel_membership(uid, channel_key)
    if member is None:
        raise RuntimeError("Could not verify channel membership; invite creation stopped for safety.")
    if member:
        return None
    link = bot.create_chat_invite_link(
        chat_id=CHANNELS[channel_key], member_limit=1,
        expire_date=int((utc_now() + timedelta(hours=24)).timestamp()),
        name=f"Subscription-{uid}-{int(time.time())}")
    return link.invite_link


def ensure_channel_access(subscription_row: dict, channel_key: str):
    """Record that this active payment grants access to the requested channel."""
    with db2_conn() as (_,c):
        c.execute("""INSERT INTO subscription_channel_access(subscription_sn,telegram_id,channel_id,expiry_date)
                     VALUES(%s,%s,%s,%s) ON CONFLICT(subscription_sn,channel_id)
                     DO UPDATE SET expiry_date=GREATEST(subscription_channel_access.expiry_date,EXCLUDED.expiry_date)""",
                  (subscription_row["sn"],int(subscription_row["telegram_id"]),channel_key,subscription_row["expiry_date"]))


def get_or_create_subscription_invite(row: dict, channel_key: str) -> str | None:
    uid=int(row["telegram_id"])
    with db2_conn() as (_,c):
        c.execute("SELECT invite_link,invite_expires_at FROM subscription_channel_access WHERE subscription_sn=%s AND channel_id=%s",(row["sn"],channel_key))
        saved=c.fetchone()
    if saved and saved["invite_link"] and saved["invite_expires_at"] and saved["invite_expires_at"] > utc_now():
        return saved["invite_link"]
    invite=create_personal_invite(uid,channel_key)
    if invite:
        expires=utc_now()+timedelta(hours=24)
        with db2_conn() as (_,c):
            c.execute("UPDATE subscription_channel_access SET invite_link=%s,invite_expires_at=%s WHERE subscription_sn=%s AND channel_id=%s",(invite,expires,row["sn"],channel_key))
    return invite


def send_active_confirmation(row: dict, target_channel: str | None = None):
    uid=int(row["telegram_id"])
    channel_key=target_channel or row["channel_id"] or current_channel_key()
    ensure_channel_access(row,channel_key)
    membership=channel_membership(uid,channel_key)
    if membership is None:
        raise RuntimeError(f"Could not safely check membership in Channel {channel_key}.")
    if membership:
        access_line=f"You are already a member of Channel {channel_key}. No new invitation is needed."
    else:
        invite=get_or_create_subscription_invite(row,channel_key)
        if not invite:
            access_line=f"You are already a member of Channel {channel_key}. No new invitation is needed."
        else:
            access_line=("You can now join your channel using this personal invitation link.\n"
                         "Each link can be used once and expires in 24 hours.\n\n"
                         f"🔗 <b>Channel {channel_key}:</b> {invite}")
    msg=(
        "🎉 <b>Payment Verified Successfully!</b>\n\n"
        "Your payment has been successfully verified, and your subscription is now <b>ACTIVE</b>. ✅\n\n"
        "📋 <b>Subscription Details</b>\n"
        f"- <b>Plan:</b> {row['plan_days']} Days\n"
        f"- <b>Amount Paid:</b> ₹{Decimal(row['amount']):.0f}\n"
        f"- <b>Payment Reference:</b> <code>{row['utr_reference']}</code>\n"
        f"- <b>Valid Until:</b> {ist_text(row['expiry_date'])}\n\n"
        "🔓 <b>Your access is now ready!</b>\n\n"+access_line+
        "\n\n🙏 Thank you for choosing us!\n\n<b>Enjoy your subscription! ❤️</b>"
    )
    bot.send_message(uid,msg,disable_web_page_preview=True,protect_content=True)


def send_contact_prompt(uid: int):
    with db2_conn() as (_,c):
        c.execute("SELECT 1 FROM user_contact_info WHERE telegram_id=%s LIMIT 1",(uid,))
        if c.fetchone(): return True
    if get_flow(uid,"contact_pending")=="1":
        if get_flow(uid,"contact_prompt_v2")!="1":
            bot.send_message(uid,"Please send your preferred contact details (maximum 20 characters).",protect_content=True)
            set_flow(uid,"contact_prompt_v2","1")
        return True
    if get_flow(uid,"contact_intro_sent")!="1":
        bot.send_message(uid,
            "❤️ <b>We Don't Want to Lose You!</b>\n\n"
            "We hope you feel the same way and trust us!\n\n"
            "We'd love to stay connected with you, even if our current Telegram channel or bot becomes unavailable.\n\n"
            "📩 You can share your <b>Email ID, Contact Number, or any other preferred contact detail</b> so we can reach you with updates about our new bot or replacement channel.\n\n"
            "🔐 <b>Your unique Telegram ID and subscription details are safely stored in our records!</b>\n\n"
            "Even if our channel gets suspended, blocked, or replaced, your active subscription and remaining validity will be preserved.\n"
            "We'll help you regain access through our new bot.\n\n"
            "🤝 <b>Stay Connected. Your Subscription Stays With You!</b>\n\n"
            "Thank you for being part of our community. ❤️",protect_content=True)
        set_flow(uid,"contact_intro_sent","1")
    bot.send_message(uid,"Please send your preferred contact details (maximum 20 characters).",protect_content=True)
    set_flow(uid,"contact_pending","1")
    set_flow(uid,"contact_prompt_v2","1")
    clear_flow(uid,"contact_intro_sent")
    return True


def queue_activation_job(subscription_sn: int):
    with db2_conn() as (_, c):
        c.execute("INSERT INTO activation_jobs(subscription_sn) VALUES(%s) ON CONFLICT(subscription_sn) DO NOTHING", (subscription_sn,))

# ---------------------------------------------------------------------------
# UTR submission and batch verification
# ---------------------------------------------------------------------------
def _delete_processing_message(chat_id: int, message_id: int | None):
    if message_id is None:
        return
    try:
        bot.delete_message(chat_id,message_id)
    except Exception:
        log.debug("Processing message could not be deleted: chat=%s message=%s",chat_id,message_id)


def send_utr_received(chat_id: int):
    """Acknowledge receipt before any activation/verification notification."""
    return bot.send_message(
        chat_id,
        "✅ <b>UTR Received Successfully!</b>\n\n"
        "Your 12-digit UTR has been received and submitted for automatic verification.\n\n"
        "📌 <b>Please Note:</b>\n"
        "- If the latest bank statement has not yet been uploaded, your payment will remain pending.\n"
        "- Your UTR will be automatically checked after the next bank statement upload.\n"
        "- You will receive a notification once your payment is successfully verified.\n\n"
        "⏳ <b>Processing Notice:</b>\n"
        "If the server is busy, verification may take a little longer than usual. Kindly be patient while we process your request.\n\n"
        "🙏 Thank you for your patience and understanding!"
    )


def submit_utr(message):
    uid = message.from_user.id
    raw = message.text or ""
    if not re.fullmatch(r"[0-9]{12}",raw):
        muted,attempts = register_invalid_utr_attempt(uid)
        if muted:
            bot.reply_to(message,"Please try again later with a valid paid UTR number.")
        else:
            bot.reply_to(message,"Please enter a valid 12-digit UTR number only.")
        return
    if is_muted(uid):
        return
    plan_text = get_flow(uid,"plan_days")
    if not plan_text:
        bot.reply_to(message,"Please select a subscription plan first using /start.")
        return
    days = int(plan_text)
    amount = PLANS[days]
    clear_invalid_utr_attempts(uid)
    processing = bot.send_message(message.chat.id,"⏳ Please wait, we are processing your request...")

    def respond(text: str):
        _delete_processing_message(message.chat.id,processing.message_id)
        bot.send_message(message.chat.id,text)

    try:
        # DB1 lookup is authoritative for instant verification; DB2 is authoritative for duplicates.
        with db1_conn() as (_,c):
            c.execute("SELECT tran_date,credit_amt,particular_utr FROM bank_transactions WHERE particular_utr=%s",(raw,))
            bank_row = c.fetchone()
        with db2_conn() as (_,c):
            c.execute("SELECT * FROM user_subscriptions WHERE utr_reference=%s",(raw,))
            existing = c.fetchone()
        if existing:
            if int(existing["telegram_id"]) != uid:
                respond("This UTR has already been used by another account. Please contact support."+support_text())
                return
            if existing["utr_status"] == "expired" or (existing["utr_status"] == "active" and existing["expiry_date"] and existing["expiry_date"] < local_today()):
                respond("This UTR belongs to an expired subscription. Please make a new payment to renew your access."+support_text())
                return
            if existing["utr_status"] == "active":
                if int(existing["plan_days"]) != days or Decimal(existing["amount"]) != amount:
                    respond("The selected plan does not match the plan originally paid for with this UTR. Please select the correct plan.")
                    return
                _delete_processing_message(message.chat.id,processing.message_id)
                send_utr_received(message.chat.id)
                bot.send_message(
                    message.chat.id,
                    "This UTR is already verified and your subscription is active. "
                    "No new verification or invitation is being sent. Use /status to check your access."
                )
                clear_flow(uid,"plan_days")
                return
            # Existing pending UTRs are rechecked against DB1 immediately, not blocked by RAM cache.
            if bank_row:
                # This UTR was previously accepted as pending. Acknowledge it first;
                # only then run immediate verification and send any activation notice.
                _delete_processing_message(message.chat.id,processing.message_id)
                send_utr_received(message.chat.id)
                process_pending_batch(1,only_sn=existing["sn"])
                deliver_activation_jobs(1,only_subscription=existing["sn"])
                with db2_conn() as (_,c):
                    c.execute("SELECT * FROM user_subscriptions WHERE sn=%s",(existing["sn"],))
                    refreshed = c.fetchone()
                if refreshed is None:
                    return  # The batch worker already notified the user about a credit mismatch.
                if refreshed["utr_status"] == "active":
                    return
            respond("This UTR is already in the verification queue. It will be checked automatically after the next bank statement update.")
            return

        # Do not use the process-local cache for duplicate decisions. PostgreSQL uniqueness is final.
        with db2_conn() as (_,c):
            c.execute("SELECT pg_advisory_xact_lock(%s)",(int(uid),))
            if not reserve_daily_utr_upload(c,uid,local_today()):
                respond("You have reached the limit of 2 UTR submissions for today. Please try again tomorrow.")
                return
            c.execute("""INSERT INTO user_subscriptions
                (telegram_id,utr_reference,row_created_on,amount,total_amount,plan_days,utr_status,tran_date,expiry_date,channel_id)
                VALUES(%s,%s,%s,%s,0,%s,'pending',%s,NULL,NULL)
                ON CONFLICT(utr_reference) DO NOTHING RETURNING sn""",
                (uid,raw,local_today(),amount,days,bank_row["tran_date"] if bank_row else None))
            inserted = c.fetchone()
            if not inserted:
                # Duplicate race: undo this attempt's daily reservation.
                c.execute("UPDATE daily_utr_uploads SET upload_count=GREATEST(upload_count-1,0) WHERE telegram_id=%s AND usage_date=%s",(uid,local_today()))
                c.execute("SELECT * FROM user_subscriptions WHERE utr_reference=%s",(raw,))
                raced = c.fetchone()
                if raced and int(raced["telegram_id"]) == uid and raced["utr_status"] == "active":
                    _delete_processing_message(message.chat.id,processing.message_id)
                    send_utr_received(message.chat.id)
                    bot.send_message(message.chat.id,
                        "This UTR is already verified and your subscription is active. "
                        "No new verification or invitation is being sent. Use /status to check your access.")
                    clear_flow(uid,"plan_days")
                    return
                respond("This UTR has already been submitted. Please do not submit it again.")
                return
            if bank_row and Decimal(bank_row["credit_amt"]) != amount:
                c.execute("DELETE FROM user_subscriptions WHERE sn=%s AND utr_status='pending'",(inserted["sn"],))
                respond("Your UTR was found, but the bank credit does not match the selected plan amount. Please select the correct plan and submit the matching paid UTR."+support_text())
                return
            # A newly accepted UTR replaces older pending requests; active history is preserved.
            c.execute("DELETE FROM user_subscriptions WHERE telegram_id=%s AND utr_status='pending' AND sn<>%s",(uid,inserted["sn"]))
        clear_flow(uid,"plan_days")
        _delete_processing_message(message.chat.id,processing.message_id)
        send_utr_received(message.chat.id)
        # If DB1 already contains the UTR, verify and deliver immediately.
        # Verification/notification failures must not contradict the saved-UTR acknowledgement.
        if bank_row:
            try:
                process_pending_batch(1,only_sn=inserted["sn"])
                deliver_activation_jobs(1,only_subscription=inserted["sn"])
            except Exception:
                log.exception("Immediate DB1 verification failed after saving UTR for user %s",uid)
    except Exception:
        log.exception("UTR submission failed for user %s",uid)
        respond("We could not process your UTR right now. Please try again shortly. If the issue continues, contact support."+support_text())
    finally:
        _delete_processing_message(message.chat.id,processing.message_id)


def process_pending_batch(limit: int = UTR_BATCH_SIZE, only_sn: int | None = None) -> int:
    """Lock a small FIFO batch in DB2, check DB1 in one query, then update DB2.

    The DB2 transaction stays open while DB1 is queried. A crash rolls back the
    row locks, leaving pending UTRs available for the next worker cycle.
    """
    processed = 0
    with db2_conn() as (_, c):
        if only_sn is not None:
            c.execute("""SELECT sn,telegram_id,utr_reference,amount,plan_days,row_created_on
                         FROM user_subscriptions WHERE utr_status='pending' AND sn=%s
                         FOR UPDATE SKIP LOCKED""",(only_sn,))
        else:
            c.execute("""SELECT sn,telegram_id,utr_reference,amount,plan_days,row_created_on
                         FROM user_subscriptions WHERE utr_status='pending'
                         ORDER BY sn LIMIT %s FOR UPDATE SKIP LOCKED""",(limit,))
        pending = c.fetchall()
        if not pending:
            return 0
        utrs = [r["utr_reference"] for r in pending]
        with db1_conn() as (_, b):
            b.execute("""SELECT particular_utr,tran_date,credit_amt FROM bank_transactions
                         WHERE particular_utr = ANY(%s)""", (utrs,))
            bank_rows = {r["particular_utr"]: r for r in b.fetchall()}
        for p in pending:
            bank = bank_rows.get(p["utr_reference"])
            if not bank:
                continue
            if Decimal(bank["credit_amt"]) != Decimal(p["amount"]):
                c.execute("DELETE FROM user_subscriptions WHERE sn=%s AND utr_status='pending'", (p["sn"],))
                try:
                    bot.send_message(p["telegram_id"],
                        "Your UTR was found, but the bank credit does not match the selected plan amount. "
                        "Please check your payment details and select the correct plan. Contact support if needed." + support_text())
                except Exception:
                    log.exception("Could not notify amount mismatch for UTR %s", p["utr_reference"])
                processed += 1
                continue
            # Active channel is deliberately read at successful verification time.
            c.execute("SELECT value FROM settings WHERE key='active_channel'")
            active = c.fetchone()
            channel_key = active["value"] if active and active["value"] in CHANNELS else "A"
            expiry = p["row_created_on"] + timedelta(days=int(p["plan_days"]))
            c.execute("SELECT COALESCE(SUM(amount),0) AS global_total FROM user_subscriptions WHERE utr_status IN ('active','expired')")
            running_total = Decimal(c.fetchone()["global_total"]) + Decimal(p["amount"])
            # total_amount is a global cumulative total across all customers,
            # not a per-user subtotal. Keep the snapshot consistent on every row.
            c.execute("UPDATE user_subscriptions SET total_amount=%s", (running_total,))
            c.execute("""UPDATE user_subscriptions SET utr_status='active',tran_date=%s,
                         expiry_date=%s,channel_id=%s,total_amount=%s WHERE sn=%s
                         RETURNING *""",
                      (bank["tran_date"], expiry, channel_key, running_total, p["sn"]))
            active_row = c.fetchone()
            c.execute("""INSERT INTO subscription_channel_access(subscription_sn,telegram_id,channel_id,expiry_date)
                         VALUES(%s,%s,%s,%s) ON CONFLICT(subscription_sn,channel_id) DO NOTHING""",
                      (p["sn"],p["telegram_id"],channel_key,expiry))
            c.execute("INSERT INTO activation_jobs(subscription_sn) VALUES(%s) ON CONFLICT(subscription_sn) DO NOTHING", (p["sn"],))
            processed += 1
    return processed


def deliver_activation_jobs(limit: int = 25, only_subscription: int | None = None):
    with db2_conn() as (_,c):
        if only_subscription is not None:
            c.execute("""SELECT j.sn AS job_sn,j.subscription_sn,j.successful_counted,j.confirmation_sent,j.contact_prompt_sent,s.*
                         FROM activation_jobs j JOIN user_subscriptions s ON s.sn=j.subscription_sn
                         WHERE j.next_attempt<=NOW() AND j.subscription_sn=%s
                         FOR UPDATE OF j SKIP LOCKED""",(only_subscription,))
        else:
            c.execute("""SELECT j.sn AS job_sn,j.subscription_sn,j.successful_counted,j.confirmation_sent,j.contact_prompt_sent,s.*
                         FROM activation_jobs j JOIN user_subscriptions s ON s.sn=j.subscription_sn
                         WHERE j.next_attempt<=NOW() ORDER BY j.sn LIMIT %s FOR UPDATE OF j SKIP LOCKED""",(limit,))
        jobs=c.fetchall()
        for job in jobs:
            try:
                if not job["confirmation_sent"]:
                    send_active_confirmation(dict(job))
                    c.execute("UPDATE activation_jobs SET confirmation_sent=TRUE WHERE sn=%s",(job["job_sn"],))
                if not job["successful_counted"]:
                    _record_successful_payment(c,job)
                if not job["contact_prompt_sent"]:
                    send_contact_prompt(int(job["telegram_id"]))
                    c.execute("UPDATE activation_jobs SET contact_prompt_sent=TRUE WHERE sn=%s",(job["job_sn"],))
                c.execute("DELETE FROM activation_jobs WHERE sn=%s",(job["job_sn"],))
            except Exception as exc:
                c.execute("UPDATE activation_jobs SET status='retry',attempts=attempts+1,last_error=%s,next_attempt=NOW()+INTERVAL '2 minutes' WHERE sn=%s",(str(exc)[:1000],job["job_sn"]))
                log.exception("Activation delivery failed for subscription %s",job["subscription_sn"])


def _record_successful_payment(c, row):
    today = row["tran_date"] or local_today()
    channel_key = row["channel_id"]
    c.execute("""INSERT INTO payment_count(tran_date,total_payments,total_30_payments,total_60_payments,total_sum,channel_id)
                 VALUES(%s,1,%s,%s,%s,%s)
                 ON CONFLICT(tran_date,channel_id) DO UPDATE SET
                   total_payments=payment_count.total_payments+1,
                   total_30_payments=payment_count.total_30_payments+EXCLUDED.total_30_payments,
                   total_60_payments=payment_count.total_60_payments+EXCLUDED.total_60_payments,
                   total_sum=payment_count.total_sum+EXCLUDED.total_sum""",
              (today, 1 if Decimal(row["amount"]) == 30 else 0,
               1 if Decimal(row["amount"]) == 60 else 0, row["amount"], channel_key))
    c.execute("""INSERT INTO slot_phase_count(slot_date,successful_count,updated_at) VALUES(%s,1,NOW())
                 ON CONFLICT(slot_date) DO UPDATE SET successful_count=slot_phase_count.successful_count+1,updated_at=NOW()""",
              (local_today(),))
    c.execute("UPDATE activation_jobs SET successful_counted=TRUE WHERE subscription_sn=%s", (row["subscription_sn"],))

# ---------------------------------------------------------------------------
# Bank statement parser and importer
# ---------------------------------------------------------------------------
HEADER_ALIASES = {
    "tran_date": {"trandate", "transactiondate", "transactiondatevalue", "date"},
    "particular": {"particular", "particulars", "narration", "description", "remarks"},
    "debit": {"debit", "debitamount", "withdrawal", "withdrawals"},
    "credit": {"credit", "creditamount", "creditamt", "deposit", "deposits"},
}


def norm_header(value: str) -> str:
    # Bank exports often wrap headings across lines or add punctuation.
    return re.sub(r"[^a-z]", "", str(value).replace("\n", " ").lower())


def parse_date(value) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    value = str(value).strip()
    if not value:
        return None
    # Excel/PDF exports commonly include a time suffix even for date-only cells.
    value = re.sub(r"[ T]00:00:00(?:\.0+)?$", "", value)
    for fmt in (
        "%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d", "%d-%b-%Y",
        "%d/%m/%y", "%d-%m-%y", "%d-%b-%y", "%Y/%m/%d",
    ):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            pass
    # Handle common ISO timestamps with non-midnight times too.
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def parse_amount(value: str) -> Decimal | None:
    raw_value = str(value).strip()
    if not raw_value or raw_value in ("-", "—"):
        return None
    # Ignore currency labels and thousands separators; retain sign and decimal point.
    raw = re.sub(r"[^0-9,.-]", "", raw_value).replace(",", "")
    if not raw or raw in ("-", "."):
        return None
    try:
        return Decimal(raw)
    except InvalidOperation:
        return None


def _rows_from_matrix(matrix):
    """Map statement columns by header names, never by assumed positions."""
    for header_idx, header in enumerate(matrix[:150]):
        norm = [norm_header(x) for x in header]
        indexes = {}
        for key, aliases in HEADER_ALIASES.items():
            matches = [i for i, item in enumerate(norm) if item in aliases]
            if len(matches) == 1:
                indexes[key] = matches[0]
        if not all(k in indexes for k in ("tran_date", "particular", "credit")):
            continue
        debit_idx = indexes.get("debit")
        results = []
        for row in matrix[header_idx + 1:]:
            required_max = max(indexes[k] for k in ("tran_date", "particular", "credit"))
            if len(row) <= required_max:
                continue
            dt = parse_date(row[indexes["tran_date"]])
            particular = str(row[indexes["particular"]] or "").strip()
            credit = parse_amount(row[indexes["credit"]])
            debit = parse_amount(row[debit_idx]) if debit_idx is not None and debit_idx < len(row) else None
            if not dt or not particular or credit is None or credit <= 0:
                continue
            if debit is not None and debit > 0:
                continue
            utrs = set(re.findall(r"(?<![0-9])([0-9]{12})(?![0-9])", particular))
            if len(utrs) != 1:
                continue
            results.append((dt, credit, next(iter(utrs))))
        return results
    return []


def _pdf_page_to_matrix(page):
    """Extract a PDF statement by word positions when pdfplumber finds no grid table."""
    words = page.extract_words() or []
    lines = []
    for word in sorted(words, key=lambda w: (round(w["top"] / 3) * 3, w["x0"])):
        top = round(word["top"] / 3) * 3
        if not lines or lines[-1][0] != top:
            lines.append((top, []))
        lines[-1][1].append(word)

    for line_index, (top, line_words) in enumerate(lines):
        tokens = [w["text"].strip().lower().replace(":", "") for w in line_words]
        starts = []
        i = 0
        while i < len(tokens):
            token = tokens[i]
            nxt = tokens[i + 1] if i + 1 < len(tokens) else ""
            if token in {"tran", "transaction", "value"} and nxt == "date":
                label = "Tran Date" if token != "value" else "Value Date"
                starts.append((line_words[i]["x0"], label))
                i += 2
                continue
            if token in {"particular", "particulars", "narration", "description", "remarks", "debit", "credit", "withdrawal", "withdrawals", "deposit", "deposits", "balance"}:
                label = {
                    "particulars": "Particular", "narration": "Particular", "description": "Particular", "remarks": "Particular",
                    "withdrawal": "Debit", "withdrawals": "Debit", "deposit": "Credit", "deposits": "Credit",
                }.get(token, token.title())
                starts.append((line_words[i]["x0"], label))
                i += 1
                if token == "balance" and nxt == "amount":
                    i += 1
                continue
            i += 1
        labels = {label for _, label in starts}
        if not {"Tran Date", "Particular", "Credit"}.issubset(labels):
            continue
        starts.sort(key=lambda item: item[0])
        header = [label for _, label in starts]
        matrix = [header]
        for _, data_words in lines[line_index + 1:]:
            cells = [[] for _ in starts]
            for word in data_words:
                col = -1
                for j, (x, _) in enumerate(starts):
                    if word["x0"] >= x - 1:
                        col = j
                    else:
                        break
                if col >= 0:
                    cells[col].append(word["text"])
            row = [" ".join(cell).strip() for cell in cells]
            if any(row):
                matrix.append(row)
        return matrix
    return []


def parse_statement(filename: str, data: bytes):
    ext = Path(filename.lower()).suffix
    if not ext:
        raise ValueError("The uploaded file has no extension. Please upload PDF, XLSX, XLS or CSV.")
    matrix = []
    excel_rows = None
    if ext == ".csv":
        text = data.decode("utf-8-sig", errors="replace")
        # Sniff comma/semicolon/tab-delimited bank exports, with CSV fallback.
        try:
            dialect = csv.Sniffer().sniff(text[:8192], delimiters=",;\t")
            matrix = list(csv.reader(io.StringIO(text), dialect))
        except csv.Error:
            matrix = list(csv.reader(io.StringIO(text)))
    elif ext == ".txt":
        text = data.decode("utf-8-sig", errors="replace")
        kv_rows = []
        for line in text.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                kv_rows.append([k.strip(), v.strip().strip('"')])
        if kv_rows and any(norm_header(r[0]) in {"trandate", "transactiondate"} for r in kv_rows if len(r) > 1):
            kv = {norm_header(r[0]): r[1] for r in kv_rows if len(r) > 1}
            matrix = [["Tran Date", "Credit", "Particular"],
                      [kv.get("trandate", kv.get("transactiondate", "")),
                       kv.get("creditamt", kv.get("creditamount", kv.get("credit", ""))),
                       kv.get("particularutr", kv.get("particular", ""))]]
        else:
            matrix = [re.split(r"\t+|\s{2,}|\|", line.strip()) for line in text.splitlines() if line.strip()]
    elif ext in (".xlsx", ".xls"):
        try:
            import pandas as pd
            # Read every worksheet: some bank exports place transactions on a later tab.
            sheets = pd.read_excel(io.BytesIO(data), sheet_name=None, header=None, dtype=object)
            excel_rows = []
            for frame in sheets.values():
                excel_rows.extend(_rows_from_matrix(frame.fillna("").values.tolist()))
        except ImportError as exc:
            if ext == ".xls":
                raise ValueError("Reading .xls files requires the xlrd package. Add xlrd to the bot requirements and redeploy.") from exc
            raise ValueError("Reading Excel files requires pandas and openpyxl in the bot requirements.") from exc
        except Exception as exc:
            if ext == ".xls" and ("xlrd" in str(exc).lower() or "engine" in str(exc).lower()):
                raise ValueError("Reading .xls files requires xlrd. Add xlrd to the bot requirements and redeploy.") from exc
            raise ValueError(f"Could not read the Excel statement: {exc}") from exc
    elif ext == ".pdf":
        try:
            import pdfplumber
        except ImportError as exc:
            raise ValueError("PDF upload support requires pdfplumber in the bot requirements.") from exc

        # PDF-only import: map Tran Date -> DB1.tran_date,
        # Credit -> DB1.credit_amt, and the 12-digit UTR in Particular
        # -> DB1.particular_utr. Value Date, Debit and Balance Amount are ignored.
        pdf_rows = []
        table_settings = [
            {},
            {"vertical_strategy": "text", "horizontal_strategy": "text",
             "intersection_tolerance": 5, "snap_tolerance": 4,
             "join_tolerance": 4, "edge_min_length": 3},
        ]
        with pdfplumber.open(io.BytesIO(data)) as pdf:
            for page in pdf.pages:
                page_rows = []
                # Try normal table detection, then text-based table detection.
                for settings in table_settings:
                    try:
                        tables = page.extract_tables(table_settings=settings) or []
                    except Exception:
                        tables = []
                    for table in tables:
                        found = _rows_from_matrix(table)
                        if found:
                            page_rows.extend(found)
                    if page_rows:
                        break

                # If this page has no detectable table grid, reconstruct columns
                # from selectable text positions as a fallback.
                if not page_rows:
                    fallback_matrix = _pdf_page_to_matrix(page)
                    if fallback_matrix:
                        page_rows.extend(_rows_from_matrix(fallback_matrix))
                pdf_rows.extend(page_rows)
        excel_rows = pdf_rows
    else:
        raise ValueError("Supported formats: PDF, XLSX, XLS, CSV and TXT.")
    rows = excel_rows if excel_rows is not None else _rows_from_matrix(matrix)
    if not rows:
        raise ValueError("No usable credit transactions found. Please check that the file contains Tran Date, Particular and Credit columns, with a 12-digit UTR in Particular.")
    # Remove duplicate UTRs inside one upload; DB1's unique constraint remains authoritative.
    unique = {}
    for row in rows:
        unique[row[2]] = row
    return list(unique.values())


def import_statement_bytes(filename: str, data: bytes):
    rows = parse_statement(filename, data)
    fresh = [r for r in rows if r[0] >= local_today() - timedelta(days=BANK_RETENTION_DAYS)]
    inserted = 0
    with db1_conn() as (_, c):
        values = [(d, amount, utr) for d, amount, utr in fresh]
        if values:
            execute_values(c, """INSERT INTO bank_transactions(tran_date,credit_amt,particular_utr)
                                  VALUES %s ON CONFLICT(particular_utr) DO NOTHING""", values)
            inserted = c.rowcount
    checked = process_pending_batch(UTR_BATCH_SIZE)
    while checked == UTR_BATCH_SIZE:
        checked = process_pending_batch(UTR_BATCH_SIZE)
    return len(rows), inserted

# ---------------------------------------------------------------------------
# User handlers
# ---------------------------------------------------------------------------
@bot.message_handler(commands=["start", "renew"])
def start_handler(message):
    uid = message.from_user.id
    if message.chat.type != "private":
        return
    if is_admin(uid):
        bot.send_message(message.chat.id,"Admin panel:",reply_markup=admin_keyboard())
        return
    # Respond immediately; database checks happen after the user sees feedback.
    quick = bot.send_message(message.chat.id,"⏳ Loading your subscription options...")
    try:
        if is_muted(uid):
            bot.edit_message_text("Please try again later.",message.chat.id,quick.message_id)
            return
        if _cooldown(uid,"start"):
            bot.delete_message(message.chat.id,quick.message_id)
            return
        reason = user_block_reason(for_new_request=True)
        if reason:
            bot.edit_message_text(reason,message.chat.id,quick.message_id)
            return
        allowed,used = save_user_count_event(uid,"start_count",START_DAILY_LIMIT)
        if not allowed:
            bot.edit_message_text(f"You have reached your daily limit of {START_DAILY_LIMIT} of {START_DAILY_LIMIT} /start requests.\nPlease try again tomorrow.",message.chat.id,quick.message_id)
            return
        clear_flow(uid,"post_contact_stage")
        set_flow(uid,"started_at",local_now().isoformat())
        bot.edit_message_text(welcome_text(message.from_user),message.chat.id,quick.message_id,reply_markup=plan_keyboard())
        _pending_start_messages[uid] = (message.chat.id,message.message_id)
        _pending_start_messages.move_to_end(uid)
        while len(_pending_start_messages)>CACHE_MAX_ITEMS:
            _pending_start_messages.popitem(last=False)
    except Exception:
        log.exception("/start handler failed for user %s",uid)
        try: bot.edit_message_text("We could not load the subscription options right now. Please try /start again.",message.chat.id,quick.message_id)
        except Exception: pass


@bot.callback_query_handler(func=lambda q: bool(q.data) and q.data.startswith("plan:"))
def choose_plan(query):
    uid = query.from_user.id
    if query.message.chat.type != "private" or is_admin(uid):
        bot.answer_callback_query(query.id, "Not available for this account.")
        return
    if is_muted(uid) or _cooldown(uid, "plan"):
        bot.answer_callback_query(query.id, "Please wait a moment before selecting again.")
        return
    reason = user_block_reason(for_new_request=False)
    started_at = get_flow(uid, "started_at")
    if reason:
        bot.answer_callback_query(query.id, "Payment requests are currently unavailable.", show_alert=True)
        return
    if daily_stop_active():
        try:
            started_before_stop = bool(started_at and datetime.fromisoformat(started_at).date() == local_today())
        except ValueError:
            started_before_stop = False
        if not started_before_stop:
            bot.answer_callback_query(query.id, "Today's payment slots are full. Please try again tomorrow.", show_alert=True)
            return
    try:
        days = int(query.data.split(":", 1)[1])
    except ValueError:
        bot.answer_callback_query(query.id, "Invalid plan.")
        return
    if days not in PLANS:
        bot.answer_callback_query(query.id, "Invalid plan.")
        return
    # Delete /start command and welcome response only; later messages remain.
    pending = _pending_start_messages.pop(uid, None)
    if pending:
        try:
            bot.delete_message(pending[0], pending[1])
        except Exception:
            log.debug("Could not delete /start message for %s", uid)
    set_flow(uid,"plan_days",str(days))
    bot.answer_callback_query(query.id,"Plan selected.")
    send_payment_screen(query.message.chat.id,uid,days,welcome_message_id=query.message.message_id)


@bot.message_handler(commands=["status"])
def status_handler(message):
    uid = message.from_user.id
    if message.chat.type != "private": return
    if is_admin(uid):
        bot.reply_to(message,"Admin account: daily status limits are bypassed.")
        return
    if is_muted(uid): return
    clear_flow(uid,"post_contact_stage")
    reason = user_block_reason(for_new_request=False)
    if reason:
        bot.reply_to(message,reason)
        return
    allowed,used = save_user_count_event(uid,"status_count",STATUS_DAILY_LIMIT)
    if not allowed:
        bot.reply_to(message,"⚠️ <b>Daily Status Check Limit Reached!</b>\n\nYou have used both status checks for today. Your limit will reset at midnight.")
        return
    with db2_conn() as (_,c):
        c.execute("""SELECT s.plan_days,s.utr_reference,s.expiry_date,s.utr_status,s.channel_id,
                    COALESCE((SELECT string_agg(DISTINCT a.channel_id, ', ' ORDER BY a.channel_id)
                              FROM subscription_channel_access a WHERE a.subscription_sn=s.sn AND a.expiry_date>=%s),s.channel_id) AS channels
                    FROM user_subscriptions s WHERE s.telegram_id=%s AND s.utr_status='active'
                    AND s.expiry_date>=%s ORDER BY s.expiry_date DESC,s.sn DESC""",(local_today(),uid,local_today()))
        rows=c.fetchall()
    if not rows:
        bot.reply_to(message,"No active subscription was found for your Telegram account. Use /start to subscribe or renew.")
        return
    lines=["📋 <b>Your Active Subscription Status</b>"]
    for i,r in enumerate(rows,1):
        lines.append(f"\n<b>Subscription {i}</b>\nPlan: {r['plan_days']} Days\nPayment Reference: <code>{r['utr_reference']}</code>\nValid Until: {ist_text(r['expiry_date'])}\nChannel(s): {r['channels'] or r['channel_id'] or '—'}")
    remaining=STATUS_DAILY_LIMIT-used
    lines.append(f"\n📊 <b>Status checks used today:</b> {used}/{STATUS_DAILY_LIMIT}")
    lines.append(f"You have {remaining} status check{'s' if remaining!=1 else ''} remaining today." if remaining else "Your status-check limit is reached. It resets at midnight.")
    bot.reply_to(message,"\n".join(lines))


@bot.message_handler(content_types=["text"], func=lambda m: bool(m.text) and not m.text.startswith("/") and m.chat.type=="private" and not is_admin(m.from_user.id))
def customer_text_handler(message):
    uid=message.from_user.id
    if handle_post_contact_message(message): return
    if is_muted(uid): return
    raw_text=message.text or ""
    if get_flow(uid,"contact_pending")=="1":
        contact=raw_text.strip()
        if not contact or len(raw_text)>20:
            bot.reply_to(message,"Please enter valid contact details (maximum 20 characters).")
            return
        with db2_conn() as (_,c):
            c.execute("SELECT pg_advisory_xact_lock(%s)",(int(uid),))
            c.execute("SELECT sn FROM user_contact_info WHERE telegram_id=%s LIMIT 1",(uid,))
            found=c.fetchone()
            if not found:
                c.execute("SELECT COALESCE(MAX(expiry_date),%s) AS expiry FROM user_subscriptions WHERE telegram_id=%s AND utr_status='active'",(local_today(),uid))
                exp=c.fetchone()["expiry"]
                c.execute("SELECT value FROM settings WHERE key='active_channel'")
                ch=c.fetchone()
                c.execute("""INSERT INTO user_contact_info(telegram_id,user_name,row_created_on,contact_details,expiry_date,channel_id)
                             VALUES(%s,%s,%s,%s,%s,%s)""",(uid,message.from_user.username or message.from_user.first_name or "",local_today(),contact,exp,ch["value"] if ch else "A"))
        clear_flow(uid,"contact_pending")
        set_flow(uid,"post_contact_stage","1")
        bot.reply_to(message,"Thank you! Your contact details have been saved securely. ❤️")
        return
    if re.fullmatch(r"[0-9]{12}",raw_text):
        if not user_access_open() and not get_flow(uid,"plan_days"):
            bot.reply_to(message,user_block_reason(for_new_request=False) or "Please come back during our service hours.")
            return
        submit_utr(message)
        return
    if get_flow(uid,"plan_days"):
        muted,attempts=register_invalid_utr_attempt(uid)
        bot.reply_to(message,"Please try again later with a valid paid UTR number." if muted else "Please enter a valid 12-digit UTR number only.")
        return
    bot.reply_to(message,"Please select a subscription plan first using /start.")


@bot.message_handler(content_types=["photo","video","audio","voice","sticker","document","animation","video_note","contact","location","venue","poll","dice"],func=lambda m:m.chat.type=="private" and not is_admin(m.from_user.id))
def reject_customer_media(message):
    if handle_post_contact_message(message): return
    uid=message.from_user.id
    if is_muted(uid): return
    if get_flow(uid,"contact_pending")=="1":
        bot.reply_to(message,"Please enter valid contact details (maximum 20 characters).")
    elif get_flow(uid,"plan_days"):
        muted,attempts=register_invalid_utr_attempt(uid)
        bot.reply_to(message,"Please try again later with a valid paid UTR number." if muted else "Please enter a valid 12-digit UTR number only. Text only; media and files are not accepted.")
    else:
        bot.reply_to(message,"Please select a subscription plan first using /start.")


@bot.message_handler(content_types=["any"],func=lambda m:m.chat.type=="private" and not is_admin(m.from_user.id))
def customer_other_message_handler(message):
    # Catch unsupported Telegram message types after contact collection or during input phases.
    if handle_post_contact_message(message): return
    uid=message.from_user.id
    if get_flow(uid,"contact_pending")=="1":
        bot.reply_to(message,"Please enter valid contact details (maximum 20 characters).")
    elif get_flow(uid,"plan_days"):
        muted,attempts=register_invalid_utr_attempt(uid)
        bot.reply_to(message,"Please try again later with a valid paid UTR number." if muted else "Please enter a valid 12-digit UTR number only. Text only; media and files are not accepted.")

# ---------------------------------------------------------------------------
# Admin panel and operations
# ---------------------------------------------------------------------------
def admin_main_menu(chat_id):
    bot.send_message(chat_id, "Admin panel — choose an operation:", reply_markup=admin_keyboard())


def _admin_set_mode(mode: str):
    set_setting("admin_mode", mode)



def _admin_text(message):
    t = (message.text or "").strip()
    chat_id = message.chat.id

    if t in ("/admin", "/start"):
        admin_main_menu(chat_id)
        return

    # Admin menu selections
    if t == "1. Upload bank statements":
        _admin_set_mode("bank")
        bot.reply_to(message, "Upload the bank statement as a PDF document, or paste the existing tran_date / credit_amt / particular_utr text format.")
        return

    elif t == "2. Today's total payments":
        _admin_set_mode("idle")
        _show_payment_totals(chat_id)
        return

    elif t == "3. Admin slot phase details":
        _admin_set_mode("idle")
        _show_slot_details(chat_id)
        return

    elif t == "4. Upload any other file":
        _admin_set_mode("idle")
        k = types.InlineKeyboardMarkup(row_width=1)
        k.add(types.InlineKeyboardButton("Check and Update UPI & QR Code", callback_data="admin:upi_qr"),
              types.InlineKeyboardButton("Get File ID", callback_data="admin:get_file_id"))
        bot.send_message(chat_id, "Upload Any Other File", reply_markup=k)
        return

    elif t == "5. Stop receiving payments today":
        _admin_set_mode("idle")
        k = types.InlineKeyboardMarkup()
        k.add(types.InlineKeyboardButton("Confirm — Stop Payments", callback_data="admin:stop_confirm"),
              types.InlineKeyboardButton("Cancel", callback_data="admin:cancel"))
        bot.send_message(chat_id, "⚠️ Are you sure you want to stop receiving payments for today?", reply_markup=k)
        return

    elif t == "Resume Payments":
        _admin_set_mode("idle")
        set_setting("daily_stop_date", local_today().isoformat())
        set_setting("daily_stop_active", "false")
        bot.reply_to(message, "Payments have been resumed. Today's successful payment count and slot phase have been preserved.", reply_markup=admin_keyboard())
        return

    elif t == "6. Download DB2 files":
        _admin_set_mode("idle")
        k = types.InlineKeyboardMarkup(row_width=1)
        k.add(types.InlineKeyboardButton("Download Complete DB2 Backup", callback_data="admin:db2_full"),
              types.InlineKeyboardButton("Download Individual Tables", callback_data="admin:db2_tables"))
        bot.send_message(chat_id, "Download DB2 Files", reply_markup=k)
        return

    elif t == "7. Update main channel":
        _admin_set_mode("idle")
        _show_channel_switch(chat_id)
        return

    elif t == "Yes" or t == "YES":
        return

    # Existing input-mode processing
    mode = get_setting("admin_mode")

    if mode in ("bank_text", "bank") and "=" in t and ("tran_date" in t.lower() or "tran date" in t.lower()):
        try:
            rows = parse_statement("statement.txt", t.encode("utf-8"))
            inserted = _insert_bank_rows(rows)
            process_pending_batch()
            bot.reply_to(message, f"Statement processed. Rows detected: {len(rows)}. New UTR records added: {inserted}.")
        except Exception as exc:
            bot.reply_to(message, f"Could not parse the pasted statement: {exc}")
        finally:
            _admin_set_mode("idle")
        return

    if mode == "upi":
        if len(t) > 15:
            bot.reply_to(message, "UPI ID must be no longer than 15 characters. Please try again.")
            return
        set_flow(ADMIN_ID, "new_upi", t)
        bot.reply_to(message, f"Please confirm this UPI ID: <code>{t}</code>",
                     reply_markup=_yes_no_keyboard("upi_confirm"))
        return

    admin_main_menu(chat_id)

    

def _yes_no_keyboard(prefix):
    k = types.InlineKeyboardMarkup()
    k.add(types.InlineKeyboardButton("YES", callback_data=f"{prefix}:yes"),
          types.InlineKeyboardButton("Cancel", callback_data=f"{prefix}:no"))
    return k


def _insert_bank_rows(rows):
    fresh = [(d, amt, utr) for d, amt, utr in rows if d >= local_today() - timedelta(days=BANK_RETENTION_DAYS)]
    if not fresh:
        return 0
    with db1_conn() as (_, c):
        execute_values(c, "INSERT INTO bank_transactions(tran_date,credit_amt,particular_utr) VALUES %s ON CONFLICT(particular_utr) DO NOTHING", fresh)
        return c.rowcount


def _show_payment_totals(chat_id):
    today = local_today()
    with db2_conn() as (_, c):
        c.execute("""SELECT channel_id,total_payments,total_30_payments,total_60_payments,total_sum
                     FROM payment_count WHERE tran_date=%s ORDER BY channel_id""", (today,))
        rows = c.fetchall()
    totals = {r["channel_id"]: r for r in rows}
    total_n = sum(int(r["total_payments"]) for r in rows)
    total_sum = sum((Decimal(r["total_sum"]) for r in rows), Decimal("0"))
    total30 = sum(int(r["total_30_payments"]) for r in rows)
    total60 = sum(int(r["total_60_payments"]) for r in rows)
    text = (f"<b>Today's Payment Summary</b>\n\nTotal payments: {total_n}\nTotal amount received: ₹{total_sum:.2f}\n"
            f"₹30 payments: {total30}\n₹60 payments: {total60}\n\n")
    for key in ("A", "B"):
        r = totals.get(key)
        text += f"<b>Channel {key}</b>: {int(r['total_payments']) if r else 0} records — ₹{Decimal(r['total_sum']) if r else Decimal('0'):.2f}\n"
    bot.send_message(chat_id, text)


def _show_slot_details(chat_id):
    count = get_slot_count()
    phase, cap, left = phase_info(count)
    next_warn = 150 if count < 150 else 220 if count < 220 else 320 if count < 320 else None
    countdown = f"Next warning at {next_warn} ({next_warn-count} payments remaining)." if next_warn else "No further warning threshold today."
    bot.send_message(chat_id,
        f"<b>Daily Slot Phase Status</b>\n\n{phase} Active\nSuccessful payments today: {count} / {cap}\n\n"
        f"Current phase: {phase}\nRemaining slots: {left}\nCountdown: {countdown}")


def _show_channel_switch(chat_id):
    active = current_channel_key()
    with db2_conn() as (_, c):
        c.execute("""SELECT a.channel_id,COUNT(*) AS n FROM subscription_channel_access a
                     JOIN user_subscriptions s ON s.sn=a.subscription_sn
                     WHERE s.utr_status='active' AND s.expiry_date>=%s AND a.expiry_date>=%s GROUP BY a.channel_id""",(local_today(),local_today()))
        counts = {r["channel_id"]: int(r["n"]) for r in c.fetchall()}
    text = "<b>Select Main Channel</b>\n\n"
    for key in ("A", "B"):
        text += f"Channel {key} — {'Currently Active' if active == key else 'Backup / Standby'}\nActive subscription records: {counts.get(key,0)}\n\n"
    k = types.InlineKeyboardMarkup(row_width=2)
    k.add(types.InlineKeyboardButton(f"Channel A ({counts.get('A',0)})", callback_data="admin:channel:A"),
          types.InlineKeyboardButton(f"Channel B ({counts.get('B',0)})", callback_data="admin:channel:B"))
    bot.send_message(chat_id, text, reply_markup=k)


def _admin_callback(q):
    if not is_admin(q.from_user.id):
        bot.answer_callback_query(q.id, "Unauthorized", show_alert=True)
        return
    data = q.data
    if data == "admin:cancel":
        bot.answer_callback_query(q.id, "Cancelled")
        bot.edit_message_text("Cancelled.", q.message.chat.id, q.message.message_id)
    elif data == "admin:stop_confirm":
        set_setting("daily_stop_date", local_today().isoformat())
        set_setting("daily_stop_active", "true")
        bot.answer_callback_query(q.id, "Payments stopped for today.")
        bot.edit_message_text("New payment requests are stopped for today. Existing selected-plan users and pending UTR verification can continue.", q.message.chat.id, q.message.message_id)
        admin_main_menu(q.message.chat.id)
    elif data.startswith("admin:upi_qr"):
        upi = get_setting("payment_upi_id", os.getenv("UPI_ID", "Not configured"))
        qr = get_setting("payment_qr_file_id")
        bot.answer_callback_query(q.id)
        bot.send_message(q.message.chat.id, f"Current UPI ID: <code>{upi}</code>")
        if qr:
            bot.send_photo(q.message.chat.id, qr, caption="Current QR code in use.")
        else:
            bot.send_message(q.message.chat.id, "No QR code is currently configured.")
        _admin_set_mode("upi")
        bot.send_message(q.message.chat.id, "Please enter the new UPI ID (maximum 15 characters).")
    elif data.startswith("upi_confirm:"):
        if data.endswith(":yes"):
            _admin_set_mode("qr")
            bot.answer_callback_query(q.id, "UPI ID confirmed")
            bot.send_message(q.message.chat.id, "Now upload the new QR code as an image.")
        else:
            clear_flow(ADMIN_ID, "new_upi")
            _admin_set_mode("idle")
            bot.answer_callback_query(q.id, "Cancelled")
            bot.send_message(q.message.chat.id, "UPI/QR update cancelled.")
    elif data == "admin:get_file_id":
        _admin_set_mode("get_file_id")
        bot.answer_callback_query(q.id)
        bot.send_message(q.message.chat.id, "Upload the file or image. I will return its Telegram file_id.")
    elif data == "admin:export_received":
        paths = _temp_exports.pop(q.message.chat.id, [])
        for path in paths:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError:
                log.exception("Could not remove temporary export %s", path)
        bot.answer_callback_query(q.id, "Temporary export removed")
        bot.edit_message_text("Thank you. Temporary export files generated by the bot have been deleted.", q.message.chat.id, q.message.message_id)
    elif data == "admin:db2_full":
        bot.answer_callback_query(q.id, "Preparing backup")
        _send_full_backup(q.message.chat.id)
    elif data == "admin:db2_tables":
        bot.answer_callback_query(q.id)
        _show_db2_tables(q.message.chat.id)
    elif data.startswith("admin:table:"):
        table = data.split(":", 2)[2]
        bot.answer_callback_query(q.id, "Preparing table export")
        _send_table_export(q.message.chat.id, table)
    elif data.startswith("admin:channel:"):
        key = data.rsplit(":", 1)[1]
        if key not in CHANNELS:
            bot.answer_callback_query(q.id, "Invalid channel", show_alert=True)
            return
        if not bot_can_manage_channel(key):
            bot.answer_callback_query(q.id, f"Bot lacks required admin permissions in Channel {key}.", show_alert=True)
            return
        k = types.InlineKeyboardMarkup()
        k.add(types.InlineKeyboardButton("Confirm switch", callback_data=f"admin:channel_confirm:{key}"),
              types.InlineKeyboardButton("Cancel", callback_data="admin:cancel"))
        bot.answer_callback_query(q.id)
        bot.send_message(q.message.chat.id, f"Confirm Channel {key} as the active destination for new verified subscriptions? Existing records will not change.", reply_markup=k)
    elif data.startswith("admin:channel_confirm:"):
        key = data.rsplit(":", 1)[1]
        if key in CHANNELS and bot_can_manage_channel(key):
            set_setting("active_channel", key)
            bot.answer_callback_query(q.id, f"Channel {key} is now active.")
            bot.send_message(q.message.chat.id, f"Channel {key} is now the active destination. Existing subscription records remain unchanged.")
        else:
            bot.answer_callback_query(q.id, "Channel validation failed.", show_alert=True)
    else:
        bot.answer_callback_query(q.id)


@bot.callback_query_handler(func=lambda q: bool(q.data) and q.data.startswith("admin:"))
def admin_callback(q):
    _admin_callback(q)


@bot.callback_query_handler(func=lambda q: bool(q.data) and q.data.startswith("upi_confirm:"))
def upi_confirm_callback(q):
    _admin_callback(q)


@bot.message_handler(content_types=["text"], func=lambda m: m.chat.type == "private" and is_admin(m.from_user.id) and bool(m.text))
def admin_text_handler(message):
    _admin_text(message)


@bot.message_handler(content_types=["document"])
def admin_document_handler(message):
    if not is_admin(message.from_user.id):
        reject_customer_media(message)
        return
    mode = get_setting("admin_mode", "idle")
    if mode == "bank":
        name = (message.document.file_name or "").strip()
        try:
            if not name:
                raise ValueError("Telegram did not provide the file name. Please upload the statement as a document with its .pdf, .xlsx, .xls or .csv extension.")
            file_info = bot.get_file(message.document.file_id)
            data = bot.download_file(file_info.file_path)
            if not data:
                raise ValueError("Telegram returned an empty file. Please upload the statement again.")
            log.info("Admin bank statement received: name=%s bytes=%s mime=%s", name, len(data), message.document.mime_type)
            detected, inserted = import_statement_bytes(name, data)
            bot.reply_to(message, f"Statement processed. Rows detected: {detected}. New UTR records added: {inserted}. Pending UTRs rechecked automatically.")
        except Exception as exc:
            log.exception("Bank statement import failed for uploaded file %r", name)
            bot.reply_to(message, f"Statement import failed: {exc}")
    elif mode == "get_file_id":
        bot.reply_to(message, f"File ID:\n<code>{message.document.file_id}</code>")
        _admin_set_mode("idle")
    else:
        bot.reply_to(message, "Choose the relevant admin operation first.")


@bot.message_handler(content_types=["video", "audio", "voice", "animation", "sticker", "video_note"],
                       func=lambda m: m.chat.type == "private" and is_admin(m.from_user.id))
def admin_other_media_handler(message):
    """Return Telegram file IDs for non-photo media in the Get File ID operation."""
    mode = get_setting("admin_mode", "idle")
    if mode == "get_file_id":
        media = getattr(message, message.content_type, None)
        file_id = getattr(media, "file_id", None)
        if file_id:
            bot.reply_to(message, f"Telegram File ID:\n<code>{file_id}</code>")
            _admin_set_mode("idle")
            return
    bot.reply_to(message, "Select Get File ID first, or upload a QR image in the QR update step.")


@bot.message_handler(content_types=["photo"])
def admin_photo_handler(message):
    if not is_admin(message.from_user.id):
        reject_customer_media(message)
        return
    mode = get_setting("admin_mode", "idle")
    if mode == "qr":
        new_upi = get_flow(ADMIN_ID, "new_upi")
        if new_upi is None:
            bot.reply_to(message, "UPI ID confirmation is missing. Restart the UPI/QR update.")
            return
        file_id = message.photo[-1].file_id
        # Both values are committed together in one DB2 transaction.
        with db2_conn() as (_, c):
            c.execute("""INSERT INTO settings(key,value) VALUES('payment_upi_id',%s)
                         ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()""", (new_upi,))
            c.execute("""INSERT INTO settings(key,value) VALUES('payment_qr_file_id',%s)
                         ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()""", (file_id,))
        with _cache_lock:
            _settings_cache.pop("payment_upi_id", None)
            _settings_cache.pop("payment_qr_file_id", None)
        clear_flow(ADMIN_ID, "new_upi")
        _admin_set_mode("idle")
        bot.reply_to(message, "UPI ID and QR code have been updated. Future payment screens will use the new details; existing screens remain unchanged.")
    elif mode == "get_file_id":
        bot.reply_to(message, f"Image File ID:\n<code>{message.photo[-1].file_id}</code>")
        _admin_set_mode("idle")
    else:
        bot.reply_to(message, "Choose Upload Bank Statements or Check and Update UPI & QR Code first.")

# ---------------------------------------------------------------------------
# DB2 backup/export
# ---------------------------------------------------------------------------
def list_db2_tables() -> list[str]:
    """Return all user tables in the active DB2 schema, including legacy tables."""
    with db2_conn() as (_, c):
        c.execute("""SELECT tablename FROM pg_tables
                     WHERE schemaname=current_schema() ORDER BY tablename""")
        return [r["tablename"] for r in c.fetchall()]


def _table_schema_sql(cur, table: str) -> str:
    cur.execute("""SELECT column_name,data_type,udt_name,is_nullable,column_default,character_maximum_length,
                         numeric_precision,numeric_scale,is_identity
                  FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=%s
                  ORDER BY ordinal_position""", (table,))
    cols = cur.fetchall()
    if not cols:
        raise ValueError("Unknown table")
    defs = []
    for col in cols:
        typ = col["data_type"]
        if typ == "character varying":
            typ = f"VARCHAR({col['character_maximum_length']})" if col["character_maximum_length"] else "TEXT"
        elif typ == "numeric" and col["numeric_precision"]:
            typ = f"NUMERIC({col['numeric_precision']},{col['numeric_scale'] or 0})"
        elif typ == "USER-DEFINED":
            typ = col["udt_name"]
        elif typ == "ARRAY":
            typ = col["udt_name"].lstrip("_") + "[]"
        else:
            typ = col["udt_name"] if col["udt_name"] not in ("int8", "int4", "int2", "bool", "date", "text", "timestamptz") else {
                "int8":"BIGINT", "int4":"INTEGER", "int2":"SMALLINT", "bool":"BOOLEAN", "timestamptz":"TIMESTAMPTZ"}.get(col["udt_name"], typ.upper())
        part = f'"{col["column_name"]}" {typ}'
        if col["is_identity"] == "YES":
            part += " GENERATED ALWAYS AS IDENTITY"
        elif col["column_default"]:
            part += f" DEFAULT {col['column_default']}"
        if col["is_nullable"] == "NO":
            part += " NOT NULL"
        defs.append(part)
    cur.execute("""SELECT conname,pg_get_constraintdef(oid) AS definition FROM pg_constraint
                 WHERE conrelid=%s::regclass ORDER BY contype,conname""", (table,))
    constraints = [f'CONSTRAINT "{r["conname"]}" {r["definition"]}' for r in cur.fetchall()]
    return f'CREATE TABLE "{table}" (\n  ' + ",\n  ".join(defs + constraints) + "\n);\n"


def _sql_literal(value):
    if value is None: return "NULL"
    if isinstance(value, bool): return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, Decimal)): return str(value)
    if isinstance(value, (date, datetime)): return "'" + value.isoformat().replace("'", "''") + "'"
    return "'" + str(value).replace("'", "''") + "'"


def _send_export_path(chat_id: int, path: str, filename: str, caption: str):
    """Send a generated file and retain its temporary path until admin confirms receipt."""
    try:
        with open(path, "rb") as stream:
            bot.send_document(chat_id, stream, visible_file_name=filename, caption=caption)
        paths = _temp_exports.setdefault(chat_id, [])
        paths.append(path)
        while len(paths) > 5:
            stale = paths.pop(0)
            try:
                os.unlink(stale)
            except OSError:
                log.exception("Could not remove stale temporary export %s", stale)
        k = types.InlineKeyboardMarkup()
        k.add(types.InlineKeyboardButton("YES", callback_data="admin:export_received"))
        bot.send_message(chat_id, "Have you received the file?", reply_markup=k)
    except Exception:
        try:
            os.unlink(path)
        except OSError:
            pass
        raise


def _send_export_file(chat_id: int, filename: str, data: bytes, caption: str):
    handle = tempfile.NamedTemporaryFile(prefix="bot_export_", suffix=Path(filename).suffix, delete=False)
    path = handle.name
    try:
        handle.write(data)
        handle.close()
        _send_export_path(chat_id, path, filename, caption)
    except Exception:
        try:
            os.unlink(path)
        except OSError:
            pass
        raise


def _show_db2_tables(chat_id):
    k = types.InlineKeyboardMarkup(row_width=1)
    tables = list_db2_tables()
    for table in tables:
        k.add(types.InlineKeyboardButton(table, callback_data=f"admin:table:{table}"))
    if not tables:
        bot.send_message(chat_id, "No DB2 tables were found.")
        return
    bot.send_message(chat_id, "Select a DB2 table to export:", reply_markup=k)


def _send_full_backup(chat_id):
    """Use PostgreSQL's native pg_dump so schema, constraints, indexes and data are preserved."""
    handle = tempfile.NamedTemporaryFile(prefix="bot_db2_backup_", suffix=".sql", delete=False)
    path = handle.name
    try:
        with handle:
            result = subprocess.run(
                ["pg_dump", "--dbname", DB2_URL, "--format=plain", "--no-owner", "--no-acl", "--schema=public"],
                stdout=handle, stderr=subprocess.PIPE, check=False, timeout=900,
            )
        if result.returncode != 0:
            detail = result.stderr.decode("utf-8", errors="replace")[-1500:]
            raise RuntimeError(f"pg_dump failed: {detail}")
        _send_export_path(chat_id, path, "db2_complete_backup.sql", "Complete DB2 PostgreSQL backup")
    except Exception:
        try:
            os.unlink(path)
        except OSError:
            pass
        log.exception("DB2 backup failed")
        bot.send_message(chat_id, "Could not generate the DB2 backup. Please check Render logs.")


def _send_table_export(chat_id, table):
    if table not in list_db2_tables():
        bot.send_message(chat_id, "Unknown table.")
        return
    handle = tempfile.NamedTemporaryFile(prefix="bot_table_export_", suffix=".csv", mode="w", encoding="utf-8-sig", newline="", delete=False)
    path = handle.name
    try:
        with handle:
            with db2_conn() as (conn, c):
                schema = _table_schema_sql(c, table)
                c.execute("SELECT column_name FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=%s ORDER BY ordinal_position", (table,))
                columns = [r["column_name"] for r in c.fetchall()]
                writer = csv.writer(handle)
                writer.writerow(["# TABLE STRUCTURE"])
                writer.writerow([schema.strip()])
                writer.writerow([])
                writer.writerow(columns)
                stream_cursor = conn.cursor(name="db2_table_export", cursor_factory=RealDictCursor)
                stream_cursor.itersize = 1000
                stream_cursor.execute(sql.SQL("SELECT * FROM {} ORDER BY 1").format(sql.Identifier(table)))
                for row in stream_cursor:
                    writer.writerow([row[col] for col in columns])
                stream_cursor.close()
        _send_export_path(chat_id, path, f"{table}.csv", f"DB2 table export: {table}")
    except Exception:
        try:
            os.unlink(path)
        except OSError:
            pass
        log.exception("Table export failed: %s", table)
        bot.send_message(chat_id, "Could not export that table.")



# ---------------------------------------------------------------------------
# Expiry jobs and maintenance
# ---------------------------------------------------------------------------
def process_expiry_jobs(limit=50):
    with db2_conn() as (_,c):
        c.execute("""SELECT j.sn AS job_sn,j.subscription_sn,s.telegram_id,s.channel_id,s.utr_reference
                     FROM expiry_jobs j JOIN user_subscriptions s ON s.sn=j.subscription_sn
                     WHERE j.next_attempt<=NOW() ORDER BY j.sn LIMIT %s FOR UPDATE OF j SKIP LOCKED""",(limit,))
        jobs=c.fetchall()
        for job in jobs:
            c.execute("SELECT channel_id FROM subscription_channel_access WHERE subscription_sn=%s",(job["subscription_sn"],))
            channels=[r["channel_id"] for r in c.fetchall()]
            if not channels and job["channel_id"] in CHANNELS: channels=[job["channel_id"]]
            errors=[]
            for channel_key in channels:
                c.execute("""SELECT 1 FROM subscription_channel_access a
                             JOIN user_subscriptions s ON s.sn=a.subscription_sn
                             WHERE a.telegram_id=%s AND a.channel_id=%s AND s.utr_status='active'
                               AND s.expiry_date>=%s AND a.expiry_date>=%s AND s.sn<>%s LIMIT 1""",
                          (job["telegram_id"],channel_key,local_today(),local_today(),job["subscription_sn"]))
                another=c.fetchone() is not None
                if not another:
                    try:
                        bot.ban_chat_member(CHANNELS[channel_key],job["telegram_id"])
                        bot.unban_chat_member(CHANNELS[channel_key],job["telegram_id"],only_if_banned=True)
                    except Exception as exc: errors.append(f"Channel {channel_key}: {exc}")
            if errors:
                c.execute("UPDATE expiry_jobs SET status='retry',attempts=attempts+1,last_error=%s,next_attempt=NOW()+INTERVAL '5 minutes' WHERE sn=%s",("; ".join(errors)[:1000],job["job_sn"]))
            else:
                c.execute("DELETE FROM expiry_jobs WHERE sn=%s",(job["job_sn"],))
                c.execute("SELECT 1 FROM user_subscriptions WHERE telegram_id=%s AND utr_status='active' AND expiry_date>=%s LIMIT 1",(job["telegram_id"],local_today()))
                if not c.fetchone():
                    try: bot.send_message(job["telegram_id"],"Your subscription has expired and channel access has been removed. You can use /start to renew.")
                    except Exception: log.exception("Expiry notice could not be delivered to %s",job["telegram_id"])


def maintenance_loop():
    while True:
        try:
            # Keep only today's slot counter, as specified in the project workflow.
            with db2_conn() as (_, c):
                c.execute("DELETE FROM slot_phase_count WHERE slot_date < %s", (local_today(),))
            daily_stop_active()
            process_pending_batch(UTR_BATCH_SIZE)
            deliver_activation_jobs()
            with db2_conn() as (_, c):
                c.execute("DELETE FROM user_subscriptions WHERE utr_status='pending' AND row_created_on < %s",(local_today()-timedelta(days=PENDING_UTR_DAYS),))
                c.execute("DELETE FROM daily_utr_uploads WHERE usage_date < %s",(local_today()-timedelta(days=7),))
                c.execute("""SELECT sn FROM user_subscriptions WHERE utr_status='active' AND expiry_date < %s""", (local_today(),))
                expired = [r["sn"] for r in c.fetchall()]
                if expired:
                    c.execute("UPDATE user_subscriptions SET utr_status='expired' WHERE sn = ANY(%s)", (expired,))
                    execute_values(c, "INSERT INTO expiry_jobs(subscription_sn) VALUES %s ON CONFLICT(subscription_sn) DO NOTHING", [(x,) for x in expired])
            process_expiry_jobs()
            with db1_conn() as (_, c):
                c.execute("DELETE FROM bank_transactions WHERE tran_date < %s", (local_today() - timedelta(days=BANK_RETENTION_DAYS),))
            # Expire short-lived RAM cooldowns. UTR duplicate checks always use DB2.
            now_mono = time.monotonic()
            with _cache_lock:
                for uid, until in list(_spam_mutes.items()):
                    if until <= now_mono: _spam_mutes.pop(uid, None)
                for key, stamp in list(_user_cooldowns.items()):
                    if now_mono - stamp > 120: _user_cooldowns.pop(key, None)
        except Exception:
            log.exception("Maintenance cycle failed")
        time.sleep(CHECK_SECONDS)

# ---------------------------------------------------------------------------
# Health check and startup
# ---------------------------------------------------------------------------
@app.get("/")
def root():
    return jsonify({"status": "ok", "service": "telegram-subscription-bot", "channels": 2}), 200


@app.get("/health")
def health():
    # Intentionally no DB query; Render health checks must remain lightweight.
    return jsonify({"status": "healthy"}), 200


def run_http():
    app.run(host="0.0.0.0", port=PORT, use_reloader=False, threaded=True)


def main():
    init_db()
    log.info("Neon DB1/DB2 ready; active channel=%s; handler threads=%s", current_channel_key(), HANDLER_THREADS)
    threading.Thread(target=run_http, name="health-server", daemon=True).start()
    threading.Thread(target=maintenance_loop, name="maintenance-worker", daemon=True).start()
    try:
        bot.remove_webhook()
    except Exception:
        log.exception("Webhook cleanup failed")
    bot.infinity_polling(timeout=30, long_polling_timeout=30, skip_pending=True,
                          allowed_updates=["message", "callback_query"])


if __name__ == "__main__":
    main()
