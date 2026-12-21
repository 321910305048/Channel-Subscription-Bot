from contextlib import contextmanager
import os
import time
import sqlite3
import threading
import logging
import csv
import io

from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import telebot
from telebot import types
from flask import Flask, jsonify

# -------------------- CONFIGURATION --------------------
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_ID_RAW = os.getenv("ADMIN_ID", "").strip()
CONTACT_USERNAME = os.getenv("CONTACT_USERNAME", "").strip().lstrip("@")
UPI_ID = os.getenv("UPI_ID", "").strip()
UPI_NAME = os.getenv("UPI_NAME", "Subscription").strip()
CHANNEL_IDS_RAW = os.getenv("CHANNEL_IDS", "").strip()
# Format: 7:49,30:99,90:249,365:799  (days:price)
PLANS_RAW = os.getenv("PLANS", "7:49,30:99,90:249,365:799").strip()
CURRENCY = os.getenv("CURRENCY", "INR").strip().upper()
DATABASE_PATH = os.getenv("DATABASE_PATH", "bot.db").strip()
PORT = int(os.getenv("PORT", "10000"))
CHECK_INTERVAL_SECONDS = int(os.getenv("CHECK_INTERVAL_SECONDS", "60"))

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable is missing.")
if not ADMIN_ID_RAW:
    raise RuntimeError("ADMIN_ID environment variable is missing.")
if not UPI_ID:
    raise RuntimeError("UPI_ID environment variable is missing.")
if not CHANNEL_IDS_RAW:
    raise RuntimeError("CHANNEL_IDS environment variable is missing.")

try:
    ADMIN_ID = int(ADMIN_ID_RAW)
except ValueError as exc:
    raise RuntimeError("ADMIN_ID must be your numeric Telegram user ID.") from exc

def parse_channel_ids(raw):
    result = []
    for item in raw.split(","):
        item = item.strip()
        if item:
            result.append(int(item))
    if not result:
        raise RuntimeError("Add at least one channel ID to CHANNEL_IDS.")
    return result

def parse_plans(raw):
    plans = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            days_text, price_text = item.split(":", 1)
            days, price = int(days_text.strip()), float(price_text.strip())
            if days <= 0 or price <= 0:
                raise ValueError
            plans[days] = price
        except ValueError as exc:
            raise RuntimeError(
                "Invalid PLANS format. Use days:price, for example 7:49,30:99."
            ) from exc
    if not plans:
        raise RuntimeError("At least one plan is required.")
    return dict(sorted(plans.items()))

CHANNEL_IDS = parse_channel_ids(CHANNEL_IDS_RAW)
PLANS = parse_plans(PLANS_RAW)

# -------------------- LOGGING / APP --------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
log = logging.getLogger("subscription-bot")
bot = telebot.TeleBot(BOT_TOKEN, parse_mode="HTML", threaded=True)
app = Flask(__name__)

# -------------------- DATABASE --------------------
@contextmanager
def db_connect():
    os.makedirs(os.path.dirname(DATABASE_PATH) or ".", exist_ok=True)

    conn = sqlite3.connect(DATABASE_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")

    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def init_db():
    with db_connect() as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            last_name TEXT,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            plan_days INTEGER NOT NULL,
            amount REAL NOT NULL,
            status TEXT NOT NULL DEFAULT 'awaiting_screenshot',
            screenshot_file_id TEXT,
            created_at TEXT NOT NULL,
            reviewed_at TEXT,
            reviewed_by INTEGER,
            admin_message_id INTEGER,
            FOREIGN KEY(user_id) REFERENCES users(user_id)
        );

        CREATE TABLE IF NOT EXISTS subscriptions (
            user_id INTEGER PRIMARY KEY,
            expires_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(user_id) REFERENCES users(user_id)
        );
        CREATE TABLE IF NOT EXISTS expiry_actions (
            user_id INTEGER PRIMARY KEY,
            processed_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS expiry_actions (
            user_id INTEGER PRIMARY KEY,
            processed_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_payments_status ON payments(status);
        CREATE INDEX IF NOT EXISTS idx_subscriptions_expiry ON subscriptions(expires_at);
        """)
        conn.commit()

def now_utc():
    return datetime.now(timezone.utc)

def iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")

def parse_dt(value):
    return datetime.fromisoformat(value).astimezone(timezone.utc)

def save_user(user):
    stamp = iso(now_utc())
    with db_connect() as conn:
        conn.execute("""
            INSERT INTO users(user_id, username, first_name, last_name, first_seen, last_seen)
            VALUES(?, ?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username=excluded.username,
                first_name=excluded.first_name,
                last_name=excluded.last_name,
                last_seen=excluded.last_seen
        """, (
            user.id, user.username, user.first_name, user.last_name, stamp, stamp
        ))
        conn.commit()

def get_user(user_id):
    with db_connect() as conn:
        return conn.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()

def get_subscription(user_id):
    with db_connect() as conn:
        return conn.execute(
            "SELECT * FROM subscriptions WHERE user_id=?", (user_id,)
        ).fetchone()

def get_pending_payment(user_id):
    with db_connect() as conn:
        return conn.execute("""
            SELECT * FROM payments
            WHERE user_id=? AND status IN ('awaiting_screenshot', 'pending_review')
            ORDER BY id DESC LIMIT 1
        """, (user_id,)).fetchone()

# -------------------- HELPERS --------------------
def is_admin(user_id):
    return int(user_id) == ADMIN_ID

def money(value):
    if float(value).is_integer():
        return f"{int(value)} {CURRENCY}"
    return f"{value:.2f} {CURRENCY}"

def plan_keyboard():
    markup = types.InlineKeyboardMarkup(row_width=2)
    buttons = [
        types.InlineKeyboardButton(
            f"{days} days — {money(price)}",
            callback_data=f"plan:{days}"
        )
        for days, price in PLANS.items()
    ]
    markup.add(*buttons)
    return markup

def payment_text(days, amount):
    upi_link = (
        "upi://pay?pa=" + quote(UPI_ID)
        + "&pn=" + quote(UPI_NAME)
        + "&am=" + quote(f"{amount:.2f}")
        + "&cu=" + quote(CURRENCY)
        + "&tn=" + quote(f"Telegram subscription {days} days")
    )
    return (
        f"<b>Subscription: {days} days</b>\n"
        f"Amount: <b>{money(amount)}</b>\n\n"
        f"UPI ID: <code>{UPI_ID}</code>\n"
        f"<a href=\"{upi_link}\">Open UPI payment app</a>\n\n"
        "After completing the payment, send the payment screenshot here.\n"
        "Your subscription will be activated only after admin verification."
    )

def contact_text():
    if CONTACT_USERNAME:
        return f"\n\nSupport: @{CONTACT_USERNAME}"
    return ""

def safe_send(chat_id, text, **kwargs):
    try:
        return bot.send_message(chat_id, text, **kwargs)
    except Exception:
        log.exception("Could not send message to %s", chat_id)
        return None

def create_payment(user_id, days, amount):
    with db_connect() as conn:
        cur = conn.execute("""
            INSERT INTO payments(user_id, plan_days, amount, status, created_at)
            VALUES(?, ?, ?, 'awaiting_screenshot', ?)
        """, (user_id, days, amount, iso(now_utc())))
        conn.commit()
        return cur.lastrowid

def set_payment_screenshot(payment_id, file_id):
    with db_connect() as conn:
        conn.execute("""
            UPDATE payments SET screenshot_file_id=?, status='pending_review'
            WHERE id=? AND status='awaiting_screenshot'
        """, (file_id, payment_id))
        conn.commit()

def set_admin_message(payment_id, message_id):
    with db_connect() as conn:
        conn.execute(
            "UPDATE payments SET admin_message_id=? WHERE id=?",
            (message_id, payment_id)
        )
        conn.commit()

def get_payment(payment_id):
    with db_connect() as conn:
        return conn.execute("SELECT * FROM payments WHERE id=?", (payment_id,)).fetchone()

def set_payment_status(payment_id, status, reviewer=None):
    with db_connect() as conn:
        conn.execute("""
            UPDATE payments SET status=?, reviewed_at=?, reviewed_by=?
            WHERE id=? AND status='pending_review'
        """, (status, iso(now_utc()), reviewer, payment_id))
        conn.commit()

def activate_subscription(user_id, days):
    current = get_subscription(user_id)
    now = now_utc()
    if current:
        old_expiry = parse_dt(current["expires_at"])
        start = old_expiry if old_expiry > now else now
    else:
        start = now
    new_expiry = start + timedelta(days=days)
    with db_connect() as conn:
        conn.execute("""
            INSERT INTO subscriptions(user_id, expires_at, updated_at)
            VALUES(?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                expires_at=excluded.expires_at,
                updated_at=excluded.updated_at
        """, (user_id, iso(new_expiry), iso(now)))
        # A renewed subscription must be eligible for a future expiry action.
        conn.execute("DELETE FROM expiry_actions WHERE user_id=?", (user_id,))
        conn.commit()
    return new_expiry
    conn.execute(
    "DELETE FROM expiry_actions WHERE user_id=?",
    (user_id,)
)

def make_invite_links():
    links = []
    expire_unix = int((now_utc() + timedelta(hours=24)).timestamp())
    for channel_id in CHANNEL_IDS:
        invite = bot.create_chat_invite_link(
            chat_id=channel_id,
            member_limit=1,
            expire_date=expire_unix,
            name="Paid subscription invite"
        )
        links.append((channel_id, invite.invite_link))
    return links

def remove_from_channels(user_id):
    errors = []
    for channel_id in CHANNEL_IDS:
        try:
            # Ban then immediately unban: this removes the member while
            # allowing them to join again later with a new valid invite.
            bot.ban_chat_member(channel_id, user_id)
            bot.unban_chat_member(channel_id, user_id, only_if_banned=True)
        except Exception as exc:
            errors.append(f"{channel_id}: {exc}")
            log.exception("Could not remove user %s from channel %s", user_id, channel_id)
    return errors

# -------------------- USER COMMANDS --------------------
@bot.message_handler(commands=["start"])
def start(message):
    save_user(message.from_user)
    text = (
        f"Welcome, <b>{message.from_user.first_name or 'there'}</b>!\n\n"
        "Choose a subscription plan to continue.\n"
        "If you have already paid, select your plan and upload the payment screenshot."
        + contact_text()
    )
    bot.send_message(message.chat.id, text, reply_markup=plan_keyboard())

@bot.message_handler(commands=["help"])
def help_command(message):
    save_user(message.from_user)
    bot.reply_to(
        message,
        "Use /start to view subscription plans.\n"
        "Use /status to check your subscription.\n"
        "Use /renew to purchase another subscription."
        + contact_text()
    )

@bot.message_handler(commands=["renew"])
def renew(message):
    save_user(message.from_user)
    bot.send_message(
        message.chat.id,
        "Choose the plan you want to purchase:",
        reply_markup=plan_keyboard()
    )

@bot.message_handler(commands=["status"])
def status(message):
    save_user(message.from_user)
    sub = get_subscription(message.from_user.id)
    if not sub:
        bot.reply_to(message, "You do not have an active subscription. Use /start to subscribe.")
        return
    expiry = parse_dt(sub["expires_at"])
    if expiry <= now_utc():
        bot.reply_to(message, "Your subscription has expired. Use /renew to renew it.")
    else:
        bot.reply_to(
            message,
            f"Your subscription is active until:\n<b>{expiry.strftime('%d %b %Y, %I:%M %p UTC')}</b>"
        )

@bot.callback_query_handler(func=lambda call: call.data.startswith("plan:"))
def choose_plan(call):
    save_user(call.from_user)
    try:
        days = int(call.data.split(":", 1)[1])
    except ValueError:
        bot.answer_callback_query(call.id, "Invalid plan.")
        return
    if days not in PLANS:
        bot.answer_callback_query(call.id, "This plan is no longer available.")
        return

    amount = PLANS[days]
    pending = get_pending_payment(call.from_user.id)
    if pending:
        bot.answer_callback_query(call.id, "You already have a payment request in progress.")
        bot.send_message(
            call.message.chat.id,
            "Please send the payment screenshot for your current request first. "
            "If you selected the wrong plan, contact admin."
        )
        return

    payment_id = create_payment(call.from_user.id, days, amount)
    bot.answer_callback_query(call.id, "Plan selected.")
    bot.send_message(
        call.message.chat.id,
        f"Your payment reference is <code>#{payment_id}</code>.\n\n"
        + payment_text(days, amount)
    )

@bot.message_handler(content_types=["photo"])
def receive_screenshot(message):
    save_user(message.from_user)
    pending = get_pending_payment(message.from_user.id)
    if not pending:
        bot.reply_to(
            message,
            "I couldn't find a pending plan for you. Please use /start and select a plan first."
        )
        return

    file_id = message.photo[-1].file_id
    set_payment_screenshot(pending["id"], file_id)

    user = message.from_user
    username = f"@{user.username}" if user.username else "(no username)"
    caption = (
        f"<b>Payment screenshot received</b>\n"
        f"Reference: <code>#{pending['id']}</code>\n"
        f"User ID: <code>{user.id}</code>\n"
        f"Username: {username}\n"
        f"Plan: {pending['plan_days']} days\n"
        f"Amount: {money(pending['amount'])}"
    )
    markup = types.InlineKeyboardMarkup()
    markup.row(
        types.InlineKeyboardButton("Approve", callback_data=f"approve:{pending['id']}"),
        types.InlineKeyboardButton("Reject", callback_data=f"reject:{pending['id']}")
    )
    try:
        sent = bot.send_photo(
            ADMIN_ID, file_id, caption=caption, reply_markup=markup
        )
        set_admin_message(pending["id"], sent.message_id)
        bot.reply_to(
            message,
            "Your screenshot has been sent to the admin for verification. "
            "You will receive a message after it is reviewed."
        )
    except Exception:
        log.exception("Could not forward payment screenshot to admin.")
        bot.reply_to(
            message,
            "Your screenshot was saved, but I couldn't notify the admin. "
            "Please contact support and share your payment reference."
        )

@bot.message_handler(content_types=["document"])
def document_not_supported(message):
    bot.reply_to(message, "Please send the payment screenshot as a photo, not as a document.")

# -------------------- ADMIN ACTIONS --------------------
@bot.callback_query_handler(func=lambda call: call.data.startswith(("approve:", "reject:")))
def review_payment(call):
    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "You are not authorized.", show_alert=True)
        return

    action, payment_id_text = call.data.split(":", 1)
    try:
        payment_id = int(payment_id_text)
    except ValueError:
        bot.answer_callback_query(call.id, "Invalid payment reference.", show_alert=True)
        return

    payment = get_payment(payment_id)
    if not payment or payment["status"] != "pending_review":
        bot.answer_callback_query(call.id, "This request was already reviewed or is unavailable.", show_alert=True)
        return

    if action == "reject":
        set_payment_status(payment_id, "rejected", ADMIN_ID)
        safe_send(payment["user_id"], f"Your payment request #{payment_id} was rejected. Please contact support if you believe this is an error.{contact_text()}")
        bot.answer_callback_query(call.id, "Payment rejected.")
        try:
            bot.edit_message_caption(
                (call.message.caption or "") + "\n\n<b>Status: REJECTED</b>",
                call.message.chat.id, call.message.message_id
            )
        except Exception:
            pass
        return

    # Create the invite link before marking the payment approved. If Telegram
    # rejects link creation (permissions/channel ID), admin can fix it and retry.
    try:
        invite_links = make_invite_links()
    except Exception as exc:
        log.exception("Invite link creation failed.")
        bot.answer_callback_query(
            call.id,
            "Could not create invite link. Check bot channel admin permissions and try again.",
            show_alert=True
        )
        safe_send(ADMIN_ID, f"Invite creation failed for payment #{payment_id}: {exc}")
        return

    expiry = activate_subscription(payment["user_id"], payment["plan_days"])
    set_payment_status(payment_id, "approved", ADMIN_ID)

    link_text = "\n".join(
        f"Channel {index}: {link}" for index, (_, link) in enumerate(invite_links, start=1)
    )
    user_text = (
        f"Your payment has been <b>approved</b>!\n\n"
        f"Plan: {payment['plan_days']} days\n"
        f"Subscription expiry: <b>{expiry.strftime('%d %b %Y, %I:%M %p UTC')}</b>\n\n"
        f"Join using your personal invite link(s) below. Each link can be used once "
        f"and expires in 24 hours:\n\n{link_text}\n\n"
        "Keep this bot for renewal and subscription status."
    )
    sent = safe_send(payment["user_id"], user_text, disable_web_page_preview=True)
    bot.answer_callback_query(call.id, "Payment approved.")
    try:
        bot.edit_message_caption(
            (call.message.caption or "") + "\n\n<b>Status: APPROVED</b>",
            call.message.chat.id, call.message.message_id
        )
    except Exception:
        pass
    if not sent:
        safe_send(ADMIN_ID, f"Payment #{payment_id} approved, but I could not message user {payment['user_id']}.")

@bot.message_handler(commands=["admin"])
def admin_help(message):
    if not is_admin(message.from_user.id):
        return
    bot.reply_to(
        message,
        "<b>Admin commands</b>\n"
        "/pending - show pending payment requests\n"
        "/stats - user and subscription counts\n"
        "/exportusers - download saved Telegram user IDs\n"
        "/find USER_ID - view a user's record"
    )

@bot.message_handler(commands=["pending"])
def pending_list(message):
    if not is_admin(message.from_user.id):
        return
    with db_connect() as conn:
        rows = conn.execute("""
            SELECT id, user_id, plan_days, amount, created_at
            FROM payments WHERE status='pending_review'
            ORDER BY id DESC LIMIT 30
        """).fetchall()
    if not rows:
        bot.reply_to(message, "There are no payment requests waiting for review.")
        return
    lines = ["<b>Pending payment requests</b>"]
    for row in rows:
        lines.append(
            f"#{row['id']} | User <code>{row['user_id']}</code> | "
            f"{row['plan_days']} days | {money(row['amount'])}"
        )
    bot.reply_to(message, "\n".join(lines))

@bot.message_handler(commands=["stats"])
def stats(message):
    if not is_admin(message.from_user.id):
        return
    with db_connect() as conn:
        users = conn.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
        pending = conn.execute("SELECT COUNT(*) n FROM payments WHERE status='pending_review'").fetchone()["n"]
        approved = conn.execute("SELECT COUNT(*) n FROM payments WHERE status='approved'").fetchone()["n"]
        active = conn.execute(
            "SELECT COUNT(*) n FROM subscriptions WHERE expires_at > ?",
            (iso(now_utc()),)
        ).fetchone()["n"]
    bot.reply_to(
        message,
        f"<b>Bot statistics</b>\nUsers saved: {users}\nActive subscriptions: {active}\n"
        f"Pending payments: {pending}\nApproved payments: {approved}"
    )

@bot.message_handler(commands=["exportusers"])
def export_users(message):
    if not is_admin(message.from_user.id):
        return
    with db_connect() as conn:
        rows = conn.execute("""
            SELECT user_id, username, first_name, last_name, first_seen, last_seen
            FROM users ORDER BY first_seen
        """).fetchall()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["user_id", "username", "first_name", "last_name", "first_seen", "last_seen"])
    for row in rows:
        writer.writerow(list(row))
    data = io.BytesIO(output.getvalue().encode("utf-8-sig"))
    data.name = "telegram_users.csv"
    bot.send_document(message.chat.id, data, caption=f"Saved users: {len(rows)}")

@bot.message_handler(commands=["find"])
def find_user(message):
    if not is_admin(message.from_user.id):
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) != 2 or not parts[1].isdigit():
        bot.reply_to(message, "Usage: /find USER_ID")
        return
    user_id = int(parts[1])
    user = get_user(user_id)
    sub = get_subscription(user_id)
    if not user:
        bot.reply_to(message, "User not found.")
        return
    expiry = parse_dt(sub["expires_at"]).strftime("%d %b %Y %H:%M UTC") if sub else "No subscription"
    bot.reply_to(
        message,
        f"User ID: <code>{user_id}</code>\nUsername: @{user['username'] or 'none'}\n"
        f"Name: {user['first_name'] or ''} {user['last_name'] or ''}\nExpiry: {expiry}"
    )

# -------------------- EXPIRY CHECKER --------------------
def expiry_loop():
    while True:
        try:
            now_text = iso(now_utc())
            with db_connect() as conn:
                expired = conn.execute("""
                    SELECT s.user_id, s.expires_at FROM subscriptions s
                    LEFT JOIN expiry_actions e ON e.user_id = s.user_id
                    WHERE s.expires_at <= ? AND e.user_id IS NULL
                """, (now_text,)).fetchall()

            for row in expired:
                user_id = row["user_id"]
                errors = remove_from_channels(user_id)
                # Keep the subscription record for history, but process expiry only once.
                if not errors:
                    with db_connect() as conn:
                        conn.execute("""
                            INSERT INTO expiry_actions(user_id, processed_at)
                            VALUES(?, ?)
                            ON CONFLICT(user_id) DO UPDATE SET processed_at=excluded.processed_at
                        """, (user_id, iso(now_utc())))
                        conn.commit()
                if not errors:
                    safe_send(
                        user_id,
                        "Your subscription has expired and your channel access has been removed. "
                        "Use /renew whenever you want to rejoin."
                    )
        except Exception:
            log.exception("Expiry checker failed.")
        time.sleep(max(30, CHECK_INTERVAL_SECONDS))

# -------------------- HEALTH CHECK / STARTUP --------------------
@app.get("/")
def health():
    return jsonify({
        "status": "ok",
        "service": "telegram-subscription-bot",
        "database": DATABASE_PATH,
        "channels_configured": len(CHANNEL_IDS)
    })

@app.get("/health")
def health_route():
    return jsonify({"status": "healthy"}), 200

def run_web():
    app.run(host="0.0.0.0", port=PORT, use_reloader=False)

def main():
    init_db()
    log.info("SQLite database ready at %s", DATABASE_PATH)
    log.info("Configured channels: %s", CHANNEL_IDS)

    threading.Thread(target=run_web, daemon=True).start()
    threading.Thread(target=expiry_loop, daemon=True).start()

    # Remove any stale webhook before starting long polling.
    try:
        bot.remove_webhook()
    except Exception:
        log.exception("Could not remove webhook; polling will still be attempted.")

    log.info("Bot polling started.")
    bot.infinity_polling(
        timeout=30,
        long_polling_timeout=30,
        skip_pending=True,
        allowed_updates=["message", "callback_query"]
    )

if __name__ == "__main__":
    main()
