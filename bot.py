
import os
import re
import logging
from datetime import datetime, timedelta, timezone
from threading import Thread
from urllib.parse import quote

import telebot
from telebot.types import InlineKeyboardMarkup, InlineKeyboardButton
from pymongo import MongoClient, ASCENDING
from apscheduler.schedulers.background import BackgroundScheduler
from flask import Flask

# =====================================================
# LOGGING
# =====================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# =====================================================
# ENVIRONMENT VARIABLES
# =====================================================

BOT_TOKEN = os.getenv("BOT_TOKEN")
MONGO_URI = os.getenv("MONGO_URI")
ADMIN_ID = os.getenv("ADMIN_ID")
UPI_ID = os.getenv("UPI_ID")
CONTACT_USERNAME = os.getenv("CONTACT_USERNAME")

if not all([BOT_TOKEN, MONGO_URI, ADMIN_ID, UPI_ID, CONTACT_USERNAME]):
    raise ValueError("One or more environment variables are missing.")

ADMIN_ID = int(ADMIN_ID)
CONTACT_USERNAME = CONTACT_USERNAME.lstrip("@")

# =====================================================
# TELEGRAM AND MONGODB
# =====================================================

bot = telebot.TeleBot(BOT_TOKEN)

client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
client.admin.command("ping")

db = client["sub_management"]

channels_col = db["channels"]
users_col = db["users"]

# Prevent duplicate subscription records
users_col.create_index(
    [("user_id", ASCENDING), ("channel_id", ASCENDING)],
    unique=True
)

# =====================================================
# FLASK SERVER FOR RENDER
# =====================================================

app = Flask(__name__)


@app.route("/")
def home():
    return "Bot is running and healthy!", 200


@app.route("/health")
def health():
    return {"status": "healthy"}, 200


def run_web():
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, use_reloader=False)


def keep_alive():
    Thread(target=run_web, daemon=True).start()


# =====================================================
# HELPER FUNCTIONS
# =====================================================

def is_admin(user_id):
    return user_id == ADMIN_ID


def contact_button():
    return InlineKeyboardButton(
        "📞 Contact Admin",
        url=f"https://t.me/{CONTACT_USERNAME}"
    )


def duration_label(minutes):
    if minutes % 1440 == 0:
        days = minutes // 1440
        return f"{days} Day(s)"

    if minutes % 60 == 0:
        hours = minutes // 60
        return f"{hours} Hour(s)"

    return f"{minutes} Minute(s)"


def parse_plans(text):
    """
    Accepted formats:

    1440:99
    1440:99, 43200:199
    60:10, 1440:99, 43200:199
    """

    if not text:
        raise ValueError("No plan information received.")

    plans = {}

    entries = text.strip().split(",")

    for entry in entries:
        entry = entry.strip()

        if not entry:
            continue

        if entry.count(":") != 1:
            raise ValueError(
                f"Invalid entry: {entry}. Use Minutes:Price."
            )

        minutes_text, price_text = entry.split(":", 1)

        minutes_text = minutes_text.strip()
        price_text = price_text.strip()

        if not minutes_text.isdigit():
            raise ValueError(
                f"Invalid duration: {minutes_text}. Use minutes as a number."
            )

        minutes = int(minutes_text)

        if minutes <= 0 or minutes > 525600:
            raise ValueError(
                "Duration must be between 1 and 525600 minutes."
            )

        if not re.fullmatch(r"\d+(\.\d{1,2})?", price_text):
            raise ValueError(
                f"Invalid price: {price_text}. Example: 99 or 99.50."
            )

        if float(price_text) <= 0:
            raise ValueError("Price must be greater than zero.")

        plans[str(minutes)] = price_text

    if not plans:
        raise ValueError("Please enter at least one subscription plan.")

    return plans


def get_forwarded_channel(message):
    """
    Supports both old and new Telegram forwarding formats.
    """

    # Older Telegram Bot API format
    forwarded_chat = getattr(message, "forward_from_chat", None)

    if forwarded_chat:
        return forwarded_chat

    # Newer Telegram Bot API format
    forward_origin = getattr(message, "forward_origin", None)

    if forward_origin:
        forwarded_chat = getattr(forward_origin, "chat", None)

        if forwarded_chat:
            return forwarded_chat

    return None


def get_channel(channel_id):
    return channels_col.find_one({
        "channel_id": channel_id,
        "admin_id": ADMIN_ID
    })


# =====================================================
# START COMMAND
# =====================================================

@bot.message_handler(commands=["start"])
def start_handler(message):

    user_id = message.from_user.id
    parts = message.text.split(maxsplit=1)

    # User enters through channel deep link
    if len(parts) > 1:

        try:
            channel_id = int(parts[1])

            ch_data = channels_col.find_one({
                "channel_id": channel_id
            })

            if ch_data:

                markup = InlineKeyboardMarkup()

                for minutes, price in ch_data["plans"].items():

                    label = duration_label(int(minutes))

                    markup.add(
                        InlineKeyboardButton(
                            f"💳 {label} - ₹{price}",
                            callback_data=f"select_{channel_id}_{minutes}"
                        )
                    )

                markup.add(contact_button())

                bot.send_message(
                    message.chat.id,
                    f"Welcome!\n\n"
                    f"Channel: {ch_data['name']}\n\n"
                    "Please select your subscription plan:",
                    reply_markup=markup
                )

                return

        except Exception as e:
            logger.exception("Start link error: %s", e)

    # Admin greeting
    if is_admin(user_id):

        bot.send_message(
            message.chat.id,
            "✅ ADMIN PANEL ACTIVE\n\n"
            "/add - Add or edit a channel and its prices\n"
            "/channels - Manage existing channels"
        )

    else:

        bot.send_message(
            message.chat.id,
            "Welcome!\n\n"
            "To join a channel, please use the invitation link "
            "provided by the Admin."
        )


# =====================================================
# ADMIN: ADD CHANNEL
# =====================================================

@bot.message_handler(
    commands=["add"],
    func=lambda m: is_admin(m.from_user.id)
)
def add_channel_start(message):

    msg = bot.send_message(
        ADMIN_ID,
        "Please ensure the bot is an ADMIN in your channel.\n\n"
        "Now FORWARD any message from that channel here."
    )

    bot.register_next_step_handler(msg, get_plans)


@bot.callback_query_handler(func=lambda call: call.data == "add_new")
def cb_add_new(call):

    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "Unauthorized.")
        return

    bot.answer_callback_query(call.id)

    msg = bot.send_message(
        ADMIN_ID,
        "Forward any message from your channel here."
    )

    bot.register_next_step_handler(msg, get_plans)


def get_plans(message):

    if not is_admin(message.from_user.id):
        return

    channel = get_forwarded_channel(message)

    if not channel:

        bot.send_message(
            ADMIN_ID,
            "❌ Could not detect the channel.\n\n"
            "Please forward a message directly from your Telegram channel.\n"
            "Make sure forwarding is permitted.\n\n"
            "Use /add to try again."
        )

        return

    channel_id = channel.id
    channel_name = channel.title

    msg = bot.send_message(
        ADMIN_ID,
        f"✅ Channel detected!\n\n"
        f"Name: {channel_name}\n"
        f"ID: {channel_id}\n\n"
        "Now enter subscription plans in this format:\n\n"
        "Minutes:Price, Minutes:Price\n\n"
        "Example:\n"
        "1440:99, 43200:199\n\n"
        "This means:\n"
        "1440 minutes = 1 day\n"
        "43200 minutes = 30 days\n\n"
        "You can enter multiple plans separated by commas."
    )

    bot.register_next_step_handler(
        msg,
        finalize_channel,
        channel_id,
        channel_name
    )


def finalize_channel(message, channel_id, channel_name):

    if not is_admin(message.from_user.id):
        return

    try:

        plans_dict = parse_plans(message.text)

        # Verify that bot can access the channel
        chat = bot.get_chat(channel_id)

        if chat.type not in ("channel", "supergroup"):
            raise ValueError("The forwarded chat is not a channel.")

        member = bot.get_chat_member(channel_id, bot.get_me().id)

        if member.status not in ("administrator", "creator"):
            raise ValueError(
                "The bot is not an administrator in this channel."
            )

        channels_col.update_one(
            {"channel_id": channel_id},
            {
                "$set": {
                    "name": channel_name,
                    "plans": plans_dict,
                    "admin_id": ADMIN_ID
                }
            },
            upsert=True
        )

        bot_username = bot.get_me().username

        invite_url = (
            f"https://t.me/{bot_username}?start={channel_id}"
        )

        plan_text = "\n".join(
            f"{duration_label(int(m))} - ₹{p}"
            for m, p in plans_dict.items()
        )

        bot.send_message(
            ADMIN_ID,
            "✅ CHANNEL SETUP SUCCESSFUL!\n\n"
            f"Channel: {channel_name}\n\n"
            f"Available Plans:\n{plan_text}\n\n"
            f"Your User Entry Link:\n{invite_url}"
        )

    except Exception as e:

        logger.exception("Channel setup failed: %s", e)

        bot.send_message(
            ADMIN_ID,
            f"❌ SETUP FAILED\n\n"
            f"Reason: {str(e)}\n\n"
            "Please check the format and try /add again.\n\n"
            "Correct example:\n"
            "1440:99, 43200:199"
        )


# =====================================================
# ADMIN: LIST CHANNELS
# =====================================================

@bot.message_handler(
    commands=["channels"],
    func=lambda m: is_admin(m.from_user.id)
)
def list_channels(message):

    markup = InlineKeyboardMarkup()

    cursor = channels_col.find({
        "admin_id": ADMIN_ID
    })

    count = 0

    for ch in cursor:

        markup.add(
            InlineKeyboardButton(
                f"📢 {ch['name']}",
                callback_data=f"manage_{ch['channel_id']}"
            )
        )

        count += 1

    markup.add(
        InlineKeyboardButton(
            "➕ Add New Channel",
            callback_data="add_new"
        )
    )

    bot.send_message(
        ADMIN_ID,
        "Your Managed Channels:" if count else
        "No channels found. Add your first channel below.",
        reply_markup=markup
    )


# =====================================================
# ADMIN: MANAGE CHANNEL
# =====================================================

@bot.callback_query_handler(
    func=lambda call: call.data.startswith("manage_")
)
def manage_ch(call):

    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "Unauthorized.")
        return

    bot.answer_callback_query(call.id)

    channel_id = int(call.data.split("_", 1)[1])

    ch_data = get_channel(channel_id)

    if not ch_data:
        bot.send_message(ADMIN_ID, "Channel not found.")
        return

    bot_username = bot.get_me().username

    link = f"https://t.me/{bot_username}?start={channel_id}"

    plans = "\n".join(
        f"{duration_label(int(m))} - ₹{p}"
        for m, p in ch_data["plans"].items()
    )

    bot.send_message(
        ADMIN_ID,
        f"CHANNEL SETTINGS\n\n"
        f"Name: {ch_data['name']}\n\n"
        f"Plans:\n{plans}\n\n"
        f"User Link:\n{link}\n\n"
        "To edit prices, use /add and forward a message "
        "from this channel again."
    )


# =====================================================
# USER: SELECT PAYMENT PLAN
# =====================================================

@bot.callback_query_handler(
    func=lambda call: call.data.startswith("select_")
)
def user_pays(call):

    try:

        _, channel_id, minutes = call.data.split("_")

        channel_id = int(channel_id)
        minutes = int(minutes)

        ch_data = channels_col.find_one({
            "channel_id": channel_id
        })

        if not ch_data or str(minutes) not in ch_data["plans"]:
            bot.answer_callback_query(
                call.id,
                "This subscription plan is unavailable."
            )
            return

        price = ch_data["plans"][str(minutes)]

        # Generate UPI QR code
        upi_link = (
            f"upi://pay?pa={UPI_ID}"
            f"&am={price}"
            f"&cu=INR"
        )

        qr_url = (
            "https://api.qrserver.com/v1/create-qr-code/"
            f"?size=300x300&data={quote(upi_link, safe='')}"
        )

        markup = InlineKeyboardMarkup()

        markup.add(
            InlineKeyboardButton(
                "✅ I Have Paid",
                callback_data=f"paid_{channel_id}_{minutes}"
            )
        )

        markup.add(contact_button())

        bot.answer_callback_query(call.id)

        bot.send_photo(
            call.message.chat.id,
            qr_url,
            caption=(
                f"Subscription: {duration_label(minutes)}\n"
                f"Price: ₹{price}\n"
                f"UPI ID: {UPI_ID}\n\n"
                "Please complete your payment and click "
                "'I Have Paid'."
            ),
            reply_markup=markup
        )

    except Exception as e:

        logger.exception("Payment selection error: %s", e)

        bot.answer_callback_query(
            call.id,
            "Unable to process this plan."
        )


# =====================================================
# USER: PAYMENT REQUEST TO ADMIN
# =====================================================

@bot.callback_query_handler(
    func=lambda call: call.data.startswith("paid_")
)
def admin_notify(call):

    try:

        _, channel_id, minutes = call.data.split("_")

        channel_id = int(channel_id)
        minutes = int(minutes)

        user = call.from_user

        ch_data = channels_col.find_one({
            "channel_id": channel_id
        })

        if not ch_data or str(minutes) not in ch_data["plans"]:
            bot.answer_callback_query(
                call.id,
                "Subscription plan not found."
            )
            return

        price = ch_data["plans"][str(minutes)]

        markup = InlineKeyboardMarkup()

        markup.row(
            InlineKeyboardButton(
                "✅ Approve",
                callback_data=f"app_{user.id}_{channel_id}_{minutes}"
            ),
            InlineKeyboardButton(
                "❌ Reject",
                callback_data=f"rej_{user.id}_{channel_id}"
            )
        )

        bot.send_message(
            ADMIN_ID,
            "🔔 PAYMENT VERIFICATION REQUIRED!\n\n"
            f"User: {user.first_name}\n"
            f"User ID: {user.id}\n"
            f"Channel: {ch_data['name']}\n"
            f"Plan: {duration_label(minutes)}\n"
            f"Price: ₹{price}",
            reply_markup=markup
        )

        bot.answer_callback_query(
            call.id,
            "Payment request sent to Admin."
        )

        user_markup = InlineKeyboardMarkup()
        user_markup.add(contact_button())

        bot.send_message(
            call.message.chat.id,
            "✅ Your payment request has been sent.\n\n"
            "Please wait for Admin approval.",
            reply_markup=user_markup
        )

    except Exception as e:

        logger.exception("Payment notification error: %s", e)

        bot.answer_callback_query(
            call.id,
            "Something went wrong."
        )


# =====================================================
# ADMIN: APPROVE PAYMENT
# =====================================================

@bot.callback_query_handler(
    func=lambda call: call.data.startswith("app_")
)
def approve_now(call):

    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "Unauthorized.")
        return

    try:

        _, user_id, channel_id, minutes = call.data.split("_")

        user_id = int(user_id)
        channel_id = int(channel_id)
        minutes = int(minutes)

        ch_data = get_channel(channel_id)

        if not ch_data or str(minutes) not in ch_data["plans"]:
            bot.answer_callback_query(
                call.id,
                "Channel or plan not found."
            )
            return

        expiry_datetime = (
            datetime.now(timezone.utc) + timedelta(minutes=minutes)
        )

        expiry_ts = int(expiry_datetime.timestamp())

        # Generate a single-use invite link
        link = bot.create_chat_invite_link(
            channel_id,
            member_limit=1,
            expire_date=expiry_ts
        )

        # Save subscription information
        users_col.update_one(
            {
                "user_id": user_id,
                "channel_id": channel_id
            },
            {
                "$set": {
                    "user_id": user_id,
                    "channel_id": channel_id,
                    "expiry": expiry_ts,
                    "approved_at": datetime.now(timezone.utc),
                    "plan_minutes": minutes
                }
            },
            upsert=True
        )

        # Notify subscriber
        bot.send_message(
            user_id,
            "🥳 PAYMENT APPROVED!\n\n"
            f"Channel: {ch_data['name']}\n"
            f"Subscription: {duration_label(minutes)}\n\n"
            f"Join Link:\n{link.invite_link}\n\n"
            f"Your subscription expires in "
            f"{duration_label(minutes)}."
        )

        bot.answer_callback_query(
            call.id,
            "Subscription approved."
        )

        bot.edit_message_text(
            f"✅ APPROVED\n\n"
            f"User ID: {user_id}\n"
            f"Channel: {ch_data['name']}\n"
            f"Plan: {duration_label(minutes)}",
            call.message.chat.id,
            call.message.message_id
        )

    except Exception as e:

        logger.exception("Approval error: %s", e)

        bot.answer_callback_query(
            call.id,
            "Approval failed. Check admin logs."
        )

        bot.send_message(
            ADMIN_ID,
            f"❌ APPROVAL ERROR\n\n{str(e)}"
        )


# =====================================================
# ADMIN: REJECT PAYMENT
# =====================================================

@bot.callback_query_handler(
    func=lambda call: call.data.startswith("rej_")
)
def reject_payment(call):

    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "Unauthorized.")
        return

    try:

        _, user_id, channel_id = call.data.split("_")

        user_id = int(user_id)

        bot.send_message(
            user_id,
            "❌ Your payment request was not approved.\n\n"
            "Please contact the Admin for assistance."
        )

        bot.answer_callback_query(
            call.id,
            "Payment rejected."
        )

        bot.edit_message_text(
            f"❌ PAYMENT REJECTED\n\nUser ID: {user_id}",
            call.message.chat.id,
            call.message.message_id
        )

    except Exception as e:

        logger.exception("Rejection error: %s", e)

        bot.answer_callback_query(
            call.id,
            "Could not reject payment."
        )


# =====================================================
# AUTOMATIC SUBSCRIPTION EXPIRY
# =====================================================

def kick_expired_users():

    now = datetime.now(timezone.utc).timestamp()

    expired_users = users_col.find({
        "expiry": {"$lte": now}
    })

    bot_username = bot.get_me().username

    for user in expired_users:

        try:

            channel_id = user["channel_id"]
            user_id = user["user_id"]

            # Remove the subscriber from channel
            bot.ban_chat_member(
                channel_id,
                user_id
            )

            # Immediately unban so the user can rejoin later
            bot.unban_chat_member(
                channel_id,
                user_id
            )

            # Renewal link
            rejoin_url = (
                f"https://t.me/{bot_username}?start={channel_id}"
            )

            markup = InlineKeyboardMarkup()

            markup.add(
                InlineKeyboardButton(
                    "🔄 Re-join / Renew",
                    url=rejoin_url
                )
            )

            try:
                bot.send_message(
                    user_id,
                    "⚠️ YOUR SUBSCRIPTION HAS EXPIRED.\n\n"
                    "To renew your subscription, click below:",
                    reply_markup=markup
                )

            except Exception as notify_error:
                logger.warning(
                    "Could not notify user %s: %s",
                    user_id,
                    notify_error
                )

            # Delete expired subscription record
            users_col.delete_one({
                "_id": user["_id"]
            })

            logger.info(
                "Expired subscription removed: %s",
                user_id
            )

        except Exception as e:

            logger.exception(
                "Expiry processing failed for user %s: %s",
                user.get("user_id"),
                e
            )


# =====================================================
# STARTUP
# =====================================================

if __name__ == "__main__":

    logger.info("Starting Telegram subscription bot...")

    keep_alive()

    scheduler = BackgroundScheduler(timezone="UTC")

    scheduler.add_job(
        kick_expired_users,
        "interval",
        minutes=1,
        id="subscription_expiry",
        max_instances=1,
        coalesce=True
    )

    scheduler.start()

    # Remove any previously configured webhook
    bot.remove_webhook()

    logger.info("Bot is running successfully.")

    bot.infinity_polling(
        timeout=30,
        long_polling_timeout=20,
        skip_pending=True
    )
