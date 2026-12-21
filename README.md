# Telegram Subscription Bot (SQLite / Render)

This version removes MongoDB completely. It uses SQLite at `/var/data/bot.db`.

## Workflow

1. User starts the bot and selects a plan.
2. Bot shows UPI ID and a UPI payment link.
3. User sends a payment screenshot as a Telegram photo.
4. Admin receives the screenshot and taps Approve or Reject.
5. On approval, the bot extends the user's subscription and creates one-use invite links.
6. The expiry checker removes expired users from configured channels.
7. User IDs remain in SQLite. Admin can export them using `/exportusers`.

## Important Render requirement

The included `render.yaml` attaches a 1 GB persistent disk at `/var/data`.
Render persistent disks are available on paid services, not Free web services. Do not deploy this SQLite version on a Free web service if you need records to survive restarts/deploys. See:
https://render.com/docs/disks
https://render.com/docs/free

## Environment variables

Set these in Render:

- `BOT_TOKEN`: token from BotFather.
- `ADMIN_ID`: your numeric Telegram user ID (not username).
- `UPI_ID`: your UPI ID, e.g. name@bank.
- `UPI_NAME`: payment display name (optional).
- `CONTACT_USERNAME`: support Telegram username without @ (optional).
- `CHANNEL_IDS`: channel ID(s), comma-separated. Example: `-1001234567890`
- `PLANS`: `days:price` pairs. Example: `7:49,30:99,90:249,365:799`
- `CURRENCY`: normally `INR`.
- `DATABASE_PATH`: leave as `/var/data/bot.db`.

Remove the old `MONGO_URI` environment variable. This code does not read or connect to MongoDB.

## Telegram setup

For every private channel:

1. Add the bot as an administrator.
2. Give it permission to invite users.
3. Give it permission to ban/restrict members (needed to remove expired users).
4. Use the numeric channel ID in `CHANNEL_IDS`.
5. Make sure the admin account in `ADMIN_ID` is the account that reviews payments.

For a channel ID, forward a channel post to a reliable ID bot or use a Telegram bot/API method to identify the channel's numeric ID. It usually starts with `-100`.

## Deploy

1. Upload `bot.py`, `requirements.txt`, and `render.yaml` to a GitHub repository.
2. In Render, create a new Blueprint and connect that repository, or create a paid Web Service manually.
3. If creating manually, set:
   - Build command: `pip install -r requirements.txt`
   - Start command: `python bot.py`
   - Health check path: `/health`
   - Add a persistent disk mounted at `/var/data` (at least 1 GB).
4. Add the environment variables above.
5. Deploy and check Render logs for `Bot polling started`.

Do not run two copies of this bot with the same token at the same time. Telegram long polling should have one active instance.

## Bot commands

### Users
- `/start` - show plans
- `/renew` - show plans again
- `/status` - subscription expiry
- `/help` - instructions

### Admin
- `/admin` - admin help
- `/pending` - list pending screenshot reviews
- `/stats` - counts
- `/exportusers` - download CSV of saved Telegram IDs and basic profile fields
- `/find USER_ID` - view a saved user record

## Notes / limitations

- Payment is manually verified. The bot does not independently verify UPI payments.
- The bot cannot message a person through a different bot merely because you have their Telegram ID. That person must first open/start the new bot (or otherwise initiate that bot's conversation).
- Invite links are single-use and expire after 24 hours.
- Expiry removal requires the bot to remain an administrator with the required channel permissions.
- This implementation supports one or more channels sharing the same subscription expiry.
- Back up `/var/data/bot.db` periodically. Render disks are persistent, but a backup is still sensible.
