# Telegram Subscription Bot — Neon DB1 + DB2

## Files
- `bot.py`: Telegram bot, payment/UTR flow, admin panel, DB operations and maintenance.
- `requirements.txt`: Python dependencies.
- `Dockerfile`: installs Tesseract OCR for statement images.
- `render.yaml`: Render Blueprint (Free web service).

## Neon setup
Create **two separate Neon projects**. Copy each project's pooled PostgreSQL connection string (if using a pooled endpoint) and set:
- `NEON_DB1_URL` = DB1 bank-statement project URL.
- `NEON_DB2_URL` = DB2 bot-operations project URL.

The bot creates its tables on first startup. Do not paste either URL into source code or GitHub.

## Render environment variables
Required:
- `BOT_TOKEN`: token from BotFather.
- `ADMIN_ID`: your numeric Telegram user ID.
- `NEON_DB1_URL`: Neon project 1 connection string.
- `NEON_DB2_URL`: Neon project 2 connection string.
- `UPI_ID`: receiving UPI ID.
- `CHANNEL_IDS`: main private channel ID(s), comma separated; e.g. `-1001111111111`.

Optional:
- `BACKUP_CHANNEL_IDS`: backup channel ID(s), comma separated. **Put your backup channel ID here.**
- `UPI_NAME`: payment name shown in UPI app.
- `CONTACT_USERNAME`: support username without `@`.
- `CHECK_INTERVAL_SECONDS`: maintenance interval; default 60.

Add the bot as administrator in every main and backup channel. It needs permission to create invite links and ban/restrict members. Use numeric channel IDs, not public usernames.

## Deploy
1. Upload all four files to the root of a GitHub repository.
2. In Render, create a Blueprint from that repository (or a Docker web service using the included Dockerfile).
3. Add the environment variables above.
4. Deploy and inspect logs. The bot creates DB tables automatically.
5. Run only **one** live instance with this BOT_TOKEN. Do not start a second polling process.

## Admin use
Open the bot as the Telegram account whose ID is in `ADMIN_ID`, then use the admin menu:
1. Upload bank statement (PDF/XLSX/XLS/CSV/TXT; image OCR is best-effort).
2. Today's confirmed payment totals.
3. Stop payments for today.
4. Review/approve the next cumulative slot phase.
5. Upload the QR as a Telegram photo; its `file_id` is saved and reused. Other documents return their Telegram file ID.

For statements, the parser expects a recognizable header row containing Date, Particular/Narration/Description, Credit/Deposit and Balance. It extracts a 12-digit UTR from Particular. If the statement layout is different, export it as CSV or text with those columns; the bot intentionally does not guess missing financial fields. Image OCR may misread digits, so inspect statement quality and reconcile imported records against the bank's original statement.

## User rules implemented
- Plans: 15 days ₹30 and 25 days ₹60.
- UTR must be exactly 12 numeric digits.
- A UTR not yet present in DB1 stays pending in DB2 and is rechecked after each statement upload.
- Pending UTRs expire after 30 days; pending requests do not consume slots.
- DB2 retains used UTR history; DB1 transaction rows older than 30 days are deleted.
- Daily cumulative phases: 180, 250 (admin approval), 300 (admin approval); warning thresholds 150, 220, 270.
- User access window: 12:15 PM–10:45 PM Asia/Kolkata. Admin actions and expiry maintenance run outside this window too.
- Invite links are single-use and expire after 24 hours.

## Important operational limitations
Render Free web services can sleep when idle and are not an always-on worker guarantee. While asleep, Telegram polling and expiry removals cannot run. The maintenance loop catches up when the process starts/wakes, but for reliable continuous Telegram availability and on-time removals use an always-on paid worker/VPS. Neon Free projects may also suspend/scale down according to Neon plan limits; monitor both projects' usage.

The bank statement importer is format-sensitive. It supports common tabular text exports and best-effort OCR, not every bank's proprietary PDF layout. Test with copies of statements before accepting real payments. No software can safely infer a missing date, UTR, credit or balance field.
