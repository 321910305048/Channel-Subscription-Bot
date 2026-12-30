# Telegram Subscription Bot — Render + Neon DB1/DB2

This project is the implementation build based on the finalized Telegram subscription workflow. It uses one customer-facing bot and exactly two configured private channels (A and B), with only one active destination for new verified subscriptions at a time.

## Project files

- `bot.py` — Telegram handlers, DB1/DB2 access, payment and UTR flow, channel routing, admin operations, batch verification and expiry jobs.
- `requirements.txt` — pinned Python dependencies.
- `Dockerfile` — installs Python dependencies and PostgreSQL client tools (`pg_dump` is used for full DB2 backup).
- `render.yaml` — Render Blueprint for one web service.
- `.env.example` — names and format of required environment variables; replace all sample values.

## Important before deploying

1. Take Neon backups of both DB1 and DB2 before the first deployment.
2. Use the correct two Neon connection strings. Do not paste secrets into GitHub or this README.
3. Add the bot as administrator in both private channels A and B. It needs permission to create invite links and restrict/ban members.
4. Run exactly one polling instance for this bot token. Do not scale this service to multiple instances.
5. Test with copied bank statements and test Telegram users before accepting real payments.

## Render environment variables

Required:

- `BOT_TOKEN` — BotFather token.
- `ADMIN_ID` — numeric Telegram ID of the administrator.
- `NEON_DB1_URL` — Neon DB1 PostgreSQL connection string.
- `NEON_DB2_URL` — Neon DB2 PostgreSQL connection string.
- `CHANNEL_A_ID` — numeric private channel ID for A.
- `CHANNEL_B_ID` — numeric private channel ID for B.
- `UPI_ID` — initial UPI ID (can later be changed in Admin → Upload Any Other File).

Recommended:

- `CONTACT_USERNAME` — support Telegram username without `@`.
- `BOT_HANDLER_THREADS=16` — starting value; benchmark 8 vs 16 before changing.
- `DB1_POOL_MAX=4` and `DB2_POOL_MAX=8` — starting connection-pool caps; tune only after observing real usage.
- `CHECK_INTERVAL_SECONDS=30` — maintenance interval.
- `LOG_LEVEL=INFO`.

The code also recognizes the older `CHANNEL_IDS` and `BACKUP_CHANNEL_IDS` variables as a migration fallback, but new deployments should use `CHANNEL_A_ID` and `CHANNEL_B_ID`.

## Database behavior

- DB1 stores bank credits in `bank_transactions` with `sn`, `tran_date`, `credit_amt`, and `particular_utr`. Only positive credit rows with a single 12-digit UTR are imported.
- DB1 retains the latest 30 days of bank transactions. On first startup against the older DB1 schema, the code renames the old table to `bank_transactions_legacy`, copies valid credit/UTR rows into the new canonical table, and retains the legacy table for audit (old rows outside the retention window are pruned).
- DB2 creates the subscription, contact, user-count, daily-payment, slot-phase, settings, activation-job and expiry-job tables. `telegram_id` is deliberately not unique in `user_subscriptions`; `utr_reference` is unique.
- `total_amount` is maintained as a global cumulative successful-payment amount across all users, not as a per-user total.
- Channel assignment is read at the moment a pending UTR is successfully verified. Switching the active channel does not rewrite existing subscription records.
- The bot's DB1 migration and DB2 table creation are automatic. Do not manually create duplicate tables before startup.

## Bank statement formats

Admin → Upload bank statements accepts PDF, XLSX, XLS, CSV and TXT. The parser identifies columns by header name rather than position. It needs `Tran Date`, `Particular`, and `Credit`; it also reads `Debit` when present and excludes rows with a positive debit. UTR is extracted from `Particular` and must be exactly 12 ASCII digits. Unsupported or ambiguous layouts are rejected instead of guessed.

For pasted text, use:

```text
tran_date = "29-12-2026"
credit_amt = "30.00"
particular_utr = "123456789012"
```

The PDF parser depends on text/table extraction. Scanned image-only PDFs are not OCR-processed by this build. Convert those statements to a text-based PDF, CSV or Excel file first.

## Customer workflow

- Plans: 15 days / ₹30 and 25 days / ₹60.
- `/start`: 4 successful starts per user per IST day. The 5th attempt receives the daily-limit message. A short repeated-button cooldown is separate from the daily count.
- `/status`: 2 checks per user per IST day.
- Normal customer access window: 12:15 PM–10:45 PM Asia/Kolkata. Admin bypasses the window and customer limits.
- UTR: exactly 12 ASCII digits. A valid UTR is stored as pending until a matching DB1 credit is imported.
- Verification uses batches of up to 50 pending UTRs. A plan amount mismatch is rejected with a reason. Pending UTRs do not consume daily slots.
- Successful activation uses the currently active channel and a one-user invite link that expires after 24 hours. Existing channel associations are preserved.
- DB2 records remain available for renewals and active-UTR recovery after the DB1 30-day retention period.
- Contact details: text only, maximum 20 characters, one logical record per Telegram ID enforced with an advisory transaction lock and existence check. Multiple pending UTRs per user are not artificially restricted.
- A 4-second in-memory cooldown applies to repeated `/start` and rapid plan-button taps. The broader 10-minute spam-mute scope was discussed, but its exact strike threshold/window was not finalized; strike-based muting is therefore disabled rather than guessed.

## Admin operations

1. Upload bank statements.
2. Today's total payments.
3. Admin slot phase details (read-only; automatic cumulative limits 180, 250 and 350).
4. Upload any other file:
   - Check and Update UPI & QR Code.
   - Get File ID (admin uploads a file/image and receives its Telegram file ID).
5. Stop receiving payments today / Resume Payments.
6. Download DB2 files:
   - Complete DB2 backup uses `pg_dump`.
   - Individual table exports stream rows to CSV.
   - After the admin confirms receipt with YES, the bot deletes all temporary export files it created. Telegram-delivered/downloaded copies and Neon records are not deleted.
7. Update Main Channel (A/B switch with confirmation and bot-permission check).

## Deployment

1. Push the project files to the root of a GitHub repository.
2. In Render, create a Blueprint from the repository using `render.yaml`.
3. Enter the required secret/environment values in Render.
4. Deploy and inspect logs. The health endpoint is `/health`.
5. Confirm the bot starts, DB tables initialize, and both channel permissions pass before opening customer access.

## Operational limitations

- Render Free web services can sleep when idle. While asleep, Telegram polling and timed expiry work cannot run continuously. The maintenance loop catches up after the service wakes, but this is not equivalent to an always-on paid worker/VPS.
- Neon Free compute may suspend or scale down based on plan behavior. The first database request after inactivity may be slower.
- The code has passed static syntax validation in this build environment, but it has not been connected to your live Telegram bot or Neon DBs here. A real end-to-end test with your credentials, channel permissions and sample bank statements is still required before production use.
