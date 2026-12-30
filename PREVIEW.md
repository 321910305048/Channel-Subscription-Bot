# Implementation Preview

## Customer flow

1. `/start` checks private-chat scope, temporary anti-spam cooldown, IST access hours, daily stop state, daily successful-start quota and the current daily slot ceiling.
2. The welcome screen shows the two plans: 15 days / ₹30 and 25 days / ₹60.
3. Selecting a plan deletes the `/start` command and welcome message only. The payment details, QR image and UTR prompt are sent as separate messages and remain in chat.
4. QR delivery uses the Telegram `file_id` stored in DB2 settings. It is not downloaded from Render for each payment request.
5. Customer text is validated as exactly 12 ASCII digits before database work. Other media is rejected.
6. A UTR is recorded as `pending`. The batch worker checks up to 50 pending UTRs against DB1. Pending rows do not consume slots.
7. A successful amount match activates the DB2 subscription, calculates expiry from verification date + plan duration, and records the currently active A/B channel at verification time.
8. A one-user invite is created for the selected channel with a 24-hour expiry. If the user is already in either configured channel, no additional invite is created.
9. The success message includes the UTR, plan, amount and expiry date. The contact prompt follows if the user has not already supplied contact details.
10. `/status` displays the user's own active subscription records and consumes one of two daily status checks.

## Admin flow

- Operation 1 imports PDF/XLSX/XLS/CSV/TXT bank statements or the approved pasted key/value format.
- Operation 2 reads daily payment totals grouped by bank transaction date and channel.
- Operation 3 shows current automatic slot phase and warning countdown.
- Operation 4 displays current UPI/QR, updates both together, or returns Telegram file IDs for uploaded files/media.
- Operation 5 persistently stops new payment requests; already-started flows and pending verification continue. Resume Payments reopens new requests without resetting counts.
- Operation 6 uses `pg_dump` for a complete DB2 SQL backup and streams individual table exports to CSV. A YES receipt confirmation removes all temporary export files created by the bot.
- Operation 7 shows active-record counts for A and B and confirms the new active destination. Existing subscription channel assignments are unchanged.

## Reliability and performance

- `psycopg2.pool.ThreadedConnectionPool` is retained for DB1 and DB2.
- Pool acquisition has a bounded wait; PostgreSQL statements have a timeout.
- Batch UTR verification uses `FOR UPDATE SKIP LOCKED` so workers do not claim the same pending rows.
- RAM caches are bounded and are only optimizations. PostgreSQL remains authoritative.
- Background maintenance retries activation and expiry jobs after transient failures.
- Render `/health` does not query Neon.
- Initial handler thread setting is 16; compare 8 and 16 under load before changing it.

## Validation status

- Python syntax/AST compilation: passed in the build environment.
- Live Telegram API, Neon schema migration, invite permissions, bank statement layout, concurrent 100-user load, and Render deployment: not exercised here. Complete those checks with test credentials and copied statements before accepting payments.
