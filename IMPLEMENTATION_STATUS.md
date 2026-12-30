# Implementation and validation status

## Included

- Complete Python Telegram bot program (`bot.py`).
- Neon DB1/DB2 schema initialization and additive legacy-data migration.
- Customer purchase, renewal/recovery, UTR validation, batch verification and expiry workflows.
- Admin operations 1–7.
- Render Docker deployment files and environment-variable template.
- Original bot source retained separately under `reference/` for comparison; do not deploy that reference file.

## Checks completed in this build environment

- Python AST parse and `py_compile`: passed.
- Parser unit-style check: passed for header-order independence, credit-only filtering, UTR extraction and currency amount parsing.
- No live Telegram bot token or Neon credentials were available, so API, database migration and end-to-end tests were not run.

## Decisions intentionally not guessed

- The general 10-minute spam mute has a finalized scope but no approved strike threshold/window. Strike-based muting is disabled in this build; the approved 4-second repeated `/start`/plan-button cooldown is active.
- Admin “Get File ID” is implemented as: admin uploads a file/photo/media item and the bot returns its Telegram file ID. It does not display the current QR file ID as a separate action.
- The date-only subscription expiry treats the displayed `expiry_date` as valid through that date and expires the subscription on the following IST date. This preserves the full stated number of calendar days when expiry is calculated as activation date + plan days.

## Before accepting real payments

1. Back up both Neon databases.
2. Set all required Render environment variables.
3. Confirm bot admin permissions in both channels.
4. Deploy once only; do not run multiple pollers with the same bot token.
5. Test with a copied statement and test accounts, including wrong amount, duplicate UTR, pending UTR, active-UTR recovery, both channel memberships, expiry kick, stop/resume, and admin exports.
6. Load-test 8 vs 16 handler threads and 100 concurrent UTR submissions before tuning pool sizes or opening normal traffic.

Render Free can sleep, so expiry enforcement and Telegram polling are not guaranteed to run continuously while the service is asleep.
