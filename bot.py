"""Telegram subscription bot backed by two Neon PostgreSQL projects.

DB1 stores imported bank transactions (30-day retention).
DB2 stores bot state, payment/UTR history, subscriptions, contacts and daily slots.
Run exactly one polling instance for a given BOT_TOKEN.
"""
import os, re, io, csv, time, logging, threading, tempfile
from datetime import datetime, timedelta, timezone, date
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
import telebot
from telebot import types
from flask import Flask, jsonify

# ---------------- CONFIG ----------------
BOT_TOKEN = os.environ['BOT_TOKEN'].strip()
ADMIN_ID = int(os.environ['ADMIN_ID'])
DB1_URL = os.environ['NEON_DB1_URL'].strip()
DB2_URL = os.environ['NEON_DB2_URL'].strip()
UPI_ID = os.getenv('UPI_ID', '').strip()
UPI_NAME = os.getenv('UPI_NAME', 'Subscription').strip()
SUPPORT = os.getenv('CONTACT_USERNAME', '').strip().lstrip('@')
# Main/private channel IDs, comma separated.
MAIN_CHANNEL_IDS = [int(x.strip()) for x in os.getenv('CHANNEL_IDS','').split(',') if x.strip()]
# BACKUP_CHANNEL_IDS is optional. Add backup private channel IDs here in Render.
BACKUP_CHANNEL_IDS = [int(x.strip()) for x in os.getenv('BACKUP_CHANNEL_IDS','').split(',') if x.strip()]
if not MAIN_CHANNEL_IDS: raise RuntimeError('Set CHANNEL_IDS to at least one main channel ID.')
ALL_CHANNELS = [('Main', x) for x in MAIN_CHANNEL_IDS] + [('Backup', x) for x in BACKUP_CHANNEL_IDS]
PLANS = {15: Decimal('30.00'), 25: Decimal('60.00')}
TZ = ZoneInfo('Asia/Kolkata')
PORT = int(os.getenv('PORT','10000'))
CHECK_SECONDS = max(30, int(os.getenv('CHECK_INTERVAL_SECONDS','60')))
USER_OPEN = (12,15); USER_CLOSE = (22,45)  # Asia/Kolkata; admin is never time-blocked.
PHASE_LIMITS = {1:180, 2:250, 3:300}
PHASE_WARN_AT = {1:150, 2:220, 3:270}

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('subscription-bot')
bot = telebot.TeleBot(BOT_TOKEN, parse_mode='HTML', threaded=True, num_threads=16)
app = Flask(__name__)
db1 = ConnectionPool(DB1_URL, min_size=1, max_size=4, kwargs={'autocommit': False, 'row_factory': dict_row})
db2 = ConnectionPool(DB2_URL, min_size=1, max_size=8, kwargs={'autocommit': False, 'row_factory': dict_row})

@contextmanager
def conn(pool):
    with pool.connection() as c:
        with c.transaction():
            yield c

def now(): return datetime.now(timezone.utc)
def local_now(): return datetime.now(TZ)
def stamp(dt=None): return (dt or now()).astimezone(timezone.utc)
def fmt(dt): return dt.astimezone(TZ).strftime('%d %b %Y, %I:%M %p IST')
def support_text(): return f'\nSupport: @{SUPPORT}' if SUPPORT else ''
def admin(uid): return int(uid)==ADMIN_ID

def init_db():
    with conn(db1) as c:
        c.execute('''CREATE TABLE IF NOT EXISTS bank_transactions(
          id BIGSERIAL PRIMARY KEY,
          tran_date DATE NOT NULL,
          value_date DATE,
          particular TEXT NOT NULL,
          utr VARCHAR(12) NOT NULL UNIQUE,
          credit NUMERIC(12,2) NOT NULL,
          balance_amount NUMERIC(14,2),
          source_filename TEXT,
          uploaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )''')

        # Safely migrate existing DB1 columns without deleting transactions.
        cols = c.execute("""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = current_schema()
              AND table_name = 'bank_transactions'
        """).fetchall()
        existing = {x['column_name'] for x in cols}

        if 'transaction_date' in existing and 'tran_date' not in existing:
            c.execute('ALTER TABLE bank_transactions RENAME COLUMN transaction_date TO tran_date')

        if 'balance' in existing and 'balance_amount' not in existing:
            c.execute('ALTER TABLE bank_transactions RENAME COLUMN balance TO balance_amount')

        c.execute('ALTER TABLE bank_transactions ADD COLUMN IF NOT EXISTS value_date DATE')
        c.execute('CREATE INDEX IF NOT EXISTS idx_bank_utr ON bank_transactions(utr)')
        c.execute("""
            DELETE FROM bank_transactions
            WHERE tran_date < CURRENT_DATE - INTERVAL '30 days'
        """)

    with conn(db2) as c:
        c.execute('''CREATE TABLE IF NOT EXISTS users(
          telegram_id BIGINT PRIMARY KEY, username TEXT, first_name TEXT, last_name TEXT,
          first_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(), last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW())''')
        c.execute('''CREATE TABLE IF NOT EXISTS payments(
          id BIGSERIAL PRIMARY KEY, telegram_id BIGINT NOT NULL REFERENCES users(telegram_id),
          utr VARCHAR(12) NOT NULL UNIQUE, plan_days INT NOT NULL CHECK(plan_days IN (15,25)),
          amount NUMERIC(12,2) NOT NULL, status TEXT NOT NULL DEFAULT 'PENDING',
          submitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), verified_at TIMESTAMPTZ,
          expires_at TIMESTAMPTZ, bank_date DATE, failure_reason TEXT)''')
        c.execute('CREATE INDEX IF NOT EXISTS idx_payments_pending ON payments(status,submitted_at)')
        c.execute('''CREATE TABLE IF NOT EXISTS subscriptions(
          telegram_id BIGINT PRIMARY KEY REFERENCES users(telegram_id), expires_at TIMESTAMPTZ NOT NULL,
          plan_days INT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), expiry_notified BOOLEAN NOT NULL DEFAULT FALSE)''')
        c.execute('''CREATE TABLE IF NOT EXISTS contacts(
          id BIGSERIAL PRIMARY KEY, telegram_id BIGINT NOT NULL REFERENCES users(telegram_id),
          contact_detail VARCHAR(15) NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())''')
        c.execute('''CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL)''')
        c.execute('''CREATE TABLE IF NOT EXISTS daily_slots(
          slot_date DATE PRIMARY KEY, phase INT NOT NULL DEFAULT 1, successful_count INT NOT NULL DEFAULT 0,
          stopped BOOLEAN NOT NULL DEFAULT FALSE, approval_pending INT, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())''')
        c.execute('''CREATE TABLE IF NOT EXISTS expiry_jobs(
          telegram_id BIGINT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'PENDING', attempts INT NOT NULL DEFAULT 0,
          next_attempt TIMESTAMPTZ NOT NULL DEFAULT NOW(), last_error TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())''')
def save_user(u):
    with conn(db2) as c:
        c.execute('''INSERT INTO users(telegram_id,username,first_name,last_name) VALUES(%s,%s,%s,%s)
        ON CONFLICT(telegram_id) DO UPDATE SET username=EXCLUDED.username, first_name=EXCLUDED.first_name,
        last_name=EXCLUDED.last_name,last_seen=NOW()''',(u.id,u.username,u.first_name,u.last_name))

def get_setting(key):
    with conn(db2) as c:
        r=c.execute('SELECT value FROM settings WHERE key=%s',(key,)).fetchone(); return r['value'] if r else None

def set_setting(key,value):
    with conn(db2) as c: c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value',(key,str(value)))

def get_sub(uid):
    with conn(db2) as c: return c.execute('SELECT * FROM subscriptions WHERE telegram_id=%s',(uid,)).fetchone()

def daily_row(c, d):
    c.execute('INSERT INTO daily_slots(slot_date) VALUES(%s) ON CONFLICT DO NOTHING',(d,))
    return c.execute('SELECT * FROM daily_slots WHERE slot_date=%s FOR UPDATE',(d,)).fetchone()

def user_access_open():
    t=local_now(); m=t.hour*60+t.minute
    return USER_OPEN[0]*60+USER_OPEN[1] <= m < USER_CLOSE[0]*60+USER_CLOSE[1]

def slot_status():
    d=local_now().date()
    with conn(db2) as c:
        r=daily_row(c,d); limit=PHASE_LIMITS[r['phase']]
        return r, max(0,limit-r['successful_count'])

def user_block_reason():
    if not user_access_open(): return 'We will be available from afternoon onwards.'
    r,left=slot_status()
    if r['stopped'] or r['successful_count']>=PHASE_LIMITS[r['phase']]:
        return "Today's slots are full. Please come back tomorrow afternoon. Thank you for understanding."
    if r['approval_pending']:
        return "Today's slots are temporarily full. Please try again later."
    return None

def main_menu_text(u):
    r,left=slot_status()
    name=(u.first_name or 'there').replace('<','').replace('>','')
    return (f'Welcome, <b>{name}</b>!\n\nChoose a subscription plan to continue.\n'
      'If you have already paid, select your plan and enter your already-paid 12-digit UTR reference number.\n\n'
      f'<b>Total slots left for today: {left}</b>{support_text()}')

def plan_keyboard():
    k=types.InlineKeyboardMarkup(row_width=2)
    k.add(types.InlineKeyboardButton('15 days — ₹30',callback_data='plan:15'),types.InlineKeyboardButton('25 days — ₹60',callback_data='plan:25'))
    return k

def admin_keyboard():
    k=types.ReplyKeyboardMarkup(resize_keyboard=True)
    for x in ['1. Upload bank statements','2. Today payment totals','3. Stop receiving payments today','4. Slot phase approval','5. Upload QR / other file'] : k.add(x)
    return k

def payment_screen(chat_id,uid,days):
    amount=PLANS[days]
    text=(f'<b>Payment reference:</b> New UTR request\n<b>Telegram ID:</b> <code>{uid}</code>\n'
      f'<b>Plan:</b> {days} days\n<b>Amount:</b> ₹{amount:.0f}\n\n<b>UPI ID:</b> <code>{UPI_ID}</code>\n\n'
      '1. Open any UPI app.\n2. Copy/search the UPI ID or scan the QR code.\n'
      '3. If using a saved QR, choose upload QR/gallery in your UPI app.\n'
      '4. Enter the exact plan amount and complete payment.\n5. Thank you for choosing us; we will do our best.\n\n'
      'After payment, send only the 12-digit UTR reference number here.\n'
      'Your subscription activates only after automatic verification.')
    bot.send_message(chat_id,text)
    fid=get_setting('payment_qr_file_id')
    if fid:
        try: bot.send_photo(chat_id,fid,caption='Scan this QR and pay the exact plan amount.')
        except Exception: log.exception('QR send failed')

def channel_membership(uid,cid):
    try:
        m=bot.get_chat_member(cid,uid)
        return m.status in ('creator','administrator','member') or (m.status=='restricted' and getattr(m,'is_member',False))
    except Exception as e:
        log.warning('Membership check failed channel=%s uid=%s: %s',cid,uid,e)
        return None

def invite_missing(uid):
    links=[]
    for label,cid in ALL_CHANNELS:
        member=channel_membership(uid,cid)
        if member is True: continue
        invite=bot.create_chat_invite_link(chat_id=cid,member_limit=1,expire_date=int((now()+timedelta(hours=24)).timestamp()),name='Paid subscription')
        links.append((label,invite.invite_link))
    return links

def send_access(uid,plan_days,expiry):
    links=invite_missing(uid)
    if not links:
        bot.send_message(uid,f'Your subscription is active until <b>{fmt(expiry)}</b>. You are already a member of all configured channels.')
        return
    linktext='\n'.join(f'{label} channel: {url}' for label,url in links)
    bot.send_message(uid,(f'<b>Your payment has been confirmed.</b>\nPlan: {plan_days} days\n'
      f'Expiry: <b>{fmt(expiry)}</b>\n\nPersonal invite link(s), each usable once and valid for 24 hours:\n{linktext}\n\n'
      'Please share an email, phone number or other contact detail (maximum 15 characters) if you want an additional recovery contact. '
      'Your Telegram ID remains linked to your subscription. Keep this bot for renewal and status.'),disable_web_page_preview=True)

def active_reentry(uid):
    s=get_sub(uid)
    if not s: return False
    if s['expires_at']<=now(): return False
    try: send_access(uid,s['plan_days'],s['expires_at'])
    except Exception: log.exception('Could not issue re-entry access for %s',uid)
    return True

# -------- UTR verification and activation --------
def check_utr_owner(utr):
    with conn(db2) as c: return c.execute('SELECT * FROM payments WHERE utr=%s',(utr,)).fetchone()

def verify_pending_for_utr(utr):
    with conn(db2) as c: p=c.execute("SELECT * FROM payments WHERE utr=%s AND status='PENDING' FOR UPDATE",(utr,)).fetchone()
    if not p: return
    with conn(db1) as c: bank=c.execute('SELECT * FROM bank_transactions WHERE utr=%s',(utr,)).fetchone()
    if not bank: return
    if Decimal(bank['credit']) != Decimal(p['amount']):
        with conn(db2) as c: c.execute("UPDATE payments SET status='REJECTED',failure_reason='Bank credit does not match selected plan' WHERE id=%s AND status='PENDING'",(p['id'],))
        try: bot.send_message(p['telegram_id'],'Your UTR was found, but the credited amount does not match the selected plan. Please contact support.'+support_text())
        except Exception: pass
        return
    d=local_now().date();
    with conn(db2) as c:
        # Lock daily slot row; this serializes concurrent activations and prevents overselling.
        r=daily_row(c,d); limit=PHASE_LIMITS[r['phase']]
        if r['stopped'] or r['approval_pending'] or r['successful_count']>=limit:
            return
        # lock payment again and make activation idempotent
        p2=c.execute("SELECT * FROM payments WHERE id=%s FOR UPDATE",(p['id'],)).fetchone()
        if p2['status']!='PENDING': return
        old=c.execute('SELECT expires_at FROM subscriptions WHERE telegram_id=%s FOR UPDATE',(p['telegram_id'],)).fetchone()
        start=old['expires_at'] if old and old['expires_at']>now() else now()
        expiry=start+timedelta(days=p['plan_days'])
        c.execute("UPDATE payments SET status='ACTIVE',verified_at=NOW(),expires_at=%s,bank_date=%s WHERE id=%s",(expiry,bank['transaction_date'],p['id']))
        c.execute('''INSERT INTO subscriptions(telegram_id,expires_at,plan_days,updated_at,expiry_notified)
          VALUES(%s,%s,%s,NOW(),FALSE) ON CONFLICT(telegram_id) DO UPDATE SET expires_at=EXCLUDED.expires_at,
          plan_days=EXCLUDED.plan_days,updated_at=NOW(),expiry_notified=FALSE''',(p['telegram_id'],expiry,p['plan_days']))
        c.execute('DELETE FROM expiry_jobs WHERE telegram_id=%s',(p['telegram_id'],))
        c.execute('UPDATE daily_slots SET successful_count=successful_count+1,updated_at=NOW() WHERE slot_date=%s',(d,))
        count=r['successful_count']+1; phase=r['phase']
        if count>=PHASE_LIMITS[phase] and phase<3:
            c.execute('UPDATE daily_slots SET approval_pending=%s WHERE slot_date=%s',(phase+1,d))
    try: send_access(p['telegram_id'],p['plan_days'],expiry)
    except Exception: log.exception('Activation done but Telegram delivery failed for UTR %s',utr)

def submit_utr(message):
    uid=message.from_user.id; raw=(message.text or '').strip()
    if not re.fullmatch(r'\d{12}',raw):
        bot.reply_to(message,'Please send exactly 12 numeric digits only. No spaces or other text.')
        return
    if user_block_reason(): bot.reply_to(message,user_block_reason()); return
    owner=check_utr_owner(raw)
    if owner:
        if owner['telegram_id']!=uid: bot.reply_to(message,'This UTR has already been used by another account. Contact support if this is an error.'+support_text()); return
        if owner['status']=='ACTIVE':
            s=get_sub(uid)
            if s and s['expires_at']>now(): send_access(uid,s['plan_days'],s['expires_at'])
            else: bot.reply_to(message,'This UTR belongs to an expired subscription. Please subscribe again.')
            return
        if owner['status']=='EXPIRED': bot.reply_to(message,"You have entered an already expired UTR payment. Please subscribe again."+support_text()); return
        if owner['status']=='PENDING': bot.reply_to(message,'This UTR is already pending verification. We will recheck it when a new bank statement is uploaded.'); return
        bot.reply_to(message,'This UTR was already processed and cannot be reused.'+support_text()); return
    # Must have a selected plan, stored per-user short-lived state.
    with conn(db2) as c: st=c.execute("SELECT value FROM settings WHERE key=%s",(f'plan:{uid}',)).fetchone()
    if not st: bot.reply_to(message,'Select your subscription plan first using /start.'); return
    days=int(st['value']); amount=PLANS[days]
    with conn(db1) as c: bank=c.execute('SELECT * FROM bank_transactions WHERE utr=%s',(raw,)).fetchone()
    with conn(db2) as c:
        c.execute("INSERT INTO payments(telegram_id,utr,plan_days,amount,status) VALUES(%s,%s,%s,%s,'PENDING') ON CONFLICT(utr) DO NOTHING",(uid,raw,days,amount))
    if bank: verify_pending_for_utr(raw)
    bot.reply_to(message,'Your UTR has been received for automatic verification. If the bank statement has not been uploaded yet, it will remain pending and be checked after the next upload. You will receive a message after verification. If the server is busy, automatic processing may take a little longer.')

def parse_statement(file_name, data):
    """Return rows: date, particular, utr, credit, balance. OCR is best-effort."""
    ext=os.path.splitext(file_name.lower())[1]
    records=[]
    def extract(text):
        lines=[x.strip() for x in text.splitlines() if x.strip()]
        # Header-driven tabular parser for common statements; do not guess if required columns are absent.
        header_i=None; headers=[]
        for i,line in enumerate(lines[:80]):
            cells=re.split(r'\t+|\s{2,}|\|',line.strip())
            norm=[re.sub(r'[^a-z]','',x.lower()) for x in cells]
            if any('particular' in x or 'narration' in x or 'description' in x for x in norm) and any('credit' in x or 'deposit' in x for x in norm) and any('balance' in x for x in norm) and any('date' in x for x in norm):
                header_i=i; headers=norm; break
        if header_i is None: return
        def idx(keys):
            for j,h in enumerate(headers):
                if any(k in h for k in keys): return j
            return None
        di=idx(['trandate','transactiondate','date']); pi=idx(['particular','narration','description']); ci=idx(['credit','deposit']); bi=idx(['balance'])
        if None in (di,pi,ci,bi): return
        for line in lines[header_i+1:]:
            cells=re.split(r'\t+|\s{2,}|\|',line.strip())
            if max(di,pi,ci,bi)>=len(cells): continue
            ds=cells[di].strip(); part=cells[pi].strip(); credit=re.sub(r'[^0-9.]','',cells[ci])
            bal=re.sub(r'[^0-9.]','',cells[bi])
            m=re.search(r'(?<!\d)(\d{12})(?!\d)',part)
            if not m or not credit: continue
            try:
                dt=None
                for f in ('%d/%m/%Y','%d-%m-%Y','%Y-%m-%d','%d/%m/%y','%d-%b-%Y'):
                    try: dt=datetime.strptime(ds,f).date(); break
                    except ValueError: pass
                if not dt: continue
                records.append((dt,part,m.group(1),Decimal(credit),Decimal(bal) if bal else None))
            except (InvalidOperation,ValueError): continue
    try:
        if ext == '.csv':
            decoded=data.decode('utf-8-sig',errors='ignore')
            parsed=list(csv.reader(io.StringIO(decoded)))
            extract('\n'.join('\t'.join(row) for row in parsed))
        elif ext == '.txt':
            extract(data.decode('utf-8-sig',errors='ignore'))
        elif ext in ('.xlsx','.xls'):
            import pandas as pd
            df=pd.read_excel(io.BytesIO(data),header=None,dtype=str).fillna('')
            extract('\n'.join('\t'.join(map(str,row)) for row in df.values.tolist()))
        elif ext=='.pdf':
            import pdfplumber
            with pdfplumber.open(io.BytesIO(data)) as pdf: extract('\n'.join(p.extract_text() or '' for p in pdf.pages))
        elif ext in ('.png','.jpg','.jpeg','.webp'):
            from PIL import Image
            import pytesseract
            extract(pytesseract.image_to_string(Image.open(io.BytesIO(data))))
        else: raise ValueError('Supported formats: PDF, XLSX, XLS, CSV, TXT, PNG, JPG, JPEG, WEBP.')
    except Exception as e: raise ValueError(f'Could not read statement: {e}')
    if not records: raise ValueError('No usable transaction rows found. Ensure the statement has Date, Particular/Narration, Credit and Balance columns. Scanned or unusual layouts may need a text/CSV export.')
    return records

def import_statement(message):
    f=bot.get_file(message.document.file_id); data=bot.download_file(f.file_path)
    rows=parse_statement(message.document.file_name or 'statement',data)
    inserted=0
    with conn(db1) as c:
        for dt,part,utr,credit,balance in rows:
            if dt < local_now().date()-timedelta(days=30): continue
            res=c.execute('''INSERT INTO bank_transactions(transaction_date,particular,utr,credit,balance,source_filename)
              VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(utr) DO NOTHING''',(dt,part,utr,credit,balance,message.document.file_name))
            inserted += res.rowcount
        c.execute("DELETE FROM bank_transactions WHERE transaction_date < CURRENT_DATE - INTERVAL '30 days'")
    with conn(db2) as c: pending=c.execute("SELECT utr FROM payments WHERE status='PENDING' AND submitted_at>=NOW()-INTERVAL '30 days'").fetchall()
    for p in pending: verify_pending_for_utr(p['utr'])
    bot.reply_to(message,f'Statement processed. Rows detected: {len(rows)}. New UTR records added: {inserted}. Pending UTRs rechecked: {len(pending)}.')

# -------- USER HANDLERS --------
@bot.message_handler(commands=['start','renew'])
def start(m):
    save_user(m.from_user)
    if admin(m.from_user.id): bot.send_message(m.chat.id,'Admin panel. Choose an option:',reply_markup=admin_keyboard()); return
    if active_reentry(m.from_user.id): return
    reason=user_block_reason()
    if reason: bot.send_message(m.chat.id,reason); return
    bot.send_message(m.chat.id,main_menu_text(m.from_user),reply_markup=plan_keyboard())

@bot.callback_query_handler(func=lambda q:q.data.startswith('plan:'))
def choose_plan(q):
    save_user(q.from_user)
    if admin(q.from_user.id): bot.answer_callback_query(q.id,'Admin account.'); return
    reason=user_block_reason()
    if reason: bot.answer_callback_query(q.id,reason,show_alert=True); return
    days=int(q.data.split(':')[1])
    if days not in PLANS: bot.answer_callback_query(q.id,'Invalid plan.'); return
    with conn(db2) as c: c.execute('INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value',(f'plan:{q.from_user.id}',str(days)))
    bot.answer_callback_query(q.id,'Plan selected.')
    payment_screen(q.message.chat.id,q.from_user.id,days)

@bot.message_handler(commands=['status','help'])
def status_help(m):
    save_user(m.from_user)
    if admin(m.from_user.id): return
    reason=user_block_reason()
    if reason: bot.reply_to(m,reason); return
    s=get_sub(m.from_user.id)
    if m.text.startswith('/help'):
        bot.reply_to(m,'Use /start to subscribe, /status to check access, and /renew to purchase again.'+support_text()); return
    if not s or s['expires_at']<=now(): bot.reply_to(m,'No active subscription. Use /start to subscribe.'); return
    bot.reply_to(m,f'Your subscription is active until <b>{fmt(s["expires_at"])}</b>.')

@bot.message_handler(content_types=['text'],func=lambda m: bool(m.text) and not m.text.startswith('/') and not admin(m.from_user.id))
def text_handler(m):
    if admin(m.from_user.id): return
    save_user(m.from_user)
    if not user_access_open(): bot.reply_to(m,'We will be available from afternoon onwards.'); return
    if user_block_reason(): bot.reply_to(m,user_block_reason()); return
    if re.fullmatch(r'\d{12}',m.text.strip()): submit_utr(m); return
    # Optional recovery contact, only if a subscription exists; 15 chars maximum.
    if get_sub(m.from_user.id) and len(m.text.strip())<=15:
        with conn(db2) as c: c.execute('INSERT INTO contacts(telegram_id,contact_detail) VALUES(%s,%s)',(m.from_user.id,m.text.strip()))
        bot.reply_to(m,'Contact detail saved. Thank you.'); return
    bot.reply_to(m,'Please select a plan first, then send exactly 12 numeric UTR digits.')

@bot.message_handler(content_types=['photo','video','audio','voice','sticker'],func=lambda m: not admin(m.from_user.id))
def reject_media(m):
    if not admin(m.from_user.id): bot.reply_to(m,'Please send only the 12-digit UTR as text. Screenshots and other media are not accepted.')

# -------- ADMIN MENU --------
@bot.message_handler(commands=['admin'])
def admin_cmd(m):
    if admin(m.from_user.id): bot.send_message(m.chat.id,'Admin panel:',reply_markup=admin_keyboard())

@bot.message_handler(content_types=['text'],func=lambda m: admin(m.from_user.id) and bool(m.text))
def admin_text(m):
    t=m.text.strip()
    if t.startswith('/'):
        if t=='/admin': bot.send_message(m.chat.id,'Admin panel:',reply_markup=admin_keyboard())
        return
    if t.startswith('1.'):
        with conn(db2) as c: c.execute("INSERT INTO settings(key,value) VALUES('admin_mode','bank') ON CONFLICT(key) DO UPDATE SET value='bank'")
        bot.reply_to(m,'Send bank statement as PDF, XLSX, XLS, CSV or TXT document. Images can be sent as photos.')
    elif t.startswith('2.'):
        d=local_now().date()
        with conn(db2) as c:
            r=c.execute("SELECT COUNT(*) n,COALESCE(SUM(amount),0) total,COUNT(*) FILTER(WHERE amount=30) p30,COUNT(*) FILTER(WHERE amount=60) p60 FROM payments WHERE status='ACTIVE' AND (verified_at AT TIME ZONE 'Asia/Kolkata')::date=%s",(d,)).fetchone()
            slots=daily_row(c,d)
        bot.reply_to(m,f"Today's confirmed payments: {r['n']}\n₹30 plan: {r['p30']}\n₹60 plan: {r['p60']}\nTotal: ₹{Decimal(r['total']):.2f}\nPhase: {slots['phase']} / {PHASE_LIMITS[slots['phase']]} slots\nUsed: {slots['successful_count']}")
    elif t.startswith('3.'):
        d=local_now().date()
        with conn(db2) as c: daily_row(c,d); c.execute('UPDATE daily_slots SET stopped=TRUE,updated_at=NOW() WHERE slot_date=%s',(d,))
        bot.reply_to(m,'Payments are stopped for today. The stop resets automatically tomorrow (Asia/Kolkata).')
    elif t.startswith('4.'):
        d=local_now().date()
        with conn(db2) as c: r=daily_row(c,d)
        nextp=r['approval_pending']
        if nextp:
            k=types.InlineKeyboardMarkup(); k.row(types.InlineKeyboardButton(f'Approve Phase {nextp} ({PHASE_LIMITS[nextp]} total)',callback_data=f'phase:approve:{nextp}'),types.InlineKeyboardButton('Reject',callback_data=f'phase:reject:{nextp}'))
            bot.send_message(m.chat.id,f"Current phase: {r['phase']}\nPayments today: {r['successful_count']}\nApproval requested for Phase {nextp}, cumulative limit {PHASE_LIMITS[nextp]}.",reply_markup=k)
        else: bot.reply_to(m,f"Current phase: {r['phase']}\nPayments today: {r['successful_count']}\nCurrent limit: {PHASE_LIMITS[r['phase']]}\nNo phase approval is pending.")
    elif t.startswith('5.'):
        with conn(db2) as c: c.execute("INSERT INTO settings(key,value) VALUES('admin_mode','file') ON CONFLICT(key) DO UPDATE SET value='file'")
        bot.reply_to(m,'Send the QR code as a Telegram photo to save its file_id, or send another document to receive its file_id.')

@bot.callback_query_handler(func=lambda q:q.data.startswith('phase:'))
def phase_action(q):
    if not admin(q.from_user.id): bot.answer_callback_query(q.id,'Unauthorized',show_alert=True); return
    _,action,ptext=q.data.split(':'); phase=int(ptext); d=local_now().date()
    with conn(db2) as c:
        r=daily_row(c,d)
        if r['approval_pending']!=phase: bot.answer_callback_query(q.id,'This approval is no longer pending.',show_alert=True); return
        if action=='approve': c.execute('UPDATE daily_slots SET phase=%s,approval_pending=NULL,updated_at=NOW() WHERE slot_date=%s',(phase,d))
        else: c.execute('UPDATE daily_slots SET approval_pending=NULL,stopped=TRUE,updated_at=NOW() WHERE slot_date=%s',(d,))
    bot.answer_callback_query(q.id,'Updated.')
    bot.edit_message_text('Phase approved.' if action=='approve' else 'Phase rejected; payments stopped for today.',q.message.chat.id,q.message.message_id)
    if action=='approve':
        with conn(db2) as c: pending=c.execute("SELECT utr FROM payments WHERE status='PENDING' AND submitted_at>=NOW()-INTERVAL '30 days' ORDER BY submitted_at").fetchall()
        for item in pending: verify_pending_for_utr(item['utr'])

@bot.message_handler(content_types=['document'])
def admin_document(m):
    if not admin(m.from_user.id): reject_media(m); return
    mode=get_setting('admin_mode')
    if mode=='bank':
        try: import_statement(m)
        except Exception as e: log.exception('Statement import failed'); bot.reply_to(m,f'Statement import failed: {e}')
    elif mode=='file': bot.reply_to(m,f'File ID:\n<code>{m.document.file_id}</code>')
    else: bot.reply_to(m,'Choose option 1 or option 5 from the admin menu first.')

@bot.message_handler(content_types=['photo'])
def admin_photo(m):
    if not admin(m.from_user.id): reject_media(m); return
    if get_setting('admin_mode')=='file':
        fid=m.photo[-1].file_id; set_setting('payment_qr_file_id',fid)
        bot.reply_to(m,'QR file_id saved. The bot will reuse this Telegram file_id when showing payment instructions.\n<code>'+fid+'</code>')
    elif get_setting('admin_mode')=='bank':
        try:
            f=bot.get_file(m.photo[-1].file_id); data=bot.download_file(f.file_path)
            rows=parse_statement('statement.jpg',data); inserted=0
            with conn(db1) as c:
                for dt,part,utr,credit,balance in rows:
                    if dt>=local_now().date()-timedelta(days=30):
                        inserted+=c.execute('''INSERT INTO bank_transactions(transaction_date,particular,utr,credit,balance,source_filename) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(utr) DO NOTHING''',(dt,part,utr,credit,balance,'telegram-photo')).rowcount
            with conn(db2) as c: pend=c.execute("SELECT utr FROM payments WHERE status='PENDING'").fetchall()
            for p in pend: verify_pending_for_utr(p['utr'])
            bot.reply_to(m,f'Image statement processed. Rows detected: {len(rows)}. New UTRs: {inserted}. Pending requests rechecked: {len(pend)}.')
        except Exception as e: log.exception('Image statement import failed'); bot.reply_to(m,f'OCR/import failed: {e}')
    else: bot.reply_to(m,'Choose option 5 to upload QR or option 1 to upload a bank statement.')

# -------- MAINTENANCE --------
def maintenance_loop():
    while True:
        try:
            with conn(db1) as c:
                c.execute("DELETE FROM bank_transactions WHERE tran_date < CURRENT_DATE - INTERVAL '30 days'")
            with conn(db2) as c:
                c.execute("UPDATE payments SET status='EXPIRED' WHERE status='PENDING' AND submitted_at < NOW()-INTERVAL '30 days'")
                c.execute('''INSERT INTO expiry_jobs(telegram_id,status) SELECT telegram_id,'PENDING' FROM subscriptions
                  WHERE expires_at<=NOW() ON CONFLICT(telegram_id) DO NOTHING''')
                jobs=c.execute("SELECT telegram_id,attempts FROM expiry_jobs WHERE status IN ('PENDING','RETRY') AND next_attempt<=NOW() ORDER BY next_attempt LIMIT 50 FOR UPDATE SKIP LOCKED").fetchall()
            for j in jobs:
                uid=j['telegram_id']; errors=[]
                for _,cid in ALL_CHANNELS:
                    try:
                        bot.ban_chat_member(cid,uid); bot.unban_chat_member(cid,uid,only_if_banned=True)
                    except Exception as e: errors.append(str(e))
                with conn(db2) as c:
                    if errors: c.execute("UPDATE expiry_jobs SET status='RETRY',attempts=attempts+1,last_error=%s,next_attempt=NOW()+INTERVAL '5 minutes',updated_at=NOW() WHERE telegram_id=%s",('; '.join(errors)[:1000],uid))
                    else:
                        c.execute("UPDATE expiry_jobs SET status='DONE',updated_at=NOW() WHERE telegram_id=%s",(uid,))
                        c.execute('UPDATE subscriptions SET expiry_notified=TRUE WHERE telegram_id=%s',(uid,))
                        c.execute("DELETE FROM expiry_jobs WHERE telegram_id=%s",(uid,))
                if not errors:
                    try: bot.send_message(uid,'Your subscription has expired and channel access has been removed. Use /renew to subscribe again.')
                    except Exception: pass
        except Exception: log.exception('Maintenance loop error')
        time.sleep(CHECK_SECONDS)

@app.get('/')
def root(): return jsonify({'status':'ok','service':'telegram-subscription-bot','channels':len(ALL_CHANNELS)})
@app.get('/health')
def health(): return jsonify({'status':'healthy'}),200

def main():
    init_db(); log.info('Both Neon databases initialized; channels=%s',len(ALL_CHANNELS))
    threading.Thread(target=lambda: app.run(host='0.0.0.0',port=PORT,use_reloader=False),daemon=True).start()
    threading.Thread(target=maintenance_loop,daemon=True).start()
    try: bot.remove_webhook()
    except Exception: log.exception('Webhook cleanup failed')
    log.info('Polling started')
    bot.infinity_polling(timeout=30,long_polling_timeout=30,skip_pending=True,allowed_updates=['message','callback_query'])

if __name__=='__main__': main()
