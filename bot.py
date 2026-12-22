import asyncio
import html
import logging
import os
import random
import csv
import io
import secrets
import time
from datetime import datetime, timedelta

import re

import aiosqlite
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import BufferedInputFile, CallbackQuery, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder
from dotenv import load_dotenv

load_dotenv()
TOKEN = os.getenv("BOT_TOKEN", "")
ADMIN_LIST = [int(i) for i in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if i]
ADMINS = set(ADMIN_LIST)
DB_PATH = os.getenv("DB_PATH", "bot.db")

logging.basicConfig(level=logging.INFO)
DATABASE_URL = os.getenv("DATABASE_URL", "")
LOCK = asyncio.Lock()
LAST = {}

# ----------------------------------------------------------------------------
# Database
# ----------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, username TEXT, name TEXT, joined TEXT, banned INTEGER DEFAULT 0, ref_by INTEGER);
CREATE TABLE IF NOT EXISTS cards(id INTEGER PRIMARY KEY AUTOINCREMENT, number TEXT, holder TEXT, bank TEXT, active INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS orders(
    id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, qty INTEGER, amount INTEGER,
    card_id INTEGER, status TEXT, receipt_chat INTEGER, receipt_msg INTEGER, created TEXT);
CREATE TABLE IF NOT EXISTS tickets(code TEXT PRIMARY KEY, user_id INTEGER, order_id INTEGER, created TEXT);
CREATE TABLE IF NOT EXISTS channels(id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER, title TEXT, link TEXT);
CREATE TABLE IF NOT EXISTS buttons(id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT, content TEXT, sort INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS draws(id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT, created TEXT);
CREATE TABLE IF NOT EXISTS winners(id INTEGER PRIMARY KEY AUTOINCREMENT, draw_id INTEGER, place INTEGER, code TEXT, user_id INTEGER);
"""

DEFAULTS = {
    "bot_name": "جشنواره ۱۰۰ میلیونی",
    "price": "300",  # تومان
    "capacity": "0",  # 0 = نامحدود
    "max_qty": "10",
    "sales_open": "1",
    "force_join": "1",
    "rules": "قوانین هنوز ثبت نشده است.",
    "welcome": "🎉 به <b>{name}</b> خوش آمدید!\n\nاز منوی زیر یکی از گزینه‌ها را انتخاب کنید 👇",
    "label_buy": "🎟 خرید کد قرعه‌کشی",
    "label_codes": "📋 کدهای من",
    "label_rules": "📜 قوانین",
    "label_support": "💬 پشتیبانی",
    "show_buy": "1",
    "show_codes": "1",
    "show_rules": "1",
    "show_support": "1",
    "label_orders": "🧾 سفارش‌های من",
    "label_winners": "🏆 برندگان",
    "label_invite": "🎁 دعوت دوستان",
    "show_orders": "1",
    "show_winners": "1",
    "show_invite": "1",
    "discounts": "",
    "order_ttl": "30",
    "ref_bonus": "0",
    "announce_chat": "",
}
BUILTIN = ("buy", "codes", "orders", "winners", "invite", "rules", "support")


PG_SCHEMA = (
    SCHEMA.replace("INTEGER PRIMARY KEY AUTOINCREMENT", "BIGSERIAL PRIMARY KEY")
    .replace("INTEGER PRIMARY KEY", "BIGINT PRIMARY KEY")
    .replace("INTEGER", "BIGINT")
)
SERIAL_TABLES = {"orders", "cards", "channels", "buttons", "draws", "winners"}


def to_pg(sql):
    n_ = 0

    def repl(_):
        nonlocal n_
        n_ += 1
        return f"${n_}"

    return re.sub(r"\?", repl, sql)


class DB:
    """اگر DATABASE_URL تنظیم باشد از PostgreSQL، وگرنه از SQLite استفاده می‌کند."""

    is_pg = False
    pg = None
    lite = None

    async def connect(self):
        if DATABASE_URL:
            try:
                import asyncpg
            except ImportError:
                raise SystemExit("برای استفاده از PostgreSQL باید asyncpg نصب شود (یا DATABASE_URL را خالی بگذارید).")

            self.pg = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
            self.is_pg = True
            await self.pg.execute(PG_SCHEMA)
            logging.info("Database: PostgreSQL")
        else:
            self.lite = await aiosqlite.connect(DB_PATH)
            self.lite.row_factory = aiosqlite.Row
            await self.lite.executescript(SCHEMA)
            for stmt in (
                "ALTER TABLE users ADD COLUMN banned INTEGER DEFAULT 0",
                "ALTER TABLE users ADD COLUMN ref_by INTEGER",
            ):
                try:
                    await self.lite.execute(stmt)
                except aiosqlite.OperationalError:
                    pass
            await self.lite.commit()
            logging.info("Database: SQLite (%s)", DB_PATH)

    async def fetch(self, sql, args=()):
        if self.is_pg:
            return await self.pg.fetch(to_pg(sql), *args)
        async with self.lite.execute(sql, args) as cur:
            return await cur.fetchall()

    async def run(self, sql, args=()):
        """returns (last_insert_id, affected_rows)"""
        if self.is_pg:
            m = re.match(r"\s*INSERT INTO (\w+)", sql, re.I)
            if m and m.group(1).lower() in SERIAL_TABLES:
                row = await self.pg.fetchrow(to_pg(sql) + " RETURNING id", *args)
                return row["id"], 1
            status = await self.pg.execute(to_pg(sql), *args)
            tail = (status or "").split()[-1:] or ["0"]
            return None, int(tail[0]) if tail[0].isdigit() else 0
        cur = await self.lite.execute(sql, args)
        await self.lite.commit()
        if not sql.lstrip().upper().startswith("INSERT INTO USERS"):
            mark_dirty()
        return cur.lastrowid, cur.rowcount


D = DB()


async def q(sql, args=(), one=False):
    rows = await D.fetch(sql, args)
    if one:
        return rows[0] if rows else None
    return rows


async def x(sql, args=()):
    return (await D.run(sql, args))[0]


async def get(key):
    row = await q("SELECT value FROM settings WHERE key=?", (key,), one=True)
    return row["value"] if row else DEFAULTS.get(key, "")


async def put(key, val):
    await x(
        "INSERT INTO settings(key,value) VALUES(?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(val)),
    )


# ----------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------
FA = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M")


def num(s):
    return (s or "").translate(FA).replace(",", "").replace("،", "").strip()


def n(v):
    return f"{int(v):,}"


def e(s):
    return html.escape(str(s or ""))


async def show(ev, text, kb=None):
    if isinstance(ev, CallbackQuery):
        try:
            await ev.message.edit_text(text, reply_markup=kb)
        except TelegramBadRequest:
            await ev.message.answer(text, reply_markup=kb)
        await ev.answer()
    else:
        await ev.answer(text, reply_markup=kb)


def back_kb(data="home", text="🔙 بازگشت"):
    b = InlineKeyboardBuilder()
    b.button(text=text, callback_data=data)
    return b.as_markup()


async def sales_status():
    """returns (is_open, reason, sold, capacity)"""
    sold = (await q("SELECT COUNT(*) c FROM tickets", one=True))["c"]
    cap = int(await get("capacity") or 0)
    if await get("sales_open") != "1":
        return False, "closed", sold, cap
    if cap and sold >= cap:
        return False, "full", sold, cap
    return True, "open", sold, cap


async def gen_codes(order_id, user_id, count):
    codes = []
    while len(codes) < count:
        code = str(secrets.randbelow(9_000_000) + 1_000_000)
        _, added = await D.run(
            "INSERT INTO tickets(code,user_id,order_id,created) VALUES(?,?,?,?) "
            "ON CONFLICT(code) DO NOTHING",
            (code, user_id, order_id, now()),
        )
        if added:
            codes.append(code)
    return codes


async def main_kb(uid):
    b = InlineKeyboardBuilder()
    for key in BUILTIN:
        if key == "invite" and int(await get("ref_bonus") or 0) == 0:
            continue
        if await get(f"show_{key}") == "1":
            b.button(text=await get(f"label_{key}"), callback_data=f"m:{key}")
    for r in await q("SELECT * FROM buttons ORDER BY sort,id"):
        if r["content"].startswith("http"):
            b.button(text=r["title"], url=r["content"])
        else:
            b.button(text=r["title"], callback_data=f"cb:{r['id']}")
    if uid in ADMINS:
        b.button(text="⚙️ پنل مدیریت", callback_data="adm")
    b.adjust(2)
    return b.as_markup()


async def home(ev):
    name = e(await get("bot_name"))
    text = (await get("welcome")).replace("{name}", name)
    await show(ev, text, await main_kb(ev.from_user.id))


async def missing_channels(bot, uid):
    miss = []
    for ch in await q("SELECT * FROM channels"):
        try:
            m = await bot.get_chat_member(ch["chat_id"], uid)
            if m.status in ("left", "kicked"):
                miss.append(ch)
        except Exception as ex:  # ربات ادمین کانال نیست یا کانال پیدا نشد
            logging.warning("join check failed for %s: %s", ch["chat_id"], ex)
    return miss


async def upsert_user(u):
    await x(
        "INSERT INTO users(id,username,name,joined) VALUES(?,?,?,?) "
        "ON CONFLICT(id) DO UPDATE SET username=excluded.username,name=excluded.name",
        (u.id, u.username, u.full_name, now()),
    )


# ----------------------------------------------------------------------------
# Middleware: forced join
# ----------------------------------------------------------------------------
class JoinMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = data.get("event_from_user")
        if not user:
            return await handler(event, data)
        if user.id not in ADMINS:
            t = time.monotonic()
            if t - LAST.get(user.id, 0) < 0.4:
                if isinstance(event, CallbackQuery):
                    await event.answer()
                return
            LAST[user.id] = t
        await upsert_user(user)
        if isinstance(event, Message) and event.text and event.text.startswith("/start ref_"):
            await bind_ref(user.id, event.text)
        if user.id not in ADMINS:
            row = await q("SELECT banned FROM users WHERE id=?", (user.id,), one=True)
            if row and row["banned"]:
                if isinstance(event, CallbackQuery):
                    await event.answer("⛔ دسترسی شما مسدود شده است.", show_alert=True)
                else:
                    await event.answer("⛔ دسترسی شما مسدود شده است.")
                return
        if user.id in ADMINS or await get("force_join") != "1":
            return await handler(event, data)
        if isinstance(event, CallbackQuery) and event.data == "check_join":
            return await handler(event, data)
        miss = await missing_channels(data["bot"], user.id)
        if not miss:
            return await handler(event, data)
        b = InlineKeyboardBuilder()
        for ch in miss:
            b.button(text=f"📢 {ch['title']}", url=ch["link"])
        b.button(text="✅ عضو شدم", callback_data="check_join")
        b.adjust(1)
        text = "برای استفاده از ربات ابتدا در کانال(های) زیر عضو شوید، سپس دکمه «عضو شدم» را بزنید 👇"
        if isinstance(event, CallbackQuery):
            await event.message.answer(text, reply_markup=b.as_markup())
            await event.answer()
        else:
            await event.answer(text, reply_markup=b.as_markup())


# ----------------------------------------------------------------------------
# States
# ----------------------------------------------------------------------------
class UserFlow(StatesGroup):
    receipt = State()
    support = State()


class AdminInput(StatesGroup):
    value = State()


user = Router()
admin = Router()
user.message.filter(F.chat.type == "private")
admin.message.filter(F.chat.type == "private", F.from_user.id.in_(ADMINS))
admin.callback_query.filter(F.from_user.id.in_(ADMINS))


# ----------------------------------------------------------------------------
# User handlers
# ----------------------------------------------------------------------------
@user.message(CommandStart())
async def start(m: Message, state: FSMContext):
    await state.clear()
    await home(m)


@user.callback_query(F.data == "home")
async def cb_home(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await home(c)


@user.callback_query(F.data == "check_join")
async def cb_check_join(c: CallbackQuery):
    if c.from_user.id not in ADMINS and await missing_channels(c.bot, c.from_user.id):
        return await c.answer("❌ هنوز در همه کانال‌ها عضو نشده‌اید.", show_alert=True)
    await home(c)


@user.callback_query(F.data == "m:rules")
async def cb_rules(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await show(c, await get("rules"), back_kb())


@user.callback_query(F.data.startswith("cb:"))
async def cb_custom(c: CallbackQuery, state: FSMContext):
    await state.clear()
    r = await q("SELECT * FROM buttons WHERE id=?", (int(c.data[3:]),), one=True)
    if not r:
        return await c.answer("این دکمه دیگر وجود ندارد.", show_alert=True)
    await show(c, r["content"], back_kb())


@user.callback_query(F.data == "m:codes")
async def cb_codes(c: CallbackQuery, state: FSMContext):
    await state.clear()
    rows = await q("SELECT code FROM tickets WHERE user_id=? ORDER BY created, code", (c.from_user.id,))
    if not rows:
        text = "شما هنوز کد قرعه‌کشی ندارید."
    else:
        codes = "\n".join(f"<code>{r['code']}</code>" for r in rows[:200])
        text = f"🎟 تعداد کدهای شما: <b>{len(rows)}</b>\n\n{codes}"
    await show(c, text, back_kb())


# ---- خرید ----
@user.callback_query(F.data == "m:buy")
async def cb_buy(c: CallbackQuery, state: FSMContext):
    await state.clear()
    ok, why, sold, cap = await sales_status()
    if not ok:
        msg = (
            "⛔ دریافت وجه فعلاً بسته است."
            if why == "closed"
            else "✅ ظرفیت کدهای قرعه‌کشی تکمیل شد و دریافت وجه بسته شده است."
        )
        return await show(c, msg, back_kb())
    if not await q("SELECT id FROM cards WHERE active=1"):
        return await show(c, "⚠️ در حال حاضر امکان پرداخت وجود ندارد. بعداً تلاش کنید.", back_kb())
    price = int(await get("price"))
    limit = int(await get("max_qty"))
    if cap:
        limit = min(limit, cap - sold)
    b = InlineKeyboardBuilder()
    for i in range(1, limit + 1):
        b.button(text=str(i), callback_data=f"q:{i}")
    b.adjust(5)
    b.row(*back_kb().inline_keyboard[0])
    extra = f"\n📦 کدهای باقی‌مانده: <b>{n(cap - sold)}</b>\n{bar(sold, cap)}" if cap else ""
    tiers = await parse_discounts()
    disc = "".join(f"\n🏷 خرید {a} کد به بالا: <b>{p}% تخفیف</b>" for a, p in tiers)
    text = (
        f"💰 قیمت هر کد: <b>{n(price)}</b> تومان{extra}{disc}\n\n"
        f"تعداد کد مورد نظر را انتخاب کنید (حداکثر {limit}):"
    )
    await show(c, text, b.as_markup())


@user.callback_query(F.data.startswith("q:"))
async def cb_qty(c: CallbackQuery, state: FSMContext):
    qty = int(c.data[2:])
    ok, why, sold, cap = await sales_status()
    limit = int(await get("max_qty"))
    if cap:
        limit = min(limit, cap - sold)
    if not ok or qty < 1 or qty > limit:
        return await c.answer("این تعداد دیگر در دسترس نیست.", show_alert=True)
    cards = await q("SELECT * FROM cards WHERE active=1")
    if not cards:
        return await c.answer("کارتی برای پرداخت فعال نیست.", show_alert=True)
    card = random.choice(cards)
    amount, pct = await calc_amount(qty)
    oid = await x(
        "INSERT INTO orders(user_id,qty,amount,card_id,status,created) VALUES(?,?,?,?,?,?)",
        (c.from_user.id, qty, amount, card["id"], "awaiting_receipt", now()),
    )
    await state.set_state(UserFlow.receipt)
    await state.update_data(oid=oid)
    text = (
        f"🧾 سفارش شماره <b>{oid}</b>\n"
        f"🎟 تعداد کد: <b>{qty}</b>\n"
        f"{f'🏷 تخفیف: <b>{pct}%</b>' + chr(10) if pct else ''}"
        f"💰 مبلغ قابل پرداخت: <code>{amount}</code> تومان ({n(amount)})\n\n"
        f"💳 شماره کارت:\n<code>{e(card['number'])}</code>\n"
        f"👤 به نام: <b>{e(card['holder'])}</b>\n"
        f"🏦 {e(card['bank'])}\n\n"
        "پس از واریز، <b>عکس یا متن رسید</b> را همین‌جا ارسال کنید."
    )
    b = InlineKeyboardBuilder()
    b.button(text="❌ انصراف", callback_data=f"oc:{oid}")
    await show(c, text, b.as_markup())


@user.callback_query(F.data.startswith("oc:"))
async def cb_cancel_order(c: CallbackQuery, state: FSMContext):
    oid = int(c.data[3:])
    await x(
        "UPDATE orders SET status='cancelled' WHERE id=? AND user_id=? AND status='awaiting_receipt'",
        (oid, c.from_user.id),
    )
    await state.clear()
    await home(c)


async def send_review(bot: Bot, oid, admin_ids):
    o = await q("SELECT * FROM orders WHERE id=?", (oid,), one=True)
    u = await q("SELECT * FROM users WHERE id=?", (o["user_id"],), one=True)
    card = await q("SELECT * FROM cards WHERE id=?", (o["card_id"],), one=True)
    uname = f"@{u['username']}" if u and u["username"] else "—"
    info = (
        f"🧾 <b>سفارش #{oid}</b>\n"
        f"👤 <a href='tg://user?id={o['user_id']}'>{e(u['name'] if u else o['user_id'])}</a> ({uname})\n"
        f"🆔 <code>{o['user_id']}</code>\n"
        f"🎟 تعداد: <b>{o['qty']}</b>\n"
        f"💰 مبلغ: <b>{n(o['amount'])}</b> تومان\n"
        f"💳 کارت: <code>{e(card['number']) if card else '-'}</code>\n"
        f"🕒 {o['created']}"
    )
    b = InlineKeyboardBuilder()
    b.button(text="✅ تایید", callback_data=f"ap:{oid}")
    b.button(text="❌ رد", callback_data=f"rj:{oid}")
    for a in admin_ids:
        try:
            m = await bot.send_message(a, info, reply_markup=b.as_markup())
            await bot.copy_message(
                a, o["receipt_chat"], o["receipt_msg"], reply_to_message_id=m.message_id
            )
        except Exception as ex:
            logging.warning("send_review to %s failed: %s", a, ex)


@user.message(UserFlow.receipt, F.photo | F.text | F.document)
async def got_receipt(m: Message, state: FSMContext):
    oid = (await state.get_data()).get("oid")
    o = await q("SELECT * FROM orders WHERE id=?", (oid,), one=True)
    if not o or o["status"] != "awaiting_receipt" or o["user_id"] != m.from_user.id:
        await state.clear()
        if o and o["status"] == "expired":
            await m.answer("⌛ مهلت این سفارش تمام شده است. لطفاً دوباره خرید کنید.")
        return await home(m)
    if m.text and m.text.startswith("/"):
        return
    await x(
        "UPDATE orders SET status='review', receipt_chat=?, receipt_msg=? WHERE id=?",
        (m.chat.id, m.message_id, oid),
    )
    await state.clear()
    await m.answer(
        "✅ رسید شما دریافت شد.\nپس از تایید مدیریت، کدهای قرعه‌کشی برایتان ارسال می‌شود.",
        reply_markup=back_kb("home", "🏠 منوی اصلی"),
    )
    await send_review(m.bot, oid, ADMINS)


# ---- پشتیبانی ----
@user.callback_query(F.data == "m:support")
async def cb_support(c: CallbackQuery, state: FSMContext):
    await state.set_state(UserFlow.support)
    await show(c, "💬 پیام خود را ارسال کنید تا به مدیریت برسد:", back_kb())


@user.message(UserFlow.support)
async def got_support(m: Message, state: FSMContext):
    if m.text and m.text.startswith("/"):
        return
    u = m.from_user
    b = InlineKeyboardBuilder()
    b.button(text="💬 پاسخ", callback_data=f"sr:{u.id}")
    info = (
        f"📩 <b>پیام پشتیبانی</b>\n"
        f"👤 <a href='tg://user?id={u.id}'>{e(u.full_name)}</a> "
        f"(@{e(u.username) if u.username else '—'}) | <code>{u.id}</code>"
    )
    for a in ADMINS:
        try:
            im = await m.bot.send_message(a, info, reply_markup=b.as_markup())
            await m.bot.copy_message(a, m.chat.id, m.message_id, reply_to_message_id=im.message_id)
        except Exception as ex:
            logging.warning("support to %s failed: %s", a, ex)
    await state.clear()
    await m.answer("✅ پیام شما ارسال شد. منتظر پاسخ بمانید.", reply_markup=back_kb("home", "🏠 منوی اصلی"))


# ----------------------------------------------------------------------------
# Admin: orders
# ----------------------------------------------------------------------------
@admin.callback_query(F.data.startswith("ap:"))
async def approve(c: CallbackQuery):
    oid = int(c.data[3:])
    async with LOCK:
        o = await q("SELECT * FROM orders WHERE id=?", (oid,), one=True)
        if not o or o["status"] != "review":
            return await c.answer("این سفارش قبلاً بررسی شده است.", show_alert=True)
        _, _, sold, cap = await sales_status()
        if cap and cap - sold < o["qty"]:
            return await c.answer(
                f"ظرفیت کافی نیست؛ فقط {cap - sold} کد باقی مانده. سفارش را رد کنید.",
                show_alert=True,
            )
        codes = await gen_codes(oid, o["user_id"], o["qty"])
        await x("UPDATE orders SET status='approved' WHERE id=?", (oid,))
    codes_txt = "\n".join(f"<code>{cd}</code>" for cd in codes)
    try:
        await c.bot.send_message(
            o["user_id"],
            f"✅ پرداخت شما تایید شد.\n\n🎟 کدهای قرعه‌کشی شما:\n{codes_txt}\n\nموفق باشید 🍀",
        )
    except Exception as ex:
        logging.warning("notify user failed: %s", ex)
    await after_approve(c.bot, o)
    try:
        await c.message.edit_text(
            c.message.html_text + f"\n\n✅ تایید شد توسط {e(c.from_user.full_name)}", reply_markup=None
        )
    except TelegramBadRequest:
        pass
    await c.answer("تایید شد.")
    if cap and sold + o["qty"] >= cap:
        for a in ADMINS:
            try:
                await c.bot.send_message(a, "🔒 ظرفیت کدها تکمیل شد؛ دریافت وجه به‌صورت خودکار بسته شد.")
            except Exception:
                pass


@admin.callback_query(F.data.startswith("rj:"))
async def reject(c: CallbackQuery, state: FSMContext):
    oid = int(c.data[3:])
    await state.set_state(AdminInput.value)
    await state.update_data(act=f"reject:{oid}")
    await c.message.answer(f"دلیل رد سفارش #{oid} را بنویسید (یا - برای بدون دلیل):")
    await c.answer()


@admin.callback_query(F.data.startswith("sr:"))
async def support_reply(c: CallbackQuery, state: FSMContext):
    uid = int(c.data[3:])
    await state.set_state(AdminInput.value)
    await state.update_data(act=f"reply:{uid}")
    await c.message.answer("پاسخ خود را ارسال کنید (/cancel برای لغو):")
    await c.answer()


# ----------------------------------------------------------------------------
# Admin: panel
# ----------------------------------------------------------------------------
async def admin_panel(ev):
    ok, why, sold, cap = await sales_status()
    status = {"open": "🟢 باز", "closed": "🔴 بسته (دستی)", "full": "🔒 بسته (ظرفیت تکمیل)"}[why]
    pend = (await q("SELECT COUNT(*) c FROM orders WHERE status='review'", one=True))["c"]
    prog = f"\n{bar(sold, cap)}" if cap else ""
    text = (
        "⚙️ <b>پنل مدیریت</b>\n\n"
        f"وضعیت فروش: {status}\n"
        f"💰 قیمت هر کد: <b>{n(await get('price'))}</b> تومان\n"
        f"🎟 فروخته‌شده: <b>{sold}</b> از <b>{cap if cap else 'نامحدود'}</b>{prog}\n"
        f"⏳ سفارش در انتظار: <b>{pend}</b>"
    )
    b = InlineKeyboardBuilder()
    b.button(text="📊 آمار", callback_data="adm:stats")
    b.button(text=f"🧾 در انتظار ({pend})", callback_data="adm:pending")
    b.button(text="🛒 تنظیمات فروش", callback_data="adm:sales")
    b.button(text="🎲 قرعه‌کشی", callback_data="adm:draw")
    b.button(text="👥 کاربران", callback_data="adm:users")
    b.button(text="💳 کارت‌ها", callback_data="adm:cards")
    b.button(text="📢 جوین اجباری", callback_data="adm:ch")
    b.button(text="🔘 دکمه‌ها", callback_data="adm:btns")
    b.button(text="📝 متن‌ها", callback_data="adm:texts")
    b.button(text="🧰 ابزارها", callback_data="adm:tools")
    b.button(text="🏠 منوی کاربر", callback_data="home")
    b.adjust(2)
    await show(ev, text, b.as_markup())


@admin.message(Command("admin"))
async def cmd_admin(m: Message, state: FSMContext):
    await state.clear()
    await admin_panel(m)


@admin.message(Command("cancel"))
async def cmd_cancel(m: Message, state: FSMContext):
    await state.clear()
    await m.answer("لغو شد.", reply_markup=back_kb("adm", "⚙️ پنل مدیریت"))


@admin.callback_query(F.data == "adm")
async def cb_adm(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await admin_panel(c)


@admin.callback_query(F.data == "adm:stats")
async def adm_stats(c: CallbackQuery):
    users = (await q("SELECT COUNT(*) c FROM users", one=True))["c"]
    tickets = (await q("SELECT COUNT(*) c FROM tickets", one=True))["c"]
    rev = (await q("SELECT COALESCE(SUM(amount),0) s FROM orders WHERE status='approved'", one=True))["s"]
    pend = (await q("SELECT COUNT(*) c FROM orders WHERE status='review'", one=True))["c"]
    buyers = (await q("SELECT COUNT(DISTINCT user_id) c FROM tickets", one=True))["c"]
    text = (
        "📊 <b>آمار</b>\n\n"
        f"👥 کاربران: <b>{users}</b>\n"
        f"🛒 خریداران: <b>{buyers}</b>\n"
        f"🎟 کدهای صادرشده: <b>{tickets}</b>\n"
        f"💵 مجموع درآمد تاییدشده: <b>{n(rev)}</b> تومان\n"
        f"⏳ سفارش در انتظار: <b>{pend}</b>"
    )
    await show(c, text, back_kb("adm"))


@admin.callback_query(F.data == "adm:pending")
async def adm_pending(c: CallbackQuery):
    rows = await q("SELECT id FROM orders WHERE status='review' ORDER BY id LIMIT 15")
    if not rows:
        return await c.answer("سفارشی در انتظار نیست.", show_alert=True)
    await c.answer()
    for r in rows:
        await send_review(c.bot, r["id"], [c.from_user.id])


PROMPTS = {
    "price": "قیمت هر کد را به تومان (فقط عدد) ارسال کنید:",
    "capacity": "تعداد کل کدهای قرعه‌کشی را ارسال کنید.\nوقتی فروش به این تعداد برسد، دریافت وجه خودکار بسته می‌شود.\n(۰ = نامحدود)",
    "max_qty": "سقف تعداد خرید در هر سفارش را ارسال کنید:",
    "rules": "متن قوانین را ارسال کنید:",
    "bot_name": "نام جدید ربات را ارسال کنید:",
    "welcome": "متن خوش‌آمدگویی را ارسال کنید.\nبرای نمایش نام ربات از {name} استفاده کنید.",
    "broadcast": "پیام همگانی را ارسال کنید (متن، عکس، ویدیو و ...):",
    "card_add": "اطلاعات کارت را در یک پیام و با این قالب بفرستید:\n\n<code>شماره کارت | نام صاحب حساب | نام بانک</code>",
    "ch_add": "یوزرنیم کانال (مثل @mychannel) یا آیدی عددی را بفرستید.\n⚠️ ربات باید در کانال ادمین باشد.",
    "btn_add": "با این قالب بفرستید:\n\n<code>عنوان دکمه | متن پاسخ</code>\n\nاگر به‌جای متن، لینک (http...) بگذارید، دکمه لینکی می‌شود.",
}
for _k in BUILTIN:
    PROMPTS[f"label_{_k}"] = "متن جدید دکمه را ارسال کنید:"


@admin.callback_query(F.data.startswith("adm:ask:"))
async def adm_ask(c: CallbackQuery, state: FSMContext):
    key = c.data[8:]
    await state.set_state(AdminInput.value)
    await state.update_data(act=key)
    cur = ""
    if key in DEFAULTS and key not in ("rules", "welcome"):
        cur = f"\n\nمقدار فعلی: <b>{e(await get(key))}</b>"
    await c.message.answer(f"{PROMPTS[key]}{cur}\n\n(برای لغو: /cancel)")
    await c.answer()


@admin.callback_query(F.data.startswith("adm:toggle:"))
async def adm_toggle(c: CallbackQuery):
    key = c.data[11:]
    await put(key, "0" if await get(key) == "1" else "1")
    if key == "force_join":
        return await adm_channels(c)
    await adm_sales(c)


# ---- cards ----
@admin.callback_query(F.data == "adm:cards")
async def adm_cards(c: CallbackQuery):
    rows = await q("SELECT * FROM cards")
    b = InlineKeyboardBuilder()
    lines = []
    for r in rows:
        last = r["number"][-4:]
        lines.append(f"{'🟢' if r['active'] else '⚪️'} <code>{e(r['number'])}</code> — {e(r['holder'])} ({e(r['bank'])})")
        b.button(text=f"{'🟢' if r['active'] else '⚪️'} {last}", callback_data=f"cd:t:{r['id']}")
        b.button(text=f"🗑 {last}", callback_data=f"cd:d:{r['id']}")
    b.button(text="➕ افزودن کارت", callback_data="adm:ask:card_add")
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(*([2] * len(rows)), 1, 1)
    text = "💳 <b>مدیریت کارت‌ها</b>\n(کارت فعال به‌صورت تصادفی به کاربران نمایش داده می‌شود)\n\n"
    text += "\n".join(lines) if lines else "هیچ کارتی ثبت نشده."
    await show(c, text, b.as_markup())


@admin.callback_query(F.data.startswith("cd:"))
async def card_action(c: CallbackQuery):
    _, act, cid = c.data.split(":")
    if act == "t":
        await x("UPDATE cards SET active=1-active WHERE id=?", (int(cid),))
    else:
        await x("DELETE FROM cards WHERE id=?", (int(cid),))
    await adm_cards(c)


# ---- channels ----
@admin.callback_query(F.data == "adm:ch")
async def adm_channels(c: CallbackQuery):
    rows = await q("SELECT * FROM channels")
    on = await get("force_join") == "1"
    b = InlineKeyboardBuilder()
    for r in rows:
        b.button(text=f"🗑 {r['title']}", callback_data=f"ch:d:{r['id']}")
    b.button(text="➕ افزودن کانال", callback_data="adm:ask:ch_add")
    b.button(text="🔴 غیرفعال کردن جوین اجباری" if on else "🟢 فعال کردن جوین اجباری", callback_data="adm:toggle:force_join")
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(1)
    text = f"📢 <b>جوین اجباری</b>: {'🟢 فعال' if on else '🔴 غیرفعال'}\n\n"
    text += "\n".join(f"• {e(r['title'])}" for r in rows) if rows else "کانالی ثبت نشده."
    await show(c, text, b.as_markup())


@admin.callback_query(F.data.startswith("ch:d:"))
async def ch_delete(c: CallbackQuery):
    await x("DELETE FROM channels WHERE id=?", (int(c.data[5:]),))
    await adm_channels(c)


# ---- buttons ----
@admin.callback_query(F.data == "adm:btns")
async def adm_buttons(c: CallbackQuery):
    b = InlineKeyboardBuilder()
    for k in BUILTIN:
        shown = await get(f"show_{k}") == "1"
        b.button(text=f"{'👁' if shown else '🚫'} {await get(f'label_{k}')}", callback_data=f"bt:show:{k}")
        b.button(text="✏️ تغییر نام", callback_data=f"adm:ask:label_{k}")
    custom = await q("SELECT * FROM buttons ORDER BY sort,id")
    for r in custom:
        b.button(text=f"🗑 {r['title']}", callback_data=f"bt:del:{r['id']}")
    b.button(text="➕ افزودن دکمه جدید", callback_data="adm:ask:btn_add")
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(*([2] * len(BUILTIN)), *([1] * len(custom)), 1, 1)
    text = (
        "🔘 <b>مدیریت دکمه‌ها</b>\n\n"
        "👁/🚫 = نمایش یا مخفی کردن دکمه‌های پیش‌فرض\n"
        "🗑 = حذف دکمه‌های اختصاصی شما"
    )
    await show(c, text, b.as_markup())


@admin.callback_query(F.data.startswith("bt:"))
async def btn_action(c: CallbackQuery):
    _, act, key = c.data.split(":")
    if act == "show":
        await put(f"show_{key}", "0" if await get(f"show_{key}") == "1" else "1")
    else:
        await x("DELETE FROM buttons WHERE id=?", (int(key),))
    await adm_buttons(c)


# ---- generic text input ----
@admin.message(AdminInput.value)
async def admin_value(m: Message, state: FSMContext, bot: Bot):
    act = (await state.get_data()).get("act", "")
    txt = (m.text or "").strip()
    done = back_kb("adm", "⚙️ پنل مدیریت")

    if act in ("price", "capacity", "max_qty"):
        v = num(txt)
        if not v.isdigit() or (act in ("price", "max_qty") and int(v) < 1):
            return await m.answer("❌ یک عدد معتبر ارسال کنید.")
        await put(act, int(v))
        await m.answer("✅ ذخیره شد.", reply_markup=done)

    elif act in ("rules", "welcome"):
        if not m.text:
            return await m.answer("❌ فقط متن ارسال کنید.")
        await put(act, m.html_text)
        await m.answer("✅ ذخیره شد.", reply_markup=done)

    elif act == "bot_name" or act.startswith("label_"):
        if not txt:
            return await m.answer("❌ متن خالی است.")
        await put(act, txt)
        await m.answer("✅ ذخیره شد.", reply_markup=done)

    elif act == "card_add":
        added = 0
        for line in txt.splitlines():
            parts = [p.strip() for p in line.split("|")]
            if len(parts) >= 2 and num(parts[0]).replace(" ", "").isdigit():
                number = num(parts[0]).replace(" ", "")
                await x(
                    "INSERT INTO cards(number,holder,bank) VALUES(?,?,?)",
                    (number, parts[1], parts[2] if len(parts) > 2 else ""),
                )
                added += 1
        if not added:
            return await m.answer("❌ قالب اشتباه است. مثال:\n<code>6037991234567890 | علی رضایی | ملی</code>")
        await m.answer(f"✅ {added} کارت اضافه شد.", reply_markup=done)

    elif act == "ch_add":
        ref = txt if txt.startswith("@") else num(txt)
        try:
            chat = await bot.get_chat(ref if ref.startswith("@") else int(ref))
            link = f"https://t.me/{chat.username}" if chat.username else await bot.export_chat_invite_link(chat.id)
        except Exception as ex:
            return await m.answer(f"❌ کانال پیدا نشد یا ربات ادمین نیست.\n<code>{e(ex)}</code>")
        await x("INSERT INTO channels(chat_id,title,link) VALUES(?,?,?)", (chat.id, chat.title, link))
        await m.answer(f"✅ کانال «{e(chat.title)}» اضافه شد.", reply_markup=done)

    elif act == "btn_add":
        if "|" not in txt:
            return await m.answer("❌ قالب اشتباه است: <code>عنوان | متن</code>")
        title, content = [p.strip() for p in txt.split("|", 1)]
        await x("INSERT INTO buttons(title,content) VALUES(?,?)", (title, m.html_text.split("|", 1)[1].strip()))
        await m.answer("✅ دکمه اضافه شد.", reply_markup=done)

    elif act == "broadcast":
        ids = [r["id"] for r in await q("SELECT id FROM users")]
        ok = fail = 0
        await m.answer(f"⏳ در حال ارسال به {len(ids)} کاربر...")
        for uid in ids:
            try:
                await bot.copy_message(uid, m.chat.id, m.message_id)
                ok += 1
            except Exception:
                fail += 1
            await asyncio.sleep(0.05)
        await m.answer(f"✅ ارسال شد: {ok}\n❌ ناموفق: {fail}", reply_markup=done)

    elif act in ("order_ttl", "ref_bonus"):
        v = num(txt)
        if not v.isdigit():
            return await m.answer("❌ یک عدد معتبر ارسال کنید.")
        await put(act, int(v))
        await m.answer("✅ ذخیره شد.", reply_markup=done)

    elif act == "discounts":
        tiers = []
        if txt != "-":
            for part in txt.translate(FA).replace("،", ",").split(","):
                a_, _, p_ = part.strip().partition(":")
                if not (a_.isdigit() and p_.isdigit() and int(a_) >= 2 and 0 < int(p_) <= 90):
                    return await m.answer("❌ قالب اشتباه است. مثال: <code>3:5,5:10,10:15</code>")
                tiers.append(f"{int(a_)}:{int(p_)}")
        await put("discounts", ",".join(tiers))
        await m.answer("✅ ذخیره شد.", reply_markup=done)

    elif act == "announce_chat":
        if txt == "-":
            await put(act, "")
        else:
            ref = txt if txt.startswith("@") else num(txt)
            try:
                chat = await bot.get_chat(ref if ref.startswith("@") else int(ref))
                await bot.send_message(chat.id, "✅ کانال اعلان‌های ربات تنظیم شد.")
            except Exception as ex:
                return await m.answer(f"❌ کانال پیدا نشد یا ربات ادمین نیست.\n<code>{e(ex)}</code>")
            await put(act, chat.id)
        await m.answer("✅ ذخیره شد.", reply_markup=done)

    elif act == "find_code":
        r = await q(
            "SELECT t.code,t.user_id,t.created,u.name,u.username FROM tickets t "
            "LEFT JOIN users u ON u.id=t.user_id WHERE t.code=?",
            (num(txt),), one=True,
        )
        if not r:
            await m.answer("❌ کدی با این شماره پیدا نشد.", reply_markup=done)
        else:
            await m.answer(
                f"🎟 کد <code>{r['code']}</code>\n"
                f"👤 <a href='tg://user?id={r['user_id']}'>{e(r['name'])}</a> (@{e(r['username']) or '—'})\n"
                f"🆔 <code>{r['user_id']}</code>\n🕒 {r['created']}",
                reply_markup=done,
            )

    elif act == "user_find":
        key = txt.lstrip("@")
        if num(key).isdigit():
            row = await q("SELECT id FROM users WHERE id=?", (int(num(key)),), one=True)
        else:
            row = await q("SELECT id FROM users WHERE username=?", (key,), one=True)
        if not row:
            return await m.answer("❌ کاربر پیدا نشد.")
        card_text, card_kb = await user_card(row["id"])
        await m.answer(card_text, reply_markup=card_kb)

    elif act.startswith("gift:"):
        uid = int(act.split(":")[1])
        v = num(txt)
        if not v.isdigit() or int(v) < 1:
            return await m.answer("❌ یک عدد معتبر ارسال کنید.")
        codes = await grant_codes(uid, int(v))
        if not codes:
            await m.answer("❌ ظرفیت کدها تکمیل است.", reply_markup=done)
        else:
            codes_txt = "\n".join(f"<code>{cd}</code>" for cd in codes)
            try:
                await bot.send_message(uid, f"🎁 مدیریت {len(codes)} کد هدیه برای شما صادر کرد:\n{codes_txt}")
            except Exception:
                pass
            await m.answer(f"✅ {len(codes)} کد صادر و برای کاربر ارسال شد.", reply_markup=done)

    elif act == "draw_new":
        title, _, cnt = txt.partition("|")
        cnt = num(cnt) or "1"
        if not title.strip() or not cnt.isdigit() or int(cnt) < 1:
            return await m.answer("❌ قالب اشتباه است. مثال: <code>مرحله اول | 3</code>")
        if not (await q("SELECT 1 FROM tickets LIMIT 1", one=True)):
            await state.clear()
            return await m.answer("❌ هنوز هیچ کدی صادر نشده است.", reply_markup=done)
        did = await run_draw(title.strip(), int(cnt))
        kb_ = InlineKeyboardBuilder()
        kb_.button(text="📣 ارسال به کانال", callback_data=f"dr:pub:{did}")
        kb_.button(text="📨 اطلاع به برندگان", callback_data=f"dr:dm:{did}")
        kb_.button(text="🔙 پنل", callback_data="adm")
        kb_.adjust(1)
        await m.answer(await winners_text(did, full=True), reply_markup=kb_.as_markup())

    elif act.startswith("reject:"):
        oid = int(act.split(":")[1])
        o = await q("SELECT * FROM orders WHERE id=?", (oid,), one=True)
        if not o or o["status"] != "review":
            await state.clear()
            return await m.answer("این سفارش قبلاً بررسی شده.", reply_markup=done)
        await x("UPDATE orders SET status='rejected' WHERE id=?", (oid,))
        reason = "" if txt == "-" else f"\n\nدلیل: {e(txt)}"
        try:
            await bot.send_message(o["user_id"], f"❌ پرداخت سفارش #{oid} تایید نشد.{reason}\n\nدر صورت نیاز با پشتیبانی در ارتباط باشید.")
        except Exception:
            pass
        await m.answer(f"❌ سفارش #{oid} رد شد.", reply_markup=done)

    elif act.startswith("reply:"):
        uid = int(act.split(":")[1])
        try:
            await bot.send_message(uid, "📩 <b>پاسخ پشتیبانی:</b>")
            await bot.copy_message(uid, m.chat.id, m.message_id)
            await m.answer("✅ پاسخ ارسال شد.", reply_markup=done)
        except Exception:
            await m.answer("❌ ارسال به کاربر ممکن نشد.", reply_markup=done)

    await state.clear()


# ----------------------------------------------------------------------------
# Extras: referral, discounts, draw, users, tools, background jobs
# ----------------------------------------------------------------------------
PROMPTS.update({
    "discounts": "تخفیف پلکانی را با قالب «تعداد:درصد» و با کاما بفرستید. مثال:\n<code>3:5,5:10,10:15</code>\n(۳ کد به بالا ۵٪، ۵ کد ۱۰٪، ۱۰ کد ۱۵٪)\nبرای حذف تخفیف: -",
    "order_ttl": "مهلت ارسال رسید (به دقیقه) را بفرستید. بعد از آن سفارش خودکار منقضی می‌شود. (۰ = بدون انقضا)",
    "ref_bonus": "تعداد کد هدیه برای دعوت‌کننده، به ازای اولین خرید هر دعوت‌شده را بفرستید. (۰ = غیرفعال)",
    "announce_chat": "یوزرنیم یا آیدی کانال اعلان‌ها (پست خریدها و برندگان) را بفرستید. ربات باید ادمین کانال باشد.\nبرای غیرفعال‌سازی: -",
    "find_code": "کد قرعه‌کشی را بفرستید تا صاحبش را ببینید:",
    "user_find": "آیدی عددی یا یوزرنیم کاربر را بفرستید:",
    "draw_new": "قالب: <code>عنوان | تعداد برنده</code>\nمثال: <code>قرعه‌کشی مرحله اول | 3</code>\nهر کاربر فقط یک‌بار می‌تواند برنده شود (شانس هر نفر به نسبت تعداد کدهایش است).",
})


async def bind_ref(uid, text):
    try:
        ref = int(text.split("ref_", 1)[1].split()[0])
    except (ValueError, IndexError):
        return
    if ref == uid or not await q("SELECT 1 FROM users WHERE id=?", (ref,), one=True):
        return
    await x(
        "UPDATE users SET ref_by=? WHERE id=? AND ref_by IS NULL "
        "AND NOT EXISTS (SELECT 1 FROM tickets WHERE user_id=?)",
        (ref, uid, uid),
    )


def bar(sold, cap, width=10):
    if not cap:
        return ""
    filled = min(width, int(sold / cap * width))
    return "▓" * filled + "░" * (width - filled) + f" {min(100, int(sold / cap * 100))}%"


def mask(name):
    return (name or "کاربر").strip()[:2] + "***"


async def parse_discounts():
    tiers = []
    for part in (await get("discounts")).split(","):
        a_, _, p_ = part.partition(":")
        if a_.strip().isdigit() and p_.strip().isdigit():
            tiers.append((int(a_), int(p_)))
    return sorted(tiers)


async def calc_amount(qty):
    total = int(await get("price")) * qty
    pct = 0
    for need, p in await parse_discounts():
        if qty >= need:
            pct = p
    return total * (100 - pct) // 100, pct


async def grant_codes(uid, count, order_id=0):
    """صدور کد رایگان (هدیه/رفرال) با رعایت ظرفیت"""
    async with LOCK:
        _, _, sold, cap = await sales_status()
        if cap:
            count = min(count, cap - sold)
        if count <= 0:
            return []
        return await gen_codes(order_id, uid, count)


async def announce(bot, text):
    chat = await get("announce_chat")
    if not chat:
        return
    try:
        await bot.send_message(int(chat) if chat.lstrip("-").isdigit() else chat, text)
    except Exception as ex:
        logging.warning("announce failed: %s", ex)


async def after_approve(bot, o):
    u = await q("SELECT * FROM users WHERE id=?", (o["user_id"],), one=True)
    bonus = int(await get("ref_bonus") or 0)
    if bonus and u and u["ref_by"]:
        cnt = (await q(
            "SELECT COUNT(*) c FROM orders WHERE user_id=? AND status='approved'", (u["id"],), one=True
        ))["c"]
        if cnt == 1:  # اولین خرید تاییدشده
            codes = await grant_codes(u["ref_by"], bonus)
            if codes:
                codes_txt = "\n".join(f"<code>{cd}</code>" for cd in codes)
                try:
                    await bot.send_message(
                        u["ref_by"],
                        f"🎁 یکی از دوستان دعوت‌شده‌ات اولین خریدش را انجام داد!\nکدهای هدیه تو:\n{codes_txt}",
                    )
                except Exception:
                    pass
    _, _, sold, cap = await sales_status()
    msg = f"🎉 {e(mask(u['name'] if u else ''))} تعداد <b>{o['qty']}</b> کد خرید!"
    if cap:
        msg += f"\n{bar(sold, cap)}  ({sold}/{cap})"
    await announce(bot, msg)
    if cap and sold >= cap:
        await announce(bot, "🔒 ظرفیت کدها تکمیل شد و دریافت وجه بسته شد. منتظر نتیجه قرعه‌کشی باشید 🎲")


async def winners_text(draw_id=None, full=False):
    if draw_id:
        d = await q("SELECT * FROM draws WHERE id=?", (draw_id,), one=True)
    else:
        d = await q("SELECT * FROM draws ORDER BY id DESC LIMIT 1", one=True)
    if not d:
        return None
    rows = await q(
        "SELECT w.place, w.code, w.user_id, u.name FROM winners w "
        "LEFT JOIN users u ON u.id=w.user_id WHERE w.draw_id=? ORDER BY w.place",
        (d["id"],),
    )
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    lines = []
    for r in rows:
        who = f"{e(r['name'])} (<code>{r['user_id']}</code>)" if full else e(mask(r["name"]))
        lines.append(f"{medals.get(r['place'], str(r['place']) + '.')} {who} — کد <code>{r['code']}</code>")
    return f"🏆 <b>{e(d['title'])}</b>\n📅 {d['created']}\n\n" + "\n".join(lines)


async def run_draw(title, count):
    rows = await q("SELECT code, user_id FROM tickets")
    pool = [(r["code"], r["user_id"]) for r in rows]
    random.SystemRandom().shuffle(pool)
    picked, seen = [], set()
    for code, uid in pool:
        if uid in seen:
            continue
        seen.add(uid)
        picked.append((code, uid))
        if len(picked) == count:
            break
    did = await x("INSERT INTO draws(title,created) VALUES(?,?)", (title, now()))
    for i, (code, uid) in enumerate(picked, 1):
        await x(
            "INSERT INTO winners(draw_id,place,code,user_id) VALUES(?,?,?,?)", (did, i, code, uid)
        )
    return did


async def user_card(uid):
    u = await q("SELECT * FROM users WHERE id=?", (uid,), one=True)
    tk = (await q("SELECT COUNT(*) c FROM tickets WHERE user_id=?", (uid,), one=True))["c"]
    paid = (await q(
        "SELECT COALESCE(SUM(amount),0) s FROM orders WHERE user_id=? AND status='approved'", (uid,), one=True
    ))["s"]
    refs = (await q("SELECT COUNT(*) c FROM users WHERE ref_by=?", (uid,), one=True))["c"]
    uname = f"@{e(u['username'])}" if u["username"] else "—"
    text = (
        f"👤 <a href='tg://user?id={uid}'>{e(u['name'])}</a> ({uname})\n"
        f"🆔 <code>{uid}</code>\n📅 عضویت: {u['joined']}\n"
        f"🎟 کدها: <b>{tk}</b>\n💵 مجموع پرداخت: <b>{n(paid)}</b> تومان\n"
        f"👥 دعوت‌شده‌ها: <b>{refs}</b>\n"
        f"وضعیت: {'🚫 مسدود' if u['banned'] else '✅ آزاد'}"
    )
    b = InlineKeyboardBuilder()
    b.button(text="✅ رفع مسدودی" if u["banned"] else "🚫 مسدود کردن", callback_data=f"us:b:{uid}")
    b.button(text="🎁 اهدای کد", callback_data=f"us:g:{uid}")
    b.button(text="🔙 بازگشت", callback_data="adm:users")
    b.adjust(2, 1)
    return text, b.as_markup()


def csv_file(header, rows, filename):
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows(rows)
    return BufferedInputFile(buf.getvalue().encode("utf-8-sig"), filename=filename)


async def send_exports(bot, chat_id):
    t = await q(
        "SELECT t.code,t.user_id,u.name,u.username,t.order_id,t.created FROM tickets t "
        "LEFT JOIN users u ON u.id=t.user_id ORDER BY t.created, t.code"
    )
    o = await q("SELECT id,user_id,qty,amount,status,created FROM orders ORDER BY id")
    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    await bot.send_document(
        chat_id,
        csv_file(["code", "user_id", "name", "username", "order_id", "created"], [tuple(r) for r in t], f"tickets-{stamp}.csv"),
    )
    await bot.send_document(
        chat_id,
        csv_file(["id", "user_id", "qty", "amount", "status", "created"], [tuple(r) for r in o], f"orders-{stamp}.csv"),
    )


async def send_backup(bot, ids):
    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    if D.is_pg:  # PostgreSQL: پشتیبان به‌صورت فایل‌های CSV
        u = await q("SELECT id,username,name,joined,banned,ref_by FROM users ORDER BY joined")
        doc = csv_file(["id", "username", "name", "joined", "banned", "ref_by"], [tuple(r) for r in u], f"users-{stamp}.csv")
        for a in ids:
            try:
                await bot.send_document(a, doc, caption="💾 پشتیبان کاربران (CSV)")
                await send_exports(bot, a)
            except Exception as ex:
                logging.warning("backup to %s failed: %s", a, ex)
        return
    tmp = f"{DB_PATH}.bak"
    if os.path.exists(tmp):
        os.remove(tmp)
    await D.lite.commit()
    await D.lite.execute(f"VACUUM INTO '{tmp.replace(chr(39), chr(39) * 2)}'")
    with open(tmp, "rb") as f:
        data = f.read()
    os.remove(tmp)
    for a in ids:
        try:
            await bot.send_document(a, BufferedInputFile(data, filename=f"backup-{stamp}.db"), caption="💾 بکاپ دیتابیس")
        except Exception as ex:
            logging.warning("backup to %s failed: %s", a, ex)


async def expire_loop(bot):
    while True:
        await asyncio.sleep(60)
        try:
            ttl = int(await get("order_ttl") or 0)
            if ttl <= 0:
                continue
            cutoff = (datetime.now() - timedelta(minutes=ttl)).strftime("%Y-%m-%d %H:%M")
            rows = await q("SELECT id,user_id FROM orders WHERE status='awaiting_receipt' AND created<?", (cutoff,))
            for r in rows:
                await x("UPDATE orders SET status='expired' WHERE id=?", (r["id"],))
                try:
                    await bot.send_message(
                        r["user_id"],
                        f"⌛ سفارش #{r['id']} به دلیل ارسال نشدن رسید منقضی شد. در صورت تمایل دوباره خرید کنید.",
                    )
                except Exception:
                    pass
        except Exception as ex:
            logging.warning("expire_loop: %s", ex)


async def backup_loop(bot):
    while True:
        await asyncio.sleep(24 * 3600)
        try:
            await send_backup(bot, ADMINS)
        except Exception as ex:
            logging.warning("backup_loop: %s", ex)


# ---- user: orders / winners / invite ----
@user.callback_query(F.data == "m:orders")
async def cb_orders(c: CallbackQuery, state: FSMContext):
    await state.clear()
    rows = await q("SELECT * FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 10", (c.from_user.id,))
    names = {
        "awaiting_receipt": "⏳ منتظر رسید", "review": "🔎 در حال بررسی", "approved": "✅ تایید شد",
        "rejected": "❌ رد شد", "cancelled": "🚫 لغو شد", "expired": "⌛ منقضی",
    }
    if rows:
        lines = [f"#{r['id']} | {r['qty']} کد | {n(r['amount'])} تومان | {names.get(r['status'], r['status'])}" for r in rows]
        text = "🧾 <b>آخرین سفارش‌های شما</b>\n\n" + "\n".join(lines)
    else:
        text = "هنوز سفارشی ثبت نکرده‌اید."
    await show(c, text, back_kb())


@user.callback_query(F.data == "m:winners")
async def cb_winners(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await show(c, await winners_text() or "🏆 هنوز قرعه‌کشی‌ای انجام نشده است.", back_kb())


@user.callback_query(F.data == "m:invite")
async def cb_invite(c: CallbackQuery, state: FSMContext):
    await state.clear()
    me = await c.bot.get_me()
    link = f"https://t.me/{me.username}?start=ref_{c.from_user.id}"
    bonus = int(await get("ref_bonus") or 0)
    cnt = (await q("SELECT COUNT(*) c FROM users WHERE ref_by=?", (c.from_user.id,), one=True))["c"]
    text = (
        "🎁 <b>دوستانت را دعوت کن!</b>\n\n"
        f"به ازای <b>اولین خرید</b> هر دوستی که با لینک تو وارد شود، <b>{bonus}</b> کد رایگان هدیه می‌گیری.\n\n"
        f"🔗 لینک اختصاصی تو:\n<code>{link}</code>\n\n👥 دعوت‌شده‌ها: <b>{cnt}</b>"
    )
    await show(c, text, back_kb())


# ---- admin: sub panels ----
@admin.callback_query(F.data == "adm:sales")
async def adm_sales(c: CallbackQuery):
    open_flag = await get("sales_open") == "1"
    disc = await get("discounts") or "ندارد"
    cap = int(await get("capacity") or 0)
    text = (
        "🛒 <b>تنظیمات فروش</b>\n\n"
        f"💰 قیمت هر کد: <b>{n(await get('price'))}</b> تومان\n"
        f"🎟 ظرفیت: <b>{cap if cap else 'نامحدود'}</b>\n"
        f"🔢 سقف خرید هر سفارش: <b>{await get('max_qty')}</b>\n"
        f"🏷 تخفیف پلکانی: <b>{e(disc)}</b>\n"
        f"⌛ مهلت ارسال رسید: <b>{await get('order_ttl')}</b> دقیقه\n"
        f"🎁 پاداش دعوت: <b>{await get('ref_bonus')}</b> کد\n"
        f"📣 کانال اعلان: <b>{e(await get('announce_chat') or 'تنظیم نشده')}</b>"
    )
    b = InlineKeyboardBuilder()
    for label, key in (
        ("💰 قیمت کد", "price"), ("🎟 ظرفیت قرعه", "capacity"), ("🔢 سقف خرید", "max_qty"),
        ("🏷 تخفیف پلکانی", "discounts"), ("⌛ مهلت رسید", "order_ttl"),
        ("🎁 پاداش دعوت", "ref_bonus"), ("📣 کانال اعلان", "announce_chat"),
    ):
        b.button(text=label, callback_data=f"adm:ask:{key}")
    b.button(
        text="🔴 بستن فروش" if open_flag else "🟢 باز کردن فروش",
        callback_data="adm:toggle:sales_open",
    )
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(2)
    await show(c, text, b.as_markup())


@admin.callback_query(F.data == "adm:texts")
async def adm_texts(c: CallbackQuery):
    b = InlineKeyboardBuilder()
    b.button(text="📜 قوانین", callback_data="adm:ask:rules")
    b.button(text="✏️ نام ربات", callback_data="adm:ask:bot_name")
    b.button(text="👋 متن خوش‌آمد", callback_data="adm:ask:welcome")
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(1)
    await show(c, "📝 <b>متن‌ها</b>", b.as_markup())


@admin.callback_query(F.data == "adm:tools")
async def adm_tools(c: CallbackQuery):
    b = InlineKeyboardBuilder()
    b.button(text="📤 خروجی CSV", callback_data="adm:export")
    b.button(text="💾 بکاپ دیتابیس", callback_data="adm:backup")
    b.button(text="🔎 جستجوی کد", callback_data="adm:ask:find_code")
    b.button(text="📣 پیام همگانی", callback_data="adm:ask:broadcast")
    b.button(text="🔄 شروع دور جدید", callback_data="adm:round")
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(2)
    await show(c, "🧰 <b>ابزارها</b>\n\n(بکاپ خودکار هر ۲۴ ساعت برای ادمین‌ها ارسال می‌شود)", b.as_markup())


@admin.callback_query(F.data == "adm:export")
async def adm_export(c: CallbackQuery):
    await c.answer("در حال ارسال...")
    await send_exports(c.bot, c.from_user.id)


@admin.callback_query(F.data == "adm:backup")
async def adm_backup(c: CallbackQuery):
    await c.answer("در حال ارسال...")
    await send_backup(c.bot, [c.from_user.id])


@admin.callback_query(F.data == "adm:round")
async def adm_round(c: CallbackQuery):
    b = InlineKeyboardBuilder()
    b.button(text="✅ بله، پاک کن", callback_data="adm:round:yes")
    b.button(text="❌ انصراف", callback_data="adm:tools")
    b.adjust(1)
    text = (
        "⚠️ <b>شروع دور جدید</b>\n\n"
        "همه کدها، سفارش‌ها و نتایج قرعه‌کشی پاک می‌شود.\n"
        "کاربران، کارت‌ها و تنظیمات می‌مانند.\n"
        "قبل از پاک‌سازی، بکاپ و خروجی CSV برای شما ارسال می‌شود.\n\nمطمئنی؟"
    )
    await show(c, text, b.as_markup())


@admin.callback_query(F.data == "adm:round:yes")
async def adm_round_yes(c: CallbackQuery):
    await c.answer("در حال انجام...")
    await send_backup(c.bot, [c.from_user.id])
    await send_exports(c.bot, c.from_user.id)
    async with LOCK:
        for t in ("tickets", "orders", "winners", "draws"):
            await D.run(f"DELETE FROM {t}")
    await show(c, "✅ دور جدید شروع شد.", back_kb("adm", "⚙️ پنل مدیریت"))


# ---- admin: users ----
@admin.callback_query(F.data == "adm:users")
async def adm_users(c: CallbackQuery):
    total = (await q("SELECT COUNT(*) c FROM users", one=True))["c"]
    banned = (await q("SELECT COUNT(*) c FROM users WHERE banned=1", one=True))["c"]
    today = (await q("SELECT COUNT(*) c FROM users WHERE joined LIKE ?", (datetime.now().strftime("%Y-%m-%d") + "%",), one=True))["c"]
    b = InlineKeyboardBuilder()
    b.button(text="🔎 جستجوی کاربر", callback_data="adm:ask:user_find")
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(1)
    await show(c, f"👥 <b>کاربران</b>\n\nکل: <b>{total}</b>\nعضو امروز: <b>{today}</b>\nمسدود: <b>{banned}</b>", b.as_markup())


@admin.callback_query(F.data.startswith("us:b:"))
async def us_ban(c: CallbackQuery):
    uid = int(c.data[5:])
    await x("UPDATE users SET banned=1-COALESCE(banned,0) WHERE id=?", (uid,))
    text, kb_ = await user_card(uid)
    await show(c, text, kb_)


@admin.callback_query(F.data.startswith("us:g:"))
async def us_gift(c: CallbackQuery, state: FSMContext):
    uid = int(c.data[5:])
    await state.set_state(AdminInput.value)
    await state.update_data(act=f"gift:{uid}")
    await c.message.answer("چند کد هدیه صادر شود؟ (عدد) — /cancel برای لغو")
    await c.answer()


# ---- admin: draw ----
@admin.callback_query(F.data == "adm:draw")
async def adm_draw(c: CallbackQuery):
    total = (await q("SELECT COUNT(*) c FROM tickets", one=True))["c"]
    players = (await q("SELECT COUNT(DISTINCT user_id) c FROM tickets", one=True))["c"]
    last = await winners_text(full=True)
    text = f"🎲 <b>قرعه‌کشی</b>\n\n🎟 کدها: <b>{total}</b>\n👥 شرکت‌کننده‌ها: <b>{players}</b>\n\n"
    text += last or "هنوز قرعه‌کشی انجام نشده."
    b = InlineKeyboardBuilder()
    b.button(text="🎲 قرعه‌کشی جدید", callback_data="adm:ask:draw_new")
    row = await q("SELECT id FROM draws ORDER BY id DESC LIMIT 1", one=True)
    if row:
        b.button(text="📣 ارسال به کانال", callback_data=f"dr:pub:{row['id']}")
        b.button(text="📨 اطلاع به برندگان", callback_data=f"dr:dm:{row['id']}")
    b.button(text="🔙 بازگشت", callback_data="adm")
    b.adjust(1)
    await show(c, text, b.as_markup())


@admin.callback_query(F.data.startswith("dr:pub:"))
async def dr_publish(c: CallbackQuery):
    if not await get("announce_chat"):
        return await c.answer("ابتدا کانال اعلان را در «تنظیمات فروش» ثبت کنید.", show_alert=True)
    await announce(c.bot, await winners_text(int(c.data[7:])))
    await c.answer("✅ ارسال شد.", show_alert=True)


@admin.callback_query(F.data.startswith("dr:dm:"))
async def dr_dm(c: CallbackQuery):
    did = int(c.data[6:])
    rows = await q("SELECT place, code, user_id FROM winners WHERE draw_id=?", (did,))
    ok = 0
    for r in rows:
        try:
            await c.bot.send_message(
                r["user_id"],
                f"🎉 تبریک! شما در قرعه‌کشی <b>رتبه {r['place']}</b> را با کد <code>{r['code']}</code> کسب کردید.\n"
                "برای دریافت جایزه با پشتیبانی در ارتباط باشید.",
            )
            ok += 1
        except Exception:
            pass
    await c.answer(f"برای {ok} از {len(rows)} برنده پیام ارسال شد.", show_alert=True)


# ----------------------------------------------------------------------------
# پشتیبان خودکار در تلگرام (برای هاست‌هایی که دیسک دائمی ندارند، مثل Railway)
# فایل دیتابیس بعد از هر تغییر مهم برای مدیر اول فرستاده و پین می‌شود؛
# اگر سرور دوباره ساخته شود و دیتابیس نباشد، از همان پیام پین‌شده برمی‌گردد.
# ----------------------------------------------------------------------------
BACKUP_TAG = "LOTTERYBOT_BACKUP_V1"
BACKUP_EVENT = None
SAVED = {}


def mark_dirty():
    if BACKUP_EVENT is not None:
        BACKUP_EVENT.set()


async def snapshot_bytes():
    tmp = f"{DB_PATH}.snap"
    if os.path.exists(tmp):
        os.remove(tmp)
    await D.lite.commit()
    await D.lite.execute(f"VACUUM INTO '{tmp.replace(chr(39), chr(39) * 2)}'")
    with open(tmp, "rb") as f:
        data = f.read()
    os.remove(tmp)
    return data


async def save_to_telegram(bot):
    if D.is_pg or D.lite is None or not ADMIN_LIST:
        return
    data = await snapshot_bytes()
    name = f"backup-{datetime.now().strftime('%Y%m%d-%H%M%S')}.db"
    for a in ADMIN_LIST:
        try:
            m = await bot.send_document(
                a,
                BufferedInputFile(data, filename=name),
                caption=f"{BACKUP_TAG}\n💾 پشتیبان خودکار دیتابیس — این پیام را پاک نکن",
                disable_notification=True,
            )
            await bot.pin_chat_message(a, m.message_id, disable_notification=True)
            old = SAVED.get(a)
            if old:
                try:
                    await bot.delete_message(a, old)
                except Exception:
                    pass
            SAVED[a] = m.message_id
            return
        except Exception as ex:
            logging.warning("telegram backup to %s failed: %s", a, ex)


async def restore_from_telegram(bot):
    if DATABASE_URL or os.path.exists(DB_PATH):
        return
    for a in ADMIN_LIST:
        try:
            chat = await bot.get_chat(a)
            pm = chat.pinned_message
            if pm and pm.document and (pm.caption or "").startswith(BACKUP_TAG):
                await bot.download(pm.document, destination=DB_PATH)
                logging.info("Database restored from Telegram backup")
                return
        except Exception as ex:
            logging.warning("restore from %s failed: %s", a, ex)


async def backup_worker(bot):
    while True:
        await BACKUP_EVENT.wait()
        await asyncio.sleep(5)  # چند تغییر پشت‌سرهم را یکی می‌کند
        BACKUP_EVENT.clear()
        try:
            await save_to_telegram(bot)
        except Exception as ex:
            logging.warning("backup_worker: %s", ex)


# ----------------------------------------------------------------------------
# Run
# ----------------------------------------------------------------------------
async def main():
    if not TOKEN or not ADMINS:
        raise SystemExit("BOT_TOKEN و ADMIN_IDS را تنظیم کنید.")
    global BACKUP_EVENT
    BACKUP_EVENT = asyncio.Event()
    bot = Bot(TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    await restore_from_telegram(bot)
    await D.connect()
    mark_dirty()
    dp = Dispatcher()
    dp.message.outer_middleware(JoinMiddleware())
    dp.callback_query.outer_middleware(JoinMiddleware())
    dp.include_router(user)
    dp.include_router(admin)
    await bot.delete_webhook(drop_pending_updates=True)
    jobs = [
        asyncio.create_task(expire_loop(bot)),
        asyncio.create_task(backup_loop(bot)),
        asyncio.create_task(backup_worker(bot)),
    ]
    try:
        await dp.start_polling(bot)
    finally:
        for j in jobs:
            j.cancel()
        try:
            await save_to_telegram(bot)  # آخرین پشتیبان موقع خاموش شدن
        except Exception as ex:
            logging.warning("final backup failed: %s", ex)


if __name__ == "__main__":
    asyncio.run(main())
