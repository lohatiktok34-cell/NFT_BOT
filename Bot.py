"""
Telegram-бот моніторингу NFT-подарунків.
Запуск:  BOT_TOKEN=xxx python bot.py
"""
import asyncio, html, os, re, sqlite3, time
from datetime import datetime, timedelta

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import (CallbackQuery, InlineKeyboardButton,
                           InlineKeyboardMarkup, Message)

TOKEN = os.environ["BOT_TOKEN"]
DIGEST_HOUR = int(os.getenv("DIGEST_HOUR", "9"))   # година щоденного звіту (час сервера)
CONCURRENCY = int(os.getenv("CONCURRENCY", "10"))  # паралельні запити
RESCAN_BATCH = int(os.getenv("RESCAN_BATCH", "300"))  # скільки відомих подарунків перевіряти за цикл
MODES = {"fast": 10, "slow": 3600}                 # пауза між циклами, сек
DEFAULT_COLLECTIONS = ["IceCream"]                 # slug з посилання t.me/nft/<slug>-<номер>

db = sqlite3.connect("gifts.db")
db.executescript("""
CREATE TABLE IF NOT EXISTS gifts(
  col TEXT, num INTEGER, owner TEXT, model TEXT, backdrop TEXT, symbol TEXT,
  checked REAL, PRIMARY KEY(col, num));
CREATE TABLE IF NOT EXISTS events(
  ts REAL, col TEXT, num INTEGER, old TEXT, new TEXT);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS subs(chat_id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS cols(slug TEXT PRIMARY KEY);
""")
for c in DEFAULT_COLLECTIONS:
    db.execute("INSERT OR IGNORE INTO cols VALUES(?)", (c,))
db.commit()


def kv_get(k, d=None):
    r = db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return r[0] if r else d


def kv_set(k, v):
    db.execute("INSERT OR REPLACE INTO kv VALUES(?,?)", (k, str(v)))
    db.commit()


def link(col, num):
    return f"https://t.me/nft/{col}-{num}"


# ---------- парсинг сторінки подарунка ----------
ROW = re.compile(r"<tr>\s*<th[^>]*>(.*?)</th>\s*<td[^>]*>(.*?)</td>", re.S)
TAG = re.compile(r"<[^>]+>")


async def fetch_gift(session, col, num):
    """Повертає dict або None, якщо подарунка з таким номером ще немає."""
    for attempt in range(3):
        try:
            async with session.get(link(col, num), timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status == 429:
                    await asyncio.sleep(5 * (attempt + 1))
                    continue
                if r.status != 200:
                    return None
                text = await r.text()
            break
        except Exception:
            await asyncio.sleep(2)
    else:
        return "error"
    rows = {}
    for k, v in ROW.findall(text):
        key = TAG.sub("", k).strip().lower()
        href = re.search(r'href="([^"]+)"', v)
        rows[key] = (html.unescape(TAG.sub("", v)).strip(), href.group(1) if href else None)
    if "model" not in rows:
        return None  # сторінки не існує
    owner = rows.get("owner")
    if owner:
        name, href = owner
        owner_s = f"{name} ({href})" if href else name
    else:
        owner_s = "невідомо"
    g = lambda k: rows.get(k, ("", None))[0]
    return {"owner": owner_s, "model": g("model"), "backdrop": g("backdrop"), "symbol": g("symbol")}


def save(col, num, g):
    old = db.execute("SELECT owner FROM gifts WHERE col=? AND num=?", (col, num)).fetchone()
    now = time.time()
    if old is None:
        db.execute("INSERT INTO events VALUES(?,?,?,?,?)", (now, col, num, None, g["owner"]))
    elif old[0] != g["owner"]:
        db.execute("INSERT INTO events VALUES(?,?,?,?,?)", (now, col, num, old[0], g["owner"]))
    db.execute("INSERT OR REPLACE INTO gifts VALUES(?,?,?,?,?,?,?)",
               (col, num, g["owner"], g["model"], g["backdrop"], g["symbol"], now))
    db.commit()


# ---------- сканер ----------
async def scan_forward(session, col, sem):
    """Іде від останнього запам'ятованого номера вперед, поки сторінки існують."""
    last = int(kv_get(f"last:{col}", 0))
    while True:
        nums = range(last + 1, last + 1 + CONCURRENCY * 5)

        async def one(n):
            async with sem:
                return n, await fetch_gift(session, col, n)

        results = await asyncio.gather(*(one(n) for n in nums))
        found = [(n, g) for n, g in results if isinstance(g, dict)]
        if any(g == "error" for _, g in results) and not found:
            return
        for n, g in found:
            save(col, n, g)
        if not found:
            return  # дійшли до кінця: далі подарунків ще немає
        last = max(n for n, _ in found)
        kv_set(f"last:{col}", last)


async def rescan_known(session, col, sem):
    """Перевіряє найдавніше перевірені подарунки: чи не змінився власник."""
    rows = db.execute("SELECT num FROM gifts WHERE col=? ORDER BY checked ASC LIMIT ?",
                      (col, RESCAN_BATCH)).fetchall()

    async def one(n):
        async with sem:
            return n, await fetch_gift(session, col, n)

    for n, g in await asyncio.gather(*(one(r[0]) for r in rows)):
        if isinstance(g, dict):
            save(col, n, g)


async def scanner_loop():
    sem = asyncio.Semaphore(CONCURRENCY)
    headers = {"User-Agent": "Mozilla/5.0"}
    async with aiohttp.ClientSession(headers=headers) as session:
        while True:
            for (col,) in db.execute("SELECT slug FROM cols").fetchall():
                try:
                    await scan_forward(session, col, sem)
                    await rescan_known(session, col, sem)
                except Exception as e:
                    print("scan error", col, e)
            await asyncio.sleep(MODES[kv_get("mode", "slow")])


# ---------- щоденний звіт ----------
async def digest_loop(bot: Bot):
    while True:
        now = datetime.now()
        nxt = now.replace(hour=DIGEST_HOUR, minute=0, second=0, microsecond=0)
        if nxt <= now:
            nxt += timedelta(days=1)
        await asyncio.sleep((nxt - now).total_seconds())
        since = float(kv_get("digest_ts", time.time() - 86400))
        ev = db.execute("SELECT ts,col,num,old,new FROM events WHERE ts>? ORDER BY ts", (since,)).fetchall()
        kv_set("digest_ts", time.time())
        if not ev:
            text = "За добу змін власників не було."
        else:
            lines = [f"Звіт за добу ({len(ev)} змін):"]
            for ts, col, num, old, new in ev[:80]:
                what = f"новий власник: {new}" if old is None else f"{old} → {new}"
                lines.append(f"• {col} #{num}: {what}\n  {link(col, num)}")
            if len(ev) > 80:
                lines.append(f"…і ще {len(ev) - 80}")
            text = "\n".join(lines)
        for (cid,) in db.execute("SELECT chat_id FROM subs").fetchall():
            for i in range(0, len(text), 4000):
                try:
                    await bot.send_message(cid, text[i:i + 4000], disable_web_page_preview=True)
                except Exception as e:
                    print("send error", e)


# ---------- меню бота ----------
dp = Dispatcher()
waiting = {}  # user_id -> slug колекції, що чекає номер


def main_menu():
    kb = [[InlineKeyboardButton(text=f"🎁 {s}", callback_data=f"col:{s}")]
          for (s,) in db.execute("SELECT slug FROM cols").fetchall()]
    mode = kv_get("mode", "slow")
    kb.append([InlineKeyboardButton(
        text=f"⏱ Режим: {'кожні 10 сек' if mode == 'fast' else 'щогодини'} (змінити)",
        callback_data="mode")])
    return InlineKeyboardMarkup(inline_keyboard=kb)


@dp.message(Command("start"))
async def start(m: Message):
    db.execute("INSERT OR IGNORE INTO subs VALUES(?)", (m.chat.id,))
    db.commit()
    await m.answer("Обери подарунок. Щоденний звіт про зміни власників буде приходити сюди.\n"
                   "Додати свою колекцію: /add Назва (slug з посилання t.me/nft/Назва-1)",
                   reply_markup=main_menu())


@dp.message(Command("add"))
async def add(m: Message):
    parts = (m.text or "").split()
    if len(parts) != 2 or not re.fullmatch(r"[A-Za-z0-9]+", parts[1]):
        return await m.answer("Приклад: /add PlushPepe")
    db.execute("INSERT OR IGNORE INTO cols VALUES(?)", (parts[1],))
    db.commit()
    await m.answer(f"Додано {parts[1]}", reply_markup=main_menu())


@dp.callback_query(F.data == "mode")
async def toggle_mode(c: CallbackQuery):
    kv_set("mode", "fast" if kv_get("mode", "slow") == "slow" else "slow")
    await c.message.edit_reply_markup(reply_markup=main_menu())
    await c.answer("Режим змінено")


@dp.callback_query(F.data.startswith("col:"))
async def pick(c: CallbackQuery):
    col = c.data[4:]
    waiting[c.from_user.id] = col
    n = db.execute("SELECT COUNT(*) FROM gifts WHERE col=?", (col,)).fetchone()[0]
    last = kv_get(f"last:{col}", 0)
    await c.message.answer(
        f"{col}\nПосилання: {link(col, 1)}\nВідскановано: {n}, останній номер: {last}\n"
        f"Напиши номер подарунка (наприклад 69), і я дам посилання та власника.")
    await c.answer()


@dp.message(F.text.regexp(r"^\d+$"))
async def by_number(m: Message):
    col = waiting.get(m.from_user.id)
    if not col:
        return await m.answer("Спочатку обери подарунок:", reply_markup=main_menu())
    num = int(m.text)
    r = db.execute("SELECT owner,model,backdrop,symbol FROM gifts WHERE col=? AND num=?",
                   (col, num)).fetchone()
    text = link(col, num)
    if r:
        text += f"\nВласник: {r[0]}\nМодель: {r[1]}\nФон: {r[2]}\nСимвол: {r[3]}"
    else:
        text += "\n(ще не в базі — бот ще не дійшов до цього номера)"
    await m.answer(text)


async def main():
    bot = Bot(TOKEN)
    asyncio.create_task(scanner_loop())
    asyncio.create_task(digest_loop(bot))
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
