"""
Telegram-бот: запам'ятовує всі ПОТОЧНІ номери обраного NFT-подарунка
і повідомляє, коли з'являються нові. Є вкладка «Моніторинг».
Запуск: BOT_TOKEN=xxx python bot.py
"""
import asyncio, html, os, re, sqlite3, time
from datetime import datetime, timedelta

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import (CallbackQuery, InlineKeyboardButton,
                           InlineKeyboardMarkup, Message)

TOKEN = os.environ["BOT_TOKEN"]
DB_PATH = os.getenv("DB_PATH", "gifts.db")
DIGEST_HOUR = int(os.getenv("DIGEST_HOUR", "9"))
LOOKAHEAD = int(os.getenv("LOOKAHEAD", "10"))   # скільки номерів вперед перевіряти за раз
MAX_PUSH = 10                                   # макс. окремих сповіщень за одну перевірку
PAGE = 8                                        # записів на сторінці моніторингу
CONC = int(os.getenv("CONC", "20"))              # паралельних запитів при повному скануванні
CHUNK = 200                                     # номерів за один крок сканування
SCAN_LIMIT = int(os.getenv("SCAN_LIMIT", "1000000"))   # до якого номера сканувати
STOP_AFTER_EMPTY = int(os.getenv("STOP_AFTER_EMPTY", "0"))  # 0 = сканувати до SCAN_LIMIT; N = зупинитись після N порожніх підряд
WINDOW = int(os.getenv("WINDOW", "100"))        # скільки номерів за найбільшим існуючим перевіряти щоразу
MAX_RECHECK = int(os.getenv("MAX_RECHECK", "2000"))  # скільки порожніх клітинок перевіряти за цикл
SEM = asyncio.Semaphore(CONC)
MODES = {"fast": 10, "slow": 3600}              # пауза між перевірками, сек

GIFTS = {
    "Ice Cream": "IceCream", "Plush Pepe": "PlushPepe", "Durov's Cap": "DurovsCap",
    "Precious Peach": "PreciousPeach", "Signet Ring": "SignetRing", "Santa Hat": "SantaHat",
    "Spiced Wine": "SpicedWine", "Snoop Dogg": "SnoopDogg", "Myth Mask": "MythMask",
    "Mask": "Mask", "1 May": "1May", "Easter Egg": "EasterEgg", "Vice Cream": "ViceCream",
    "Whip Cupcake": "WhipCupcake", "Lol Pop": "LolPop", "Butterfly": "Butterfly",
    "Magic Cat": "MagicCat",
}
NAME = {v: k for k, v in GIFTS.items()}

db = sqlite3.connect(DB_PATH)
db.executescript("""
CREATE TABLE IF NOT EXISTS watch(col TEXT PRIMARY KEY, last INTEGER, baseline INTEGER, since REAL);
CREATE TABLE IF NOT EXISTS events(ts REAL, col TEXT, num INTEGER, owner TEXT, model TEXT, backdrop TEXT, symbol TEXT);
CREATE TABLE IF NOT EXISTS gaps(col TEXT, num INTEGER, ts REAL, PRIMARY KEY(col, num));
CREATE TABLE IF NOT EXISTS known(col TEXT, num INTEGER, PRIMARY KEY(col, num));
CREATE TABLE IF NOT EXISTS snap(col TEXT PRIMARY KEY, frontier INTEGER, pos INTEGER, found INTEGER, done INTEGER);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS subs(chat_id INTEGER PRIMARY KEY);
""")
for stmt in ("ALTER TABLE watch ADD COLUMN baseline INTEGER", "ALTER TABLE watch ADD COLUMN since REAL"):
    try:
        db.execute(stmt)
    except sqlite3.OperationalError:
        pass
db.commit()


def kv_get(k, d=None):
    r = db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return r[0] if r else d


def kv_set(k, v):
    db.execute("INSERT OR REPLACE INTO kv VALUES(?,?)", (k, str(v)))
    db.commit()


def link(col, num):
    return f"https://t.me/nft/{col}-{num}"


# ---------- читання сторінки подарунка ----------
ROW = re.compile(r"<tr>\s*<th[^>]*>(.*?)</th>\s*<td[^>]*>(.*?)</td>", re.S)
TAG = re.compile(r"<[^>]+>")
_session = None


async def session():
    global _session
    if _session is None:
        _session = aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"})
    return _session


async def fetch_gift(col, num):
    """dict — подарунок існує; None — немає; 'error' — збій мережі."""
    s = await session()
    for attempt in range(3):
        try:
            async with s.get(link(col, num), timeout=aiohttp.ClientTimeout(total=15)) as r:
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
        return None
    owner = rows.get("owner")
    owner_s = "невідомо"
    if owner:
        owner_s = f"{owner[0]} ({owner[1]})" if owner[1] else owner[0]
    g = lambda k: rows.get(k, ("", None))[0]
    return {"owner": owner_s, "model": g("model"), "backdrop": g("backdrop"), "symbol": g("symbol")}


async def exists(col, num):
    return isinstance(await fetch_gift(col, num), dict)


async def find_frontier(col):
    """Поточний найбільший номер (подвоєння + бінарний пошук). 0 = колекції немає."""
    if not await exists(col, 1):
        return 0
    lo, hi = 1, 2
    while hi <= 4_000_000 and await exists(col, hi):
        lo, hi = hi, hi * 2
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if await exists(col, mid):
            lo = mid
        else:
            hi = mid
    for n in range(lo + 1, lo + 6):  # страховка від пропусків біля краю
        if await exists(col, n):
            lo = n
    return lo


# ---------- стеження ----------
async def notify(bot, text):
    for (cid,) in db.execute("SELECT chat_id FROM subs").fetchall():
        try:
            await bot.send_message(cid, text, disable_web_page_preview=True)
        except Exception as e:
            print("send error", e)


async def check_new(bot, col):
    """Щоразу: перевіряє порожні клітинки (прогалини до найбільшого номера) і вікно за ним."""
    pushed = 0

    async def one(n):
        async with SEM:
            return n, await fetch_gift(col, n)

    async def probe(nums):
        found = []
        for i in range(0, len(nums), CHUNK):
            res = await asyncio.gather(*(one(n) for n in nums[i:i + CHUNK]))
            found += [(n, g) for n, g in res if isinstance(g, dict)]
        return found

    async def register(found):
        nonlocal pushed
        for n, g in sorted(found):
            db.execute("INSERT OR IGNORE INTO known VALUES(?,?)", (col, n))
            db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?)",
                       (time.time(), col, n, g["owner"], g["model"], g["backdrop"], g["symbol"]))
            pushed += 1
            if pushed <= MAX_PUSH:
                await notify(bot, f"🆕 {NAME.get(col, col)} #{n}\nВласник: {g['owner']}\n"
                                  f"Модель: {g['model']}\nФон: {g['backdrop']}\nСимвол: {g['symbol']}\n{link(col, n)}")
            elif pushed == MAX_PUSH + 1:
                await notify(bot, f"…і ще нові {NAME.get(col, col)}, дивись вкладку «📡 Моніторинг».")
        db.commit()

    have = {r[0] for r in db.execute("SELECT num FROM known WHERE col=?", (col,))}
    mx = max(have) if have else 0
    holes = [n for n in range(1, mx + 1) if n not in have]
    if holes:
        off = int(kv_get(f"off:{col}", 0)) % len(holes)
        kv_set(f"off:{col}", off + MAX_RECHECK)
        await register(await probe(holes[off:off + MAX_RECHECK]))
    while True:
        found = await probe(list(range(mx + 1, mx + 1 + WINDOW)))
        if not found:
            break
        await register(found)
        mx = max(n for n, _ in found)
    db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
    db.commit()


async def snapshot_loop(bot):
    """Повне сканування 1..останній номер: запам'ятовує, які номери існують. Продовжується після перезапуску."""
    sem = SEM

    async def one(col, n):
        async with sem:
            return n, await fetch_gift(col, n)

    while True:
        row = db.execute("SELECT col, frontier, pos, found FROM snap WHERE done=0 LIMIT 1").fetchone()
        if not row:
            await asyncio.sleep(5)
            continue
        col, frontier, pos, found = row
        step = max(1, frontier // 5)
        next_mark = (pos // step + 1) * step
        cancelled = False
        empty_run = 0
        while pos < frontier:
            if not db.execute("SELECT 1 FROM snap WHERE col=? AND done=0", (col,)).fetchone():
                cancelled = True
                break
            nums = list(range(pos + 1, min(pos + CHUNK, frontier) + 1))
            try:
                res = await asyncio.gather(*(one(col, n) for n in nums))
            except Exception as e:
                print("snapshot error", e)
                await asyncio.sleep(30)
                continue
            if any(g == "error" for _, g in res):
                await asyncio.sleep(30)
                continue
            now = time.time()
            hit = [(col, n) for n, g in res if isinstance(g, dict)]
            db.executemany("INSERT OR IGNORE INTO known VALUES(?,?)", hit)
            found += len(hit)
            pos = nums[-1]
            for _, g in res:
                empty_run = 0 if isinstance(g, dict) else empty_run + 1
            if STOP_AFTER_EMPTY and empty_run >= STOP_AFTER_EMPTY:
                frontier = pos
                db.execute("UPDATE snap SET frontier=? WHERE col=?", (frontier, col))
                db.commit()
                break
            db.execute("UPDATE snap SET pos=?, found=? WHERE col=?", (pos, found, col))
            db.commit()
            if pos >= next_mark and pos < frontier:
                next_mark += step
                await notify(bot, f"⏳ {NAME.get(col, col)}: сканую номери, {pos * 100 // frontier}% "
                                  f"(знайдено {found})")
        if cancelled:
            continue
        db.execute("UPDATE snap SET done=1 WHERE col=?", (col,))
        db.commit()
        mx = db.execute("SELECT MAX(num) FROM known WHERE col=?", (col,)).fetchone()[0] or 0
        db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
        db.commit()
        holes = mx - found
        extra = f"\nПорожніх клітинок до №{mx}: {holes}, перевірятиму їх регулярно." if holes > 0 else ""
        await notify(bot, f"✅ {NAME.get(col, col)}: знайдено {found} NFT, запам'ятав усі номери "
                          f"(перевірено 1–{frontier}).{extra}\nДалі стежу за новими, покажу у «📡 Моніторинг».")


async def watcher_loop(bot):
    while True:
        for (col,) in db.execute("SELECT w.col FROM watch w JOIN snap s ON s.col=w.col WHERE s.done=1").fetchall():
            try:
                await check_new(bot, col)
            except Exception as e:
                print("watch error", col, e)
        await asyncio.sleep(MODES[kv_get("mode", "slow")])


async def digest_loop(bot):
    while True:
        now = datetime.now()
        nxt = now.replace(hour=DIGEST_HOUR, minute=0, second=0, microsecond=0)
        if nxt <= now:
            nxt += timedelta(days=1)
        await asyncio.sleep((nxt - now).total_seconds())
        since = float(kv_get("digest_ts", time.time() - 86400))
        kv_set("digest_ts", time.time())
        ev = db.execute("SELECT col,num,owner FROM events WHERE ts>? ORDER BY ts", (since,)).fetchall()
        if not ev:
            text = "За добу нових номерів не було."
        else:
            lines = [f"Звіт за добу: нових подарунків {len(ev)}"]
            for col, num, owner in ev[:80]:
                lines.append(f"• {NAME.get(col, col)} #{num}: {owner}\n  {link(col, num)}")
            if len(ev) > 80:
                lines.append(f"…і ще {len(ev) - 80}")
            text = "\n".join(lines)
        for i in range(0, len(text), 4000):
            await notify(bot, text[i:i + 4000])


# ---------- меню ----------
dp = Dispatcher()
waiting = {}


def main_menu():
    watched = {r[0] for r in db.execute("SELECT col FROM watch").fetchall()}
    kb, row = [[InlineKeyboardButton(text="📡 Моніторинг (всі нові NFT)", callback_data="mon:0")]], []
    for name, slug in GIFTS.items():
        row.append(InlineKeyboardButton(text=("👀 " if slug in watched else "🎁 ") + name,
                                        callback_data=f"col:{slug}"))
        if len(row) == 2:
            kb.append(row)
            row = []
    if row:
        kb.append(row)
    mode = kv_get("mode", "slow")
    kb.append([InlineKeyboardButton(
        text=f"⏱ Перевірка: {'кожні 10 сек' if mode == 'fast' else 'щогодини'} (змінити)",
        callback_data="mode")])
    return InlineKeyboardMarkup(inline_keyboard=kb)


def col_menu(slug):
    w = db.execute("SELECT 1 FROM watch WHERE col=?", (slug,)).fetchone()
    kb = [[InlineKeyboardButton(text="⛔ Не стежити" if w else "👀 Стежити за новими",
                                callback_data=f"watch:{slug}")],
          [InlineKeyboardButton(text="🔗 Ввести номер", callback_data=f"num:{slug}")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back")]]
    return InlineKeyboardMarkup(inline_keyboard=kb)


def monitor_view(offset):
    total = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    counts = dict(db.execute("SELECT col, COUNT(*) FROM events GROUP BY col").fetchall())
    watched = db.execute("SELECT col, baseline, last FROM watch").fetchall()
    lines = ["📡 Моніторинг"]
    if not watched:
        lines.append("Ще не стежу за жодним подарунком. Обери подарунок і натисни «Стежити».")
    snaps = {r[0]: r[1:] for r in db.execute("SELECT col, frontier, pos, found, done FROM snap")}
    for col, base, last in watched:
        sn = snaps.get(col)
        if sn and not sn[3]:
            mem = f"сканую {sn[1] * 100 // sn[0]}% (знайдено {sn[2]})"
        elif sn:
            mem = f"запам'ятав {sn[2]} NFT"
        else:
            mem = f"запам'ятав до №{base or last}"
        lines.append(f"• {NAME.get(col, col)}: {mem}, останній №{last}, нових: {counts.get(col, 0)}")
    rows = db.execute("SELECT ts,col,num,owner FROM events ORDER BY ts DESC LIMIT ? OFFSET ?",
                      (PAGE, offset)).fetchall()
    lines.append("")
    if not rows:
        lines.append("Нових NFT поки немає.")
    for ts, col, num, owner in rows:
        t = datetime.fromtimestamp(ts).strftime("%d.%m %H:%M")
        lines.append(f"{t} {NAME.get(col, col)} #{num}\n   {owner}\n   {link(col, num)}")
    nav = []
    if offset > 0:
        nav.append(InlineKeyboardButton(text="◀️", callback_data=f"mon:{max(0, offset - PAGE)}"))
    nav.append(InlineKeyboardButton(text=f"🔄 {offset // PAGE + 1}", callback_data=f"mon:{offset}"))
    if offset + PAGE < total:
        nav.append(InlineKeyboardButton(text="▶️", callback_data=f"mon:{offset + PAGE}"))
    kb = InlineKeyboardMarkup(inline_keyboard=[nav, [InlineKeyboardButton(text="⬅️ Меню", callback_data="back")]])
    return "\n".join(lines), kb


@dp.message(Command("start"))
async def start(m: Message):
    db.execute("INSERT OR IGNORE INTO subs VALUES(?)", (m.chat.id,))
    db.commit()
    await m.answer("Обери подарунок. 👀 означає, що я за ним стежу. "
                   "Про нові номери напишу одразу, а всі нові NFT бачиш у «📡 Моніторинг».",
                   reply_markup=main_menu())


@dp.message(Command("monitor"))
async def monitor_cmd(m: Message):
    text, kb = monitor_view(0)
    await m.answer(text, reply_markup=kb, disable_web_page_preview=True)


@dp.callback_query(F.data.startswith("mon:"))
async def monitor_cb(c: CallbackQuery):
    text, kb = monitor_view(int(c.data[4:]))
    if c.message.text and c.message.text.startswith("📡"):
        try:
            await c.message.edit_text(text, reply_markup=kb, disable_web_page_preview=True)
        except Exception:
            pass
    else:
        await c.message.answer(text, reply_markup=kb, disable_web_page_preview=True)
    await c.answer()


@dp.callback_query(F.data == "back")
async def back(c: CallbackQuery):
    await c.message.answer("Обери подарунок:", reply_markup=main_menu())
    await c.answer()


@dp.callback_query(F.data == "mode")
async def toggle_mode(c: CallbackQuery):
    kv_set("mode", "fast" if kv_get("mode", "slow") == "slow" else "slow")
    await c.message.edit_reply_markup(reply_markup=main_menu())
    await c.answer("Режим змінено")


@dp.callback_query(F.data.startswith("col:"))
async def pick(c: CallbackQuery):
    slug = c.data[4:]
    w = db.execute("SELECT last FROM watch WHERE col=?", (slug,)).fetchone()
    sn = db.execute("SELECT frontier, pos, found, done FROM snap WHERE col=?", (slug,)).fetchone()
    if not w:
        status = "Поки не стежу"
    elif sn and sn[3]:
        status = f"Стежу. Запам'ятав {sn[2]} NFT (1–{sn[0]}), останній №{w[0]}"
    elif sn:
        status = f"Стежу. Сканую номери: {sn[1] * 100 // sn[0]}% (знайдено {sn[2]})"
    else:
        status = f"Стежу, останній №{w[0]}"
    await c.message.answer(f"{NAME.get(slug, slug)}\nПосилання: {link(slug, 1)}\n{status}",
                           reply_markup=col_menu(slug), disable_web_page_preview=True)
    await c.answer()


@dp.callback_query(F.data.startswith("watch:"))
async def toggle_watch(c: CallbackQuery):
    slug = c.data[6:]
    if db.execute("SELECT 1 FROM watch WHERE col=?", (slug,)).fetchone():
        db.execute("DELETE FROM watch WHERE col=?", (slug,))
        for t in ("gaps", "known", "snap"):
            db.execute(f"DELETE FROM {t} WHERE col=?", (slug,))
        db.commit()
        await c.message.answer(f"Більше не стежу за {NAME.get(slug, slug)}.")
        return await c.answer()
    await c.answer("Запам'ятовую поточні номери…")
    if not await exists(slug, 1):
        return await c.message.answer(
            f"Не знайшов сторінку {link(slug, 1)}. Можливо, у цього подарунка інша назва в посиланні. "
            "Відкрий будь-який такий подарунок у Telegram і скинь мені його посилання.")
    db.execute("INSERT OR REPLACE INTO watch VALUES(?,?,?,?)", (slug, 0, 0, time.time()))
    db.execute("INSERT OR REPLACE INTO snap VALUES(?,?,?,?,?)", (slug, SCAN_LIMIT, 0, 0, 0))
    db.commit()
    await c.message.answer(
        f"👀 {NAME.get(slug, slug)}: запам'ятовую номери 1–{SCAN_LIMIT}, які NFT вже існують. "
        f"Це може тривати, напишу, коли закінчу. Після цього перевірятиму порожні клітинки "
        f"і покажу, коли з'явиться нове.")


@dp.callback_query(F.data.startswith("num:"))
async def ask_num(c: CallbackQuery):
    slug = c.data[4:]
    waiting[c.from_user.id] = slug
    await c.message.answer(f"Напиши номер для {NAME.get(slug, slug)}, наприклад 69.")
    await c.answer()


@dp.message(F.text.regexp(r"^\d+$"))
async def by_number(m: Message):
    slug = waiting.get(m.from_user.id)
    if not slug:
        return await m.answer("Спочатку обери подарунок:", reply_markup=main_menu())
    num = int(m.text)
    g = await fetch_gift(slug, num)
    text = link(slug, num)
    if isinstance(g, dict):
        text += f"\nВласник: {g['owner']}\nМодель: {g['model']}\nФон: {g['backdrop']}\nСимвол: {g['symbol']}"
    elif g is None:
        text += "\n(такого номера ще немає)"
    else:
        text += "\n(не вдалося перевірити, спробуй пізніше)"
    await m.answer(text, disable_web_page_preview=True)


async def main():
    bot = Bot(TOKEN)
    asyncio.create_task(watcher_loop(bot))
    asyncio.create_task(snapshot_loop(bot))
    asyncio.create_task(digest_loop(bot))
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
