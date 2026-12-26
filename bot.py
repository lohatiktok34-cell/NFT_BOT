"""
Telegram-бот: стежить за новими NFT-подарунками.
Один «екран» у чаті (редагується на місці), картки нових NFT з кнопкою-посиланням,
фільтри, статистика, щоденний підсумок.
Запуск: BOT_TOKEN=xxx python bot.py
"""
import asyncio, html, json, os, re, sqlite3, time
from datetime import datetime, timedelta, timezone

import aiohttp
from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command
from aiogram.types import CallbackQuery
from aiogram.types import InlineKeyboardButton as B
from aiogram.types import InlineKeyboardMarkup as KB
from aiogram.types import Message

TOKEN = os.environ["BOT_TOKEN"]
DB_PATH = os.getenv("DB_PATH") or ("/data/gifts.db" if os.path.isdir("/data") else "gifts.db")  # якщо підключено диск /data, база лежить там
OWNER_ID = int(os.getenv("OWNER_ID", "0"))            # 0 = доступний усім; інакше лише цей Telegram ID
UTC_OFFSET = int(os.getenv("UTC_OFFSET", "2"))        # твій часовий пояс відносно UTC
DIGEST_HOUR = int(os.getenv("DIGEST_HOUR", "9"))      # година щоденного підсумку (за твоїм часом)
CONC = int(os.getenv("CONC", "20"))
CHUNK = 200
SCAN_LIMIT = int(os.getenv("SCAN_LIMIT", "600000"))
STOP_AFTER_EMPTY = int(os.getenv("STOP_AFTER_EMPTY", "0"))   # 0 = перебирати всі номери до SCAN_LIMIT; N = зупинитись після N порожніх підряд
VERIFY = os.getenv("VERIFY", "0") == "1"             # 1 = контрольні запити й повтори (надійніше, але у 3–5 разів повільніше)
SCAN_MODE = os.getenv("SCAN_MODE", "full")           # full = перебір кожного номера (як раніше); frontier = лише пошук останнього номера
WINDOW = int(os.getenv("WINDOW", "3"))
MAX_RECHECK = int(os.getenv("MAX_RECHECK", "2000"))
MAX_PUSH = 10
PAGE = 6
NEW_HOURS = int(os.getenv("NEW_HOURS", "36"))     # скільки годин NFT вважається «новою»
MODES = {"fast": 10, "slow": 3600}
SEM = asyncio.Semaphore(CONC)

GIFT_NAMES = """Durov's Cap
Plush Pepe
Neon Heart
Diamond Dog
Cyber Owl
Golden Key
Gem Signet
Myth Mask
Snoop Dogg
Signet Ring
Heart Locket
Kissed Frog
Vintage Cigar
Swiss Watch
Precious Peach
Perfume Bottle
Magic Potion
Astral Shard
Heroic Helmet
Mini Oscar
Ion Gem
Scared Cat
Sharp Tongue
Berry Box
Eternal Rose
Crystal Ball
Skull Flower
Love Candle
Toy Bear
Spiced Wine
Jelly Bunny
Hex Pot
Spy Agaric
B-Day Candle
Cookie Heart
Homemade Cake
Desk Calendar
Star Notepad
Trapped Heart
Witch Hat
Evil Eye
Bunny Muffin
Flying Broom
Voodoo Doll
Mad Pumpkin
Sakura Flower
Ginger Cookie
Candy Cane
Snow Mittens
Snow Globe
Winter Wreath
Santa Hat
Xmas Stocking
Jingle Bells
Party Sparkler
Champagne Bottle
Tama Gadget
Electric Skull
Loot Bag
Nail Bracelet
Record Player""".split("\n")
EXTRA_NAMES = ["Ice Cream", "Mask", "1 May", "Easter Egg", "Vice Cream", "Whip Cupcake", "Lol Pop", "Butterfly", "Magic Cat"]


def slugify(name):
    return re.sub(r"[^A-Za-z0-9]", "", name)   # "Durov's Cap" -> DurovsCap, "B-Day Candle" -> BDayCandle


GIFTS = {n: slugify(n) for n in GIFT_NAMES + [x for x in EXTRA_NAMES if x not in GIFT_NAMES]}
NAME = {v: k for k, v in GIFTS.items()}
GIFT_ITEMS = list(GIFTS.items())
PER_PAGE = 16


def page_of(slug):
    slugs = [x[1] for x in GIFT_ITEMS]
    return slugs.index(slug) // PER_PAGE if slug in slugs else 0


db = sqlite3.connect(DB_PATH)
db.executescript("""
CREATE TABLE IF NOT EXISTS watch(col TEXT PRIMARY KEY, last INTEGER, baseline INTEGER, since REAL);
CREATE TABLE IF NOT EXISTS events(ts REAL, col TEXT, num INTEGER, owner TEXT, model TEXT, backdrop TEXT, symbol TEXT);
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


def esc(s):
    return html.escape(str(s if s is not None else ""))


def owner_html(o):
    m = re.match(r"^(.*) \((https?://[^)]+)\)$", o or "")
    if m:
        return f'<a href="{esc(m.group(2))}">{esc(m.group(1))}</a>'
    return esc(o)


def owner_tag(o):
    m = re.search(r"\(https?://t\.me/([A-Za-z0-9_]{3,})\)\s*$", o or "")
    return f"@{m.group(1)}" if m else None


def base_name(text):
    """«Rifle Green 1.5%» -> «Rifle Green»"""
    return re.sub(r"\s*[\d.,]+\s*[%‰]?\s*$", "", (text or "").strip()).strip()


def bd_selected():
    try:
        return list(json.loads(kv_get("bd_sel", "[]")))
    except Exception:
        return []


def bd_allowed(backdrop):
    sel = bd_selected()
    if not sel:
        return True
    return base_name(backdrop).lower() in {x.lower() for x in sel}


def local_now():
    return datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=UTC_OFFSET)


def fmt_time(ts):
    return (datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=UTC_OFFSET)).strftime("%d.%m %H:%M")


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
    """dict — існує; None — немає; 'error' — збій мережі."""
    s = await session()
    for attempt in range(3):
        try:
            async with s.get(link(col, num), timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status in (403, 429) or r.status >= 500:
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
    return {"owner": owner_s, "model": g("model"), "backdrop": g("backdrop"), "symbol": g("symbol"),
            "qty": g("quantity")}


async def exists(col, num):
    return isinstance(await fetch_gift(col, num), dict)


def set_blocked(col, on):
    kv_set(f"blocked:{col}", int(time.time()) if on else 0)


async def wait_unblocked(col):
    """Контрольний запит до №1: якщо Telegram блокує (даних немає), чекаємо 1 хвилину і перевіряємо знову."""
    was = False
    while not await exists(col, 1):
        if not was:
            was = True
            set_blocked(col, True)
        await asyncio.sleep(60)
    if was:
        set_blocked(col, False)


async def exists_retry(col, num=1, tries=3):
    for i in range(tries):
        if await exists(col, num):
            return True
        await asyncio.sleep(2)
    return False


# ---------- відправка / редагування ----------
async def send(bot, chat, text, markup=None, preview=False):
    return await bot.send_message(chat, text, reply_markup=markup, parse_mode="HTML",
                                  disable_web_page_preview=not preview)


async def edit(bot, chat, mid, text, markup=None, preview=False):
    try:
        await bot.edit_message_text(text, chat_id=chat, message_id=mid, reply_markup=markup,
                                    parse_mode="HTML", disable_web_page_preview=not preview)
    except TelegramBadRequest as e:
        if "not modified" in str(e).lower():
            return
        m = await send(bot, chat, text, markup, preview)
        kv_set(f"menu:{chat}", m.message_id)


async def drop(bot, chat, mid):
    try:
        await bot.delete_message(chat, mid)
    except Exception:
        pass


async def push(bot, text, markup=None, preview=False):
    for (cid,) in db.execute("SELECT chat_id FROM subs").fetchall():
        try:
            await send(bot, cid, text, markup, preview)
        except Exception as e:
            print("send error", e)


async def open_home(bot, chat):
    """Видаляє старий екран і показує головний внизу чату."""
    old = kv_get(f"menu:{chat}")
    if old:
        await drop(bot, chat, int(old))
    text, markup = home_view()
    m = await send(bot, chat, text, markup)
    kv_set(f"menu:{chat}", m.message_id)


async def bump_menu(bot):
    for (cid,) in db.execute("SELECT chat_id FROM subs").fetchall():
        try:
            await open_home(bot, cid)
        except Exception as e:
            print("bump error", e)


# ---------- екрани ----------
flt = {}      # chat_id -> {"col","model","backdrop","owner"}
opts = {}     # chat_id -> список значень для вибору у фільтрі
waiting = {}  # user_id -> що чекаємо від користувача


def home_view(page=0):
    watched = db.execute("SELECT COUNT(*) FROM watch").fetchone()[0]
    day = db.execute("SELECT COUNT(*) FROM events WHERE ts>?", (time.time() - 86400,)).fetchone()[0]
    snaps = [r[0] for r in db.execute("SELECT col FROM snap WHERE done=1")]
    ready = sum(1 for c in snaps if kv_get(f"fixed:{c}"))
    total_snaps = db.execute("SELECT COUNT(*) FROM snap").fetchone()[0]
    load = f"⏳ Завантажено подарунків: <b>{ready}</b> із <b>{total_snaps}</b>\n" if ready < total_snaps else ""
    text = (f"🎁 <b>NFT-монітор</b>\n👀 Стежу за подарунками: <b>{watched}</b>\n{load}"
            f"🆕 Нових за добу: <b>{day}</b>\n\nОбери подарунок:")
    on = {r[0] for r in db.execute("SELECT col FROM watch")}
    rows = [[B(text="📡 Моніторинг", callback_data="mon:0"), B(text="📊 Статистика", callback_data="stat")],
            [B(text="👀 Стежити за всіма подарунками", callback_data="watchall")],
            [B(text="🔍 Власник за посиланням", callback_data="find")],
            [B(text="🧪 Тест з'єднання", callback_data="test"), B(text="🔎 Знайти подарунок", callback_data="gs")],
            [B(text="⚙️ Налаштування", callback_data="set")]]
    pages = max(1, (len(GIFT_ITEMS) + PER_PAGE - 1) // PER_PAGE)
    page = max(0, min(page, pages - 1))
    row = []
    for name, slug in GIFT_ITEMS[page * PER_PAGE:(page + 1) * PER_PAGE]:
        row.append(B(text=("👀 " if slug in on else "🎁 ") + name, callback_data=f"col:{slug}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    if pages > 1:
        rows.append([B(text="◀️", callback_data=f"hp:{(page - 1) % pages}"),
                     B(text=f"📄 {page + 1}/{pages}", callback_data=f"hp:{page}"),
                     B(text="▶️", callback_data=f"hp:{(page + 1) % pages}")])
    mode = kv_get("mode", "slow")
    rows.append([B(text=f"⏱ Перевірка: {'кожні 10 сек' if mode == 'fast' else 'щогодини'}", callback_data="mode")])
    return text, KB(inline_keyboard=rows)


def progress_text(slug, sn):
    blocked = "\n⏸ Telegram обмежує запити, чекаю 1 хв і повторю" if int(kv_get(f"blocked:{slug}", 0) or 0) else ""
    if SCAN_MODE == "full":
        frontier, pos, found = min(sn[0], SCAN_LIMIT), sn[1], sn[2]
        mx = db.execute("SELECT MAX(num) FROM known WHERE col=?", (slug,)).fetchone()[0] or 0
        target = max(pos, min(frontier, mx + STOP_AFTER_EMPTY)) if STOP_AFTER_EMPTY else frontier
        return (f"⏳ Сканую номери: <b>{pos * 100 // max(target, 1)}%</b> "
                f"(перевірено {pos} із {target}, знайдено {found}){blocked}")
    lo = kv_get(f"flo:{slug}")
    t = f"🔎 Шукаю останній номер (шукаю до №{SCAN_LIMIT})…"
    if lo:
        t += f"\nПідтверджено вже до №{lo}"
    return t + blocked


def gift_view(slug):
    name = NAME.get(slug, slug)
    w = db.execute("SELECT last FROM watch WHERE col=?", (slug,)).fetchone()
    sn = db.execute("SELECT frontier, pos, found, done FROM snap WHERE col=?", (slug,)).fetchone()
    new = db.execute("SELECT COUNT(*) FROM events WHERE col=? AND ts>?", (slug, time.time() - NEW_HOURS * 3600)).fetchone()[0]
    if not w:
        status = "⚪️ Не стежу"
    elif sn and sn[3] and kv_get(f"fixed:{slug}"):
        status = (f"👀 Стежу\n💾 Запам'ятав: <b>{sn[2]}</b> NFT (перевірено 1–{sn[0]})\n"
                  f"🔢 Останній номер: <b>{w[0]}</b>")
    elif sn:
        status = progress_text(slug, sn)
    else:
        status = f"👀 Стежу, останній №{w[0]}"
    text = f"🎁 <b>{esc(name)}</b>\n{link(slug, 1)}\n{status}\n🆕 Нових за {NEW_HOURS} год: <b>{new}</b>"
    rows = [
        [B(text="⛔ Не стежити" if w else "👀 Стежити за новими", callback_data=f"watch:{slug}")],
        [B(text="🆕 Нові тут", callback_data=f"cn:{slug}")],
        [B(text="🔢 Ввести номер", callback_data=f"num:{slug}"), B(text="🔄 Оновити", callback_data=f"col:{slug}")],
        [B(text="🗂 Запам'ятані номери", callback_data=f"nums:{slug}")] + (
            [B(text="♻️ Пересканувати", callback_data=f"rescan:{slug}")] if w else []),
        [B(text="⬅️ Назад", callback_data=f"hp:{page_of(slug)}")],
    ]
    return text, KB(inline_keyboard=rows)


def nums_view(slug):
    name = esc(NAME.get(slug, slug))
    cnt, lo, hi = db.execute("SELECT COUNT(*), MIN(num), MAX(num) FROM known WHERE col=?", (slug,)).fetchone()
    if not cnt:
        text = f"🗂 <b>{name}</b>\nПоки нічого не запам'ятав."
    else:
        text = f"🗂 <b>{name}</b>\n💾 Запам'ятано: <b>{cnt}</b> NFT\n🔢 Від №{lo} до №{hi}"
        if cnt == hi - lo + 1:
            text += "\n✅ Усі номери підряд, без пропусків"
        else:
            have = {r[0] for r in db.execute("SELECT num FROM known WHERE col=?", (slug,))}
            holes = [n for n in range(lo, hi + 1) if n not in have]
            text += (f"\n⚪️ Порожніх клітинок: <b>{len(holes)}</b>\n" + ", ".join(map(str, holes[:30]))
                     + (" …" if len(holes) > 30 else ""))
    return text, KB(inline_keyboard=[[B(text="⬅️ Назад", callback_data=f"col:{slug}")]])


def ev_where(f, skip=None):
    w, a = [], []
    for k in ("col", "model", "backdrop"):
        if f.get(k) and k != skip:
            w.append(f"{k}=?")
            a.append(f[k])
    if f.get("owner") and skip != "owner":
        w.append("owner LIKE ?")
        a.append(f"%{f['owner']}%")
    return ((" WHERE " + " AND ".join(w)) if w else ""), a


def flt_text(f):
    parts = []
    if f.get("col"):
        parts.append(f"подарунок: {esc(NAME.get(f['col'], f['col']))}")
    if f.get("model"):
        parts.append(f"модель: {esc(f['model'])}")
    if f.get("backdrop"):
        parts.append(f"фон: {esc(f['backdrop'])}")
    if f.get("owner"):
        parts.append(f"власник: {esc(f['owner'])}")
    return ", ".join(parts)


def monitor_view(chat, offset, arch=False):
    f = flt.get(chat, {})
    where, args = ev_where(f)
    cutoff = time.time() - NEW_HOURS * 3600
    where += (" AND " if where else " WHERE ") + ("ts<=?" if arch else "ts>?")
    args = args + [cutoff]
    total = db.execute("SELECT COUNT(*) FROM events" + where, args).fetchone()[0]
    rows = db.execute("SELECT ts,col,num,owner,model,backdrop FROM events" + where +
                      " ORDER BY ts DESC LIMIT ? OFFSET ?", args + [PAGE, offset]).fetchall()
    per = db.execute("SELECT col, COUNT(*) FROM events" + where + " GROUP BY col ORDER BY 2 DESC", args).fetchall()
    lines = [f"📁 <b>Архів</b> (старші за {NEW_HOURS} год)" if arch
             else f"📡 <b>Моніторинг</b> (нові за {NEW_HOURS} год)"]
    ft = flt_text(f)
    if ft:
        lines.append(f"🔎 {ft}")
    lines.append(f"NFT: <b>{total}</b>")
    if per:
        lines.append(" · ".join(f"{esc(NAME.get(c, c))}: {n}" for c, n in per))
    lines.append("")
    if not rows:
        lines.append("Архів порожній." if arch else "Нових NFT поки немає.")
    kb = []
    for ts, col, num, owner, model, backdrop in rows:
        nm = NAME.get(col, col)
        tag = owner_tag(owner)
        lines.append(f"<b>{esc(nm)} #{num}</b> · {fmt_time(ts)}\n{link(col, num)}\n👤 {owner_html(owner)}"
                     + (f" · <code>{esc(tag)}</code>" if tag else "")
                     + f"\n🎨 {esc(model)} · 🖼 {esc(backdrop)}\n")
    cb = "arc" if arch else "mon"
    nav = []
    if offset > 0:
        nav.append(B(text="◀️ Назад", callback_data=f"{cb}:{max(0, offset - PAGE)}"))
    nav.append(B(text=f"🔄 {offset // PAGE + 1}", callback_data=f"{cb}:{offset}"))
    if offset + PAGE < total:
        nav.append(B(text="Далі ▶️", callback_data=f"{cb}:{offset + PAGE}"))
    kb.append(nav)
    kb.append([B(text="🔎 Фільтри", callback_data="flt"),
               B(text="📡 Нові" if arch else "📁 Архів", callback_data="mon:0" if arch else "arc:0")])
    kb.append([B(text="⬅️ Меню", callback_data="home")])
    return "\n".join(lines), KB(inline_keyboard=kb)


def filter_view(chat):
    f = flt.get(chat, {})
    text = "🔎 <b>Фільтри</b>\n" + (flt_text(f) or "Фільтрів немає")
    rows = [
        [B(text="🎁 Подарунок", callback_data="fk:col"), B(text="🎨 Модель", callback_data="fk:model")],
        [B(text="🖼 Фон", callback_data="fk:backdrop"), B(text="👤 Власник", callback_data="fo")],
        [B(text="✖️ Скинути", callback_data="fx"), B(text="📡 Показати", callback_data="mon:0")],
    ]
    return text, KB(inline_keyboard=rows)


def options_view(chat, kind):
    f = flt.get(chat, {})
    where, args = ev_where(f, skip=kind)
    vals = db.execute(f"SELECT {kind}, COUNT(*) c FROM events{where} GROUP BY {kind} "
                      f"HAVING {kind}!='' ORDER BY c DESC LIMIT 12", args).fetchall()
    opts[chat] = [v[0] for v in vals]
    title = {"col": "подарунок", "model": "модель", "backdrop": "фон"}[kind]
    text = f"🔎 Обери {title}:" if vals else "Поки немає нових NFT для вибору."
    rows, row = [], []
    for i, (v, c) in enumerate(vals):
        label = NAME.get(v, v) if kind == "col" else v
        row.append(B(text=f"{label} ({c})", callback_data=f"fv:{kind}:{i}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([B(text="⬅️ Назад", callback_data="flt")])
    return text, KB(inline_keyboard=rows)


bd_opts = {}
BD_PER_PAGE = 12


def settings_view():
    sel = bd_selected()
    text = "⚙️ <b>Налаштування</b>\n\n🖼 Фони для сповіщень: " + (", ".join(esc(x) for x in sel) if sel else "усі")
    if sel:
        text += ("\n\nПро нові NFT з іншими фонами сповіщень не буде, "
                 "але вони все одно з'являться в «📡 Моніторинг».")
    rows = [[B(text="🖼 Вибрати фони", callback_data="bds:0")]]
    if sel:
        rows.append([B(text="✖️ Сповіщати про всі фони", callback_data="bdx")])
    rows.append([B(text="⬅️ Меню", callback_data="home")])
    return text, KB(inline_keyboard=rows)


def bd_view(chat, page=0):
    sel = {x.lower() for x in bd_selected()}
    cnt = {}
    for (b,) in db.execute("SELECT backdrop FROM events WHERE backdrop!=''"):
        k = base_name(b)
        if k:
            cnt[k] = cnt.get(k, 0) + 1
    names = list(cnt)
    low_names = {x.lower() for x in names}
    for x in bd_selected():  # вибрані вручну фони без збігів у знайдених NFT теж показуємо (без дублів)
        if x.lower() not in low_names:
            names.append(x)
            low_names.add(x.lower())
    names.sort(key=lambda x: (-cnt.get(x, 0), x.lower()))
    bd_opts[chat] = names
    pages = max(1, (len(names) + BD_PER_PAGE - 1) // BD_PER_PAGE)
    page = max(0, min(page, pages - 1))
    text = ("🖼 <b>Фони NFT</b>\nНатискай, щоб увімкнути чи вимкнути фон. Сповіщення приходитимуть лише про "
            "вибрані фони. Якщо нічого не вибрано, приходять про всі.")
    if not names:
        text += "\n\nПоки не знайдено жодної NFT. Додай фон вручну."
    rows, row = [], []
    for i, name in enumerate(names[page * BD_PER_PAGE:(page + 1) * BD_PER_PAGE]):
        idx = page * BD_PER_PAGE + i
        label = ("✅ " if name.lower() in sel else "⬜ ") + name + (f" ({cnt[name]})" if name in cnt else "")
        row.append(B(text=label, callback_data=f"bdt:{idx}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    if pages > 1:
        rows.append([B(text="◀️", callback_data=f"bds:{(page - 1) % pages}"),
                     B(text=f"📄 {page + 1}/{pages}", callback_data=f"bds:{page}"),
                     B(text="▶️", callback_data=f"bds:{(page + 1) % pages}")])
    rows.append([B(text="➕ Додати фон", callback_data="bda"), B(text="✖️ Скинути", callback_data="bdx")])
    rows.append([B(text="⬅️ Налаштування", callback_data="set")])
    return text, KB(inline_keyboard=rows)


def stats_view():
    now = time.time()
    d, w = now - 86400, now - 7 * 86400
    day = db.execute("SELECT COUNT(*) FROM events WHERE ts>?", (d,)).fetchone()[0]
    week = db.execute("SELECT COUNT(*) FROM events WHERE ts>?", (w,)).fetchone()[0]
    lines = ["📊 <b>Статистика</b>", f"🆕 За 24 години: <b>{day}</b>", f"🗓 За 7 днів: <b>{week}</b>", ""]
    per = db.execute("SELECT col, SUM(ts>?), COUNT(*) FROM events WHERE ts>? GROUP BY col ORDER BY 3 DESC",
                     (d, w)).fetchall()
    if per:
        lines.append("<b>По подарунках</b> (доба / тиждень):")
        lines += [f"• {esc(NAME.get(c, c))}: {a} / {b}" for c, a, b in per]
        lines.append("")
    for title, key in (("🎨 Топ моделей за тиждень", "model"), ("🖼 Топ фонів за тиждень", "backdrop")):
        rows = db.execute(f"SELECT {key}, COUNT(*) c FROM events WHERE ts>? AND {key}!='' "
                          f"GROUP BY {key} ORDER BY c DESC LIMIT 3", (w,)).fetchall()
        if rows:
            lines.append(f"<b>{title}</b>")
            lines += [f"• {esc(r[0])}: {r[1]}" for r in rows]
            lines.append("")
    if not per:
        lines.append("Нових NFT за цей час ще не було.")
    return "\n".join(lines), KB(inline_keyboard=[[B(text="⬅️ Меню", callback_data="home")]])


# ---------- сповіщення ----------
def gift_text(col, num, g, head="🆕", ts=None):
    tag = owner_tag(g["owner"])
    lines = [link(col, num), "",
             f"{head} <b>{esc(NAME.get(col, col))} #{num}</b>", "",
             f"👤 Власник: {owner_html(g['owner'])}",
             f"🏷 Нік: <code>{esc(tag)}</code>" if tag else "🏷 Нік: приховано або немає",
             f"🎨 Модель: {esc(g['model'])}",
             f"🖼 Фон: {esc(g['backdrop'])}",
             f"✨ Символ: {esc(g['symbol'])}"]
    if g.get("qty"):
        lines.append(f"📦 Випущено: {esc(g['qty'])}")
    if ts:
        lines.append(f"🕒 Знайдено: {fmt_time(ts)}")
    return "\n".join(lines)


def nft_card(col, num, g):
    return gift_text(col, num, g, "🆕", time.time()), None


# ---------- стеження ----------
async def check_new(bot, col):
    """Перевіряє порожні клітинки (прогалини до найбільшого номера) і вікно за ним."""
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
            if not bd_allowed(g["backdrop"]):
                continue  # фон не вибрано в налаштуваннях: без сповіщення, але в «Моніторинг» запис є
            pushed += 1
            if pushed <= MAX_PUSH:
                text, mk = nft_card(col, n, g)
                await push(bot, text, mk, True)
            elif pushed == MAX_PUSH + 1:
                await push(bot, f"…і ще нові {esc(NAME.get(col, col))}, дивись «📡 Моніторинг».")
        db.commit()

    cnt, mx = db.execute("SELECT COUNT(*), MAX(num) FROM known WHERE col=?", (col,)).fetchone()
    mx = mx or 0
    holes = []
    if cnt < mx:
        have = {r[0] for r in db.execute("SELECT num FROM known WHERE col=?", (col,))}
        holes = [n for n in range(1, mx + 1) if n not in have]
    if holes and time.time() - float(kv_get(f"holes_ts:{col}", 0)) >= 3600:
        kv_set(f"holes_ts:{col}", time.time())
        off = int(kv_get(f"off:{col}", 0)) % len(holes)
        kv_set(f"off:{col}", off + MAX_RECHECK)
        got = await probe(holes[off:off + MAX_RECHECK])
        if got:  # номер нижче максимального — це пропущений під час сканування, а не новий: додаємо тихо
            db.executemany("INSERT OR IGNORE INTO known VALUES(?,?)", [(col, n) for n, _ in got])
            db.commit()
    while True:
        found = await probe(list(range(mx + 1, mx + 1 + WINDOW)))
        if not found:
            break
        await register(found)
        mx = max(n for n, _ in found)
    db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
    db.commit()
    if pushed:
        await bump_menu(bot)


async def strong_exists(col, n, tries=5):
    """Існування номера з повторами. Під навантаженням Telegram віддає порожню сторінку замість даних,
    тому «немає» приймаємо лише якщо контрольний номер 1 одразу після цього відповів нормально."""
    for _ in range(6):
        for i in range(tries):
            if isinstance(await fetch_gift(col, n), dict):
                return True
            await asyncio.sleep(min(i + 2, 5))
        if n == 1 or isinstance(await fetch_gift(col, 1), dict):
            return False
        await asyncio.sleep(60)  # схоже на тимчасове блокування: чекаємо й повторюємо
    return False


async def search_from(col, lo, limit, tries):
    """Найбільший існуючий номер, починаючи з lo (стрибки вдвічі, потім бінарний пошук)."""
    step = 1
    while True:
        n = lo + step
        if n > limit:
            hi = limit + 1
            break
        if await strong_exists(col, n, tries):
            lo = n
            kv_set(f"flo:{col}", lo)
            step *= 2
        else:
            hi = n
            break
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if await strong_exists(col, mid, tries):
            lo = mid
            kv_set(f"flo:{col}", lo)
        else:
            hi = mid
    return lo


async def find_frontier(col):
    """Останній існуючий номер подарунка (0 = не вдалося знайти). Пошук іде до SCAN_LIMIT.
    Хибно «порожня» відповідь можлива, а хибно «є дані» ні, тому результат лише занижується.
    Тож пошук повторюється від знайденого номера, доки 3 запуски поспіль не знаходять нічого більшого."""
    if not await strong_exists(col, 1, 12):
        return 0
    kv_set(f"flo:{col}", 1)
    last = await search_from(col, 1, SCAN_LIMIT, 5)
    stable = 0
    while stable < 3:
        new = await search_from(col, last, SCAN_LIMIT, 5)
        if new > last:
            last, stable = new, 0
        else:
            stable += 1
    return last


def fill_known(col, upto):
    for start in range(1, upto + 1, 50000):
        db.executemany("INSERT OR IGNORE INTO known VALUES(?,?)",
                       ((col, n) for n in range(start, min(start + 50000, upto + 1))))
    db.commit()


async def scan_full(bot, col):
    """Перебір кожного номера 1..SCAN_LIMIT. VERIFY=0: швидко, без контрольних запитів і повторів.
    VERIFY=1: надійніше (контрольні запити до №1 і повтори), але у 3–5 разів повільніше."""
    async def one(n):
        async with SEM:
            return n, await fetch_gift(col, n)

    row = db.execute("SELECT frontier, pos, found FROM snap WHERE col=? AND done=0", (col,)).fetchone()
    if not row:
        return
    frontier, pos, found = min(row[0], SCAN_LIMIT), row[1], row[2]
    if pos == 0 and found == 0 and not await exists_retry(col, 1):
        for t in ("watch", "snap"):
            db.execute(f"DELETE FROM {t} WHERE col=?", (col,))
        db.commit()
        await push(bot, f"⚠️ <b>{esc(NAME.get(col, col))}</b>: не знайшов сторінку {link(col, 1)} "
                        f"(можливо, інша назва в посиланні). Стеження вимкнено.")
        return
    mx0 = db.execute("SELECT MAX(num) FROM known WHERE col=?", (col,)).fetchone()[0] or 0
    empty_run = max(0, pos - mx0)
    size, ok_streak = CHUNK, 0
    while pos < frontier:
        if not db.execute("SELECT 1 FROM snap WHERE col=? AND done=0", (col,)).fetchone():
            return  # стеження вимкнули
        nums = list(range(pos + 1, min(pos + size, frontier) + 1))
        if not VERIFY:
            await wait_unblocked(col)  # перед шматком: Telegram не блокує? Якщо блокує, чекаємо 1 хв
            mx = db.execute("SELECT MAX(num) FROM known WHERE col=?", (col,)).fetchone()[0] or 0
            cur = await asyncio.gather(*(one(n) for n in nums))
            hitset = {n for n, g in cur if isinstance(g, dict)}
            errored = [n for n, g in cur if g == "error"]
            if errored:  # мережеві збої перепитуємо один раз
                await asyncio.sleep(3)
                cur = await asyncio.gather(*(one(n) for n in errored))
                hitset |= {n for n, g in cur if isinstance(g, dict)}
            if not await exists(col, 1):  # після шматка Telegram почав блокувати: результати не беремо
                set_blocked(col, True)
                size, ok_streak = max(20, size // 2), 0
                await asyncio.sleep(60)
                continue
            for _ in range(3):  # номери йдуть підряд: «порожнє» нижче знайденого — підозріле, перепитуємо
                top = max([mx] + list(hitset))
                gaps = [n for n in nums if n not in hitset and n < top]
                if not gaps:
                    break
                await asyncio.sleep(5)
                cur = await asyncio.gather(*(one(n) for n in gaps))
                hitset |= {n for n, g in cur if isinstance(g, dict)}
            ok_streak += 1
            if ok_streak >= 3 and size < CHUNK:
                size, ok_streak = min(CHUNK, size * 2), 0
        else:
            mx = db.execute("SELECT MAX(num) FROM known WHERE col=?", (col,)).fetchone()[0] or 0
            hitset, pending = set(), nums
            for attempt in range(3):
                if attempt:
                    await asyncio.sleep(4 * attempt)
                canary_before = isinstance(await fetch_gift(col, 1), dict)
                try:
                    cur = await asyncio.gather(*(one(n) for n in pending))
                except Exception as e:
                    print("scan error", e)
                    continue
                hitset |= {n for n, g in cur if isinstance(g, dict)}
                errored = {n for n, g in cur if g == "error"}
                canary_after = isinstance(await fetch_gift(col, 1), dict)
                top = max([mx] + list(hitset))
                # номери йдуть підряд: «порожнє» нижче знайденого номера означає, що Telegram нас обмежив
                if canary_before and canary_after:
                    pending = [n for n in nums if n not in hitset and (n < top or n in errored)]
                else:
                    pending = [n for n in nums if n not in hitset]  # блокування: перевіряємо все неперевірене ще раз
                if not pending and canary_before and canary_after:
                    break
                if not (canary_before and canary_after):
                    await asyncio.sleep(20)  # схоже на блокування: коротка пауза
        hit_rows = [(col, n) for n in nums if n in hitset]
        db.executemany("INSERT OR IGNORE INTO known VALUES(?,?)", hit_rows)
        found += len(hit_rows)
        pos = nums[-1]
        for n in nums:
            empty_run = 0 if n in hitset else empty_run + 1
        if STOP_AFTER_EMPTY and empty_run >= STOP_AFTER_EMPTY:
            frontier = pos
            db.execute("UPDATE snap SET frontier=? WHERE col=?", (frontier, col))
        db.execute("UPDATE snap SET pos=?, found=? WHERE col=?", (pos, found, col))
        db.commit()
        if STOP_AFTER_EMPTY and empty_run >= STOP_AFTER_EMPTY:
            break
    mx = db.execute("SELECT MAX(num) FROM known WHERE col=?", (col,)).fetchone()[0] or 0
    total = db.execute("SELECT COUNT(*) FROM known WHERE col=?", (col,)).fetchone()[0]
    db.execute("UPDATE snap SET done=1, frontier=?, pos=?, found=? WHERE col=?", (frontier, pos, total, col))
    db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
    db.commit()
    kv_set(f"fixed:{col}", 1)
    holes = mx - total
    extra = f"\nПорожніх клітинок до №{mx}: {holes}, перевірятиму їх регулярно." if holes > 0 else ""
    await push(bot, f"✅ <b>{esc(NAME.get(col, col))}</b>: знайдено <b>{total}</b> NFT, запам'ятав усі номери "
                    f"(перевірено 1–{frontier}).{extra}\nДалі стежу за новими.")
    await bump_menu(bot)


async def snapshot_loop(bot):
    """Знаходить останній номер кожного подарунка й запам'ятовує, що всі номери до нього існують."""
    while True:
        row = db.execute("SELECT col FROM snap WHERE done=0 LIMIT 1").fetchone()
        if SCAN_MODE == "full":
            if row:
                await scan_full(bot, row[0])
                continue
            stale = [r[0] for r in db.execute("SELECT col FROM snap WHERE done=1").fetchall()
                     if not kv_get(f"fixed:{r[0]}")]
            if stale:  # дані з хибних версій: скидаємо й скануємо наново
                for c in stale:
                    db.execute("DELETE FROM known WHERE col=?", (c,))
                    db.execute("UPDATE snap SET done=0, pos=0, found=0, frontier=? WHERE col=?", (SCAN_LIMIT, c))
                db.commit()
                continue
            await asyncio.sleep(5)
            continue
        if row:
            col = row[0]
        else:  # старі збережені дані могли бути хибними: перераховуємо їх один раз
            todo = [r[0] for r in db.execute("SELECT col FROM snap WHERE done=1").fetchall()
                    if not kv_get(f"fixed:{r[0]}")]
            if not todo:
                await asyncio.sleep(5)
                continue
            col = todo[0]
        kv_set(f"phase:{col}", "find")
        try:
            last = await find_frontier(col)
        except Exception as e:
            print("frontier error", col, e)
            await asyncio.sleep(30)
            continue
        kv_set(f"phase:{col}", "")
        if not db.execute("SELECT 1 FROM snap WHERE col=?", (col,)).fetchone():
            continue  # стеження вимкнули, поки шукав
        name = esc(NAME.get(col, col))
        if last == 0:
            fails = int(kv_get(f"fail:{col}", 0)) + 1
            kv_set(f"fail:{col}", fails)
            if fails < 5:  # схоже на тимчасове блокування Telegram: чекаємо й пробуємо знову
                await asyncio.sleep(120)
                continue
            kv_set(f"fail:{col}", 0)
            for t in ("watch", "snap"):
                db.execute(f"DELETE FROM {t} WHERE col=?", (col,))
            db.commit()
            await push(bot, f"⚠️ <b>{name}</b>: після 5 спроб не вдалося знайти NFT (Telegram не відповідає "
                            f"або в посиланні інша назва). Спробуй ввімкнути стеження пізніше.")
            continue
        kv_set(f"fail:{col}", 0)
        fill_known(col, last)
        total = db.execute("SELECT COUNT(*) FROM known WHERE col=?", (col,)).fetchone()[0]
        db.execute("UPDATE snap SET frontier=?, pos=?, found=?, done=1 WHERE col=?", (last, last, total, col))
        db.execute("UPDATE watch SET last=? WHERE col=?", (last, col))
        db.commit()
        kv_set(f"fixed:{col}", 1)
        await push(bot, f"✅ <b>{name}</b>: останній номер <b>{last}</b>, запам'ятав усі номери "
                        f"1–{last} (<b>{total}</b> NFT). Далі стежу за новими.")
        await bump_menu(bot)


async def watcher_loop(bot):
    while True:
        cols = db.execute("SELECT w.col FROM watch w JOIN snap s ON s.col=w.col WHERE s.done=1").fetchall()
        for (col,) in cols:
            if not kv_get(f"fixed:{col}"):
                continue
            try:
                await check_new(bot, col)
            except Exception as e:
                print("watch error", col, e)
        waited = 0
        while waited < MODES[kv_get("mode", "slow")]:
            await asyncio.sleep(1)
            waited += 1


async def digest_loop(bot):
    while True:
        now = local_now()
        nxt = now.replace(hour=DIGEST_HOUR, minute=0, second=0, microsecond=0)
        if nxt <= now:
            nxt += timedelta(days=1)
        await asyncio.sleep((nxt - now).total_seconds())
        since = float(kv_get("digest_ts", time.time() - 86400))
        kv_set("digest_ts", time.time())
        ev = db.execute("SELECT col,num,owner FROM events WHERE ts>? ORDER BY ts", (since,)).fetchall()
        if not ev:
            await push(bot, "📅 <b>Підсумок за добу</b>\nНових NFT не було.")
        else:
            lines = [f"📅 <b>Підсумок за добу</b>: нових NFT <b>{len(ev)}</b>", ""]
            for col, num, owner in ev[:100]:
                lines.append(f'• {esc(NAME.get(col, col))} <a href="{link(col, num)}">#{num}</a> — {owner_html(owner)}')
            if len(ev) > 100:
                lines.append(f"…і ще {len(ev) - 100}")
            chunk = []
            for ln in lines:
                if sum(len(x) + 1 for x in chunk) + len(ln) > 3500:
                    await push(bot, "\n".join(chunk))
                    chunk = []
                chunk.append(ln)
            if chunk:
                await push(bot, "\n".join(chunk))
        await bump_menu(bot)


# ---------- обробники ----------
dp = Dispatcher()


class Guard(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = data.get("event_from_user")
        if OWNER_ID and user and user.id != OWNER_ID:
            return None
        return await handler(event, data)


dp.update.outer_middleware(Guard())


@dp.message(Command("start", "menu"))
async def start(m: Message):
    db.execute("INSERT OR IGNORE INTO subs VALUES(?)", (m.chat.id,))
    db.commit()
    await drop(m.bot, m.chat.id, m.message_id)
    await open_home(m.bot, m.chat.id)


@dp.callback_query()
async def router(c: CallbackQuery):
    bot, chat, mid, d = c.bot, c.message.chat.id, c.message.message_id, c.data
    kv_set(f"menu:{chat}", mid)
    answered = False

    async def ack(text=None):
        nonlocal answered
        if not answered:
            answered = True
            try:
                await c.answer(text)
            except Exception:
                pass

    async def show(view):
        text, markup = view
        await edit(bot, chat, mid, text, markup)

    if d == "home":
        await show(home_view())
    elif d == "mode":
        kv_set("mode", "fast" if kv_get("mode", "slow") == "slow" else "slow")
        await show(home_view())
        await ack("Режим змінено")
    elif d.startswith("col:"):
        await show(gift_view(d[4:]))
    elif d.startswith("watch:"):
        slug = d[6:]
        if db.execute("SELECT 1 FROM watch WHERE col=?", (slug,)).fetchone():
            db.execute("DELETE FROM watch WHERE col=?", (slug,))
            for t in ("known", "snap"):
                db.execute(f"DELETE FROM {t} WHERE col=?", (slug,))
            db.commit()
            await ack("Стеження вимкнено")
        else:
            await ack("Перевіряю…")
            if not await exists(slug, 1):
                await edit(bot, chat, mid,
                           f"Не знайшов сторінку {link(slug, 1)}.\nМожливо, у цього подарунка інша назва в посиланні. "
                           "Відкрий такий подарунок у Telegram і скинь мені його посилання.",
                           KB(inline_keyboard=[[B(text="⬅️ Назад", callback_data="home")]]))
                return
            db.execute("INSERT OR REPLACE INTO watch VALUES(?,?,?,?)", (slug, 0, 0, time.time()))
            db.execute("INSERT OR REPLACE INTO snap VALUES(?,?,?,?,?)", (slug, SCAN_LIMIT, 0, 0, 0))
            db.commit()
        await show(gift_view(slug))
    elif d.startswith("num:"):
        slug = d[4:]
        waiting[c.from_user.id] = {"kind": "num", "slug": slug, "chat": chat, "msg": mid}
        await show((f"🔢 Напиши номер для <b>{esc(NAME.get(slug, slug))}</b>, наприклад 69",
                    KB(inline_keyboard=[[B(text="⬅️ Назад", callback_data=f"col:{slug}")]])))
    elif d.startswith("cn:"):
        flt[chat] = {"col": d[3:]}
        await show(monitor_view(chat, 0))
    elif d.startswith("mon:"):
        await show(monitor_view(chat, int(d[4:])))
    elif d == "flt":
        await show(filter_view(chat))
    elif d.startswith("fk:"):
        kind = d[3:]
        if kind in ("col", "model", "backdrop"):
            await show(options_view(chat, kind))
    elif d.startswith("fv:"):
        _, kind, idx = d.split(":")
        try:
            flt.setdefault(chat, {})[kind] = opts[chat][int(idx)]
        except (KeyError, IndexError):
            pass
        await show(monitor_view(chat, 0))
    elif d == "fo":
        waiting[c.from_user.id] = {"kind": "owner", "chat": chat, "msg": mid}
        await show(("👤 Напиши ім'я або @username власника",
                    KB(inline_keyboard=[[B(text="⬅️ Назад", callback_data="flt")]])))
    elif d == "fx":
        flt[chat] = {}
        await show(filter_view(chat))
    elif d.startswith("arc:"):
        await show(monitor_view(chat, int(d[4:]), True))
    elif d.startswith("rescan:"):
        slug = d[7:]
        for t in ("known", "snap"):
            db.execute(f"DELETE FROM {t} WHERE col=?", (slug,))
        db.execute("INSERT OR REPLACE INTO snap VALUES(?,?,?,?,?)", (slug, SCAN_LIMIT, 0, 0, 0))
        db.commit()
        await ack("Пересканую з нуля…")
        await show(gift_view(slug))
    elif d.startswith("nums:"):
        await show(nums_view(d[5:]))
    elif d == "watchall":
        await ack("Підключаю всі подарунки…")
        todo = [(n, sl) for n, sl in GIFTS.items()
                if not db.execute("SELECT 1 FROM watch WHERE col=?", (sl,)).fetchone()]
        oks = await asyncio.gather(*(exists_retry(sl) for _, sl in todo))
        added, bad = [], []
        for (name, slug), ok in zip(todo, oks):
            if ok:
                db.execute("INSERT OR REPLACE INTO watch VALUES(?,?,?,?)", (slug, 0, 0, time.time()))
                db.execute("INSERT OR REPLACE INTO snap VALUES(?,?,?,?,?)", (slug, SCAN_LIMIT, 0, 0, 0))
                added.append(name)
            else:
                bad.append(name)
        db.commit()
        text = "👀 <b>Стежу за всіма подарунками</b>\n"
        text += (f"Підключив: <b>{len(added)}</b>. Скануватиму їх по черзі, про кожен напишу, коли буде готово.\n"
                 if added else "Усі доступні подарунки вже підключені.\n")
        if bad:
            text += f"\nНе знайшов сторінки для: {esc(', '.join(bad))} (інша назва в посиланні)."
        await show((text, KB(inline_keyboard=[[B(text="⬅️ Меню", callback_data="home")]])))
    elif d == "test":
        await ack("Тестую…")
        await show((await conn_test(), KB(inline_keyboard=[[B(text="🔄 Ще раз", callback_data="test"),
                                                           B(text="⬅️ Меню", callback_data="home")]])))
    elif d == "find":
        waiting[c.from_user.id] = {"kind": "link", "chat": chat, "msg": mid}
        await show(("🔍 <b>Власник за посиланням</b>\nНадішли посилання на NFT, наприклад\n"
                    "<code>https://t.me/nft/PlushPepe-123</code>",
                    KB(inline_keyboard=[[B(text="⬅️ Меню", callback_data="home")]])))
    elif d == "set":
        await show(settings_view())
    elif d.startswith("bds:"):
        await show(bd_view(chat, int(d[4:])))
    elif d.startswith("bdt:"):
        idx = int(d[4:])
        try:
            name = bd_opts[chat][idx]
        except (KeyError, IndexError):
            name = None
        if name:
            sel = bd_selected()
            if name.lower() in {x.lower() for x in sel}:
                sel = [x for x in sel if x.lower() != name.lower()]
            else:
                sel.append(name)
            kv_set("bd_sel", json.dumps(sel, ensure_ascii=False))
        await show(bd_view(chat, idx // BD_PER_PAGE))
    elif d == "bdx":
        kv_set("bd_sel", "[]")
        await show(bd_view(chat, 0))
    elif d == "bda":
        waiting[c.from_user.id] = {"kind": "bd", "chat": chat, "msg": mid}
        await show(("🖼 Напиши назву фону (можна кілька через кому), наприклад <code>Rifle Green</code>",
                    KB(inline_keyboard=[[B(text="⬅️ Назад", callback_data="bds:0")]])))
    elif d.startswith("hp:"):
        await show(home_view(int(d[3:])))
    elif d == "gs":
        waiting[c.from_user.id] = {"kind": "gift", "chat": chat, "msg": mid}
        await show(("🔎 Напиши частину назви подарунка, наприклад <code>pepe</code> або <code>cap</code>",
                    KB(inline_keyboard=[[B(text="⬅️ Меню", callback_data="home")]])))
    elif d == "stat":
        await show(stats_view())
    await ack()


@dp.message(F.text)
async def on_text(m: Message):
    if m.text.startswith("/"):
        return
    bot, chat = m.bot, m.chat.id
    w = waiting.pop(m.from_user.id, None)
    await drop(bot, chat, m.message_id)
    if not w:
        return
    txt = m.text.strip()
    if w["kind"] == "num":
        if not txt.isdigit():
            waiting[m.from_user.id] = w
            return
        slug, num = w["slug"], int(txt)
        g = await fetch_gift(slug, num)
        name = esc(NAME.get(slug, slug))
        if isinstance(g, dict):
            text = gift_text(slug, num, g, "🎁")
        elif g is None:
            text = f"🎁 <b>{name} #{num}</b>\n\nТакого номера ще немає."
        else:
            text = f"🎁 <b>{name} #{num}</b>\n\nНе вдалося перевірити, спробуй пізніше."
        rows = [[B(text="🔢 Інший номер", callback_data=f"num:{slug}"), B(text="⬅️ Назад", callback_data=f"col:{slug}")]]
        await edit(bot, w["chat"], w["msg"], text, KB(inline_keyboard=rows), preview=isinstance(g, dict))
    elif w["kind"] == "link":
        back = KB(inline_keyboard=[[B(text="⬅️ Меню", callback_data="home")]])
        mm = re.search(r"t\.me/nft/([A-Za-z0-9_]+)-(\d+)", txt)
        if not mm:
            waiting[m.from_user.id] = w
            return await edit(bot, w["chat"], w["msg"],
                              "Не схоже на посилання NFT. Надішли у вигляді\n<code>https://t.me/nft/PlushPepe-123</code>", back)
        slug, num = mm.group(1), int(mm.group(2))
        g = await fetch_gift(slug, num)
        name = esc(NAME.get(slug, slug))
        rows = [[B(text="🔍 Ще одне посилання", callback_data="find"), B(text="⬅️ Меню", callback_data="home")]]
        if isinstance(g, dict):
            text = gift_text(slug, num, g, "🔍")
        elif g is None:
            text = f"🔍 <b>{name} #{num}</b>\n\nТакої NFT не знайшов."
        else:
            text = f"🔍 <b>{name} #{num}</b>\n\nНе вдалося перевірити, спробуй пізніше."
        await edit(bot, w["chat"], w["msg"], text, KB(inline_keyboard=rows), preview=isinstance(g, dict))
    elif w["kind"] == "gift":
        q = re.sub(r"[^a-z0-9]", "", txt.lower())
        hits = [(n, sl) for n, sl in GIFT_ITEMS if q and q in re.sub(r"[^a-z0-9]", "", n.lower())][:20]
        rows, row = [], []
        for n, sl in hits:
            row.append(B(text=n, callback_data=f"col:{sl}"))
            if len(row) == 2:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        rows.append([B(text="🔎 Ще пошук", callback_data="gs"), B(text="⬅️ Меню", callback_data="home")])
        text = f"🔎 Знайдено: <b>{len(hits)}</b>" if hits else "Нічого не знайшов. Спробуй іншу назву."
        await edit(bot, w["chat"], w["msg"], text, KB(inline_keyboard=rows))
    elif w["kind"] == "bd":
        sel = bd_selected()
        low = {x.lower() for x in sel}
        for part in re.split(r"[,\n]", txt):
            nm = base_name(part)
            if nm and nm.lower() not in low:
                sel.append(nm)
                low.add(nm.lower())
        kv_set("bd_sel", json.dumps(sel, ensure_ascii=False))
        text, markup = bd_view(w["chat"], 0)
        await edit(bot, w["chat"], w["msg"], text, markup)
    elif w["kind"] == "owner":
        flt.setdefault(w["chat"], {})["owner"] = txt.lstrip("@")
        text, markup = monitor_view(w["chat"], 0)
        await edit(bot, w["chat"], w["msg"], text, markup)


async def main():
    if SCAN_MODE == "frontier" and not kv_get("frontier_migrated"):
        for (c,) in db.execute("SELECT col FROM snap WHERE done=1").fetchall():
            db.execute("DELETE FROM known WHERE col=?", (c,))
            db.execute("UPDATE snap SET done=0, pos=0, found=0, frontier=? WHERE col=?", (SCAN_LIMIT, c))
        db.commit()
        kv_set("frontier_migrated", 1)
    bot = Bot(TOKEN)
    asyncio.create_task(watcher_loop(bot))
    asyncio.create_task(snapshot_loop(bot))
    asyncio.create_task(digest_loop(bot))
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
