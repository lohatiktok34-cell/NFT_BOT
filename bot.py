"""
Telegram-бот: стежить за новими NFT-подарунками.
Один «екран» у чаті (редагується на місці), картки нових NFT з кнопкою-посиланням,
фільтри, статистика, щоденний підсумок.
Запуск: BOT_TOKEN=xxx python bot.py
"""
import asyncio, html, os, re, sqlite3, time
from datetime import datetime, timedelta, timezone

import aiohttp
from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandObject
from aiogram.types import CallbackQuery
from aiogram.types import InlineKeyboardButton as B
from aiogram.types import InlineKeyboardMarkup as KB
from aiogram.types import Message

TOKEN = os.environ["BOT_TOKEN"]
DB_PATH = os.getenv("DB_PATH") or ("/data/gifts.db" if os.path.isdir("/data") else "gifts.db")
OWNER_ID = int(os.getenv("OWNER_ID", "0"))            # 0 = доступний усім; інакше лише цей Telegram ID
UTC_OFFSET = int(os.getenv("UTC_OFFSET", "2"))        # твій часовий пояс відносно UTC
DIGEST_HOUR = int(os.getenv("DIGEST_HOUR", "9"))      # година щоденного підсумку (за твоїм часом)
CONC = int(os.getenv("CONC", "8"))                   # одночасних запитів (менше = стабільніше)
CHUNK = 200
PROXY = os.getenv("PROXY") or None                    # необов'язково: http://user:pass@host:port (якщо IP хостингу заблоковано t.me)
RPS = float(os.getenv("RPS", "15"))                   # максимум запитів на секунду до t.me (менше = менше шансів на блок)
SCAN_LIMIT = int(os.getenv("SCAN_LIMIT", "600000"))
STOP_AFTER_EMPTY = int(os.getenv("STOP_AFTER_EMPTY", "20000"))   # запасний варіант, якщо не вдалось визначити останній номер
FULL_SCAN = os.getenv("FULL_SCAN", "1") == "1"          # 1 = завжди сканувати всі номери до SCAN_LIMIT (600000); 0 = зупинятись біля останнього номера
MARGIN = int(os.getenv("MARGIN", "3000"))             # запас понад знайдений останній номер
WINDOW = int(os.getenv("WINDOW", "30"))               # скільки номерів за останнім перевіряти вперед
MAX_RECHECK = int(os.getenv("MAX_RECHECK", "2000"))
MAX_PUSH = 10
PAGE = 6
NEW_HOURS = int(os.getenv("NEW_HOURS", "36"))         # скільки годин NFT вважається «новою»
MODES = {"fast": 10, "slow": 3600}
SEM = asyncio.Semaphore(CONC)
VSEM = asyncio.Semaphore(6)   # повільніша перевірка прогалин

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
db.execute("PRAGMA journal_mode=WAL")
db.execute("PRAGMA synchronous=NORMAL")
db.executescript("""
CREATE TABLE IF NOT EXISTS watch(col TEXT PRIMARY KEY, last INTEGER, baseline INTEGER, since REAL);
CREATE TABLE IF NOT EXISTS events(ts REAL, col TEXT, num INTEGER, owner TEXT, model TEXT, backdrop TEXT, symbol TEXT);
CREATE TABLE IF NOT EXISTS known(col TEXT, num INTEGER, PRIMARY KEY(col, num));
CREATE TABLE IF NOT EXISTS snap(col TEXT PRIMARY KEY, frontier INTEGER, pos INTEGER, found INTEGER, done INTEGER);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS subs(chat_id INTEGER PRIMARY KEY);
CREATE INDEX IF NOT EXISTS ev_ts ON events(ts);
CREATE INDEX IF NOT EXISTS ev_col ON events(col, ts);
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


def tag_line(o):
    t = owner_tag(o)
    return f" (<code>{esc(t)}</code>)" if t else ""


def local_now():
    return datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=UTC_OFFSET)


def fmt_time(ts):
    return (datetime.fromtimestamp(ts, timezone.utc) + timedelta(hours=UTC_OFFSET)).strftime("%d.%m %H:%M")


def count_known(col):
    return db.execute("SELECT COUNT(*) FROM known WHERE col=?", (col,)).fetchone()[0]


def max_known(col):
    return db.execute("SELECT MAX(num) FROM known WHERE col=?", (col,)).fetchone()[0] or 0


def reset_col(slug, unwatch=False):
    """Повністю стирає запам'ятане для подарунка (і всі службові позначки)."""
    _issued.pop(slug, None)
    for t in ("known", "snap"):
        db.execute(f"DELETE FROM {t} WHERE col=?", (slug,))
    for k in ("verified", "phase", "vprog", "empty", "est", "issued", "holes_ts", "off"):
        db.execute("DELETE FROM kv WHERE k=?", (f"{k}:{slug}",))
    if unwatch:
        db.execute("DELETE FROM watch WHERE col=?", (slug,))
    else:
        db.execute("INSERT OR REPLACE INTO snap VALUES(?,?,?,?,?)", (slug, SCAN_LIMIT, 0, 0, 0))
    db.commit()


# ---------- читання сторінки подарунка ----------
ROW = re.compile(r"<tr>\s*<th[^>]*>(.*?)</th>\s*<td[^>]*>(.*?)</td>", re.S)
TAG = re.compile(r"<[^>]+>")
_session = None

# Спільна «пауза»: якщо t.me каже «забагато запитів», ВСІ запити чекають разом
_cool_until = 0.0
_strikes = 0


async def session():
    global _session
    if _session is None or _session.closed:
        _session = aiohttp.ClientSession(
            headers={"User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 "
                                   "(KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1",
                     "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                     "Accept-Language": "en-US,en;q=0.9"},
            connector=aiohttp.TCPConnector(limit=CONC * 2, ttl_dns_cache=300))
    return _session


async def gate():
    while True:
        d = _cool_until - time.monotonic()
        if d <= 0:
            return
        await asyncio.sleep(min(d, 3))


def penalize(retry_after=None):
    global _cool_until, _strikes, _rps_cur
    _strikes += 1
    _rps_cur = max(2.0, _rps_cur / 2)        # при ліміті автоматично вдвічі знижуємо швидкість
    sec = retry_after if retry_after else min(5 * 2 ** min(_strikes, 5), 120)
    _cool_until = max(_cool_until, time.monotonic() + sec)


def throttled():
    return _cool_until > time.monotonic()


_next_slot = 0.0
_issued = {}     # col -> скільки NFT випущено (зі сторінки); номери до цього числа МАЮТЬ існувати


def tries_needed(col, num):
    """Скільки порожніх відповідей підряд треба, щоб повірити, що номера немає.
    Номери в межах «випущено» мають існувати, тому порожню відповідь перепитуємо."""
    if col not in _issued:
        _issued[col] = int(kv_get(f"issued:{col}", 0) or 0)
    iss = _issued[col]
    if not iss:
        return 4
    if num <= iss:
        return 5
    if num <= iss + MARGIN:
        return 2
    return 1


_rps_cur = RPS
_ok = 0
_canary_ok = 0.0
_canary_lock = asyncio.Lock()


async def pace():
    """Рівномірно розподіляє запити в часі (не більше RPS на секунду)."""
    global _next_slot
    now = time.monotonic()
    t = max(now, _next_slot)
    _next_slot = t + 1 / _rps_cur
    if t > now:
        await asyncio.sleep(t - now)


async def blocked(col):
    """t.me під навантаженням може віддавати «порожню» сторінку навіть для існуючих NFT.
    Перевіряємо контрольний номер №1: якщо і він без даних — нас тимчасово обмежили, а не «немає»."""
    global _canary_ok
    async with _canary_lock:
        if time.monotonic() < _canary_ok:
            return False
        s = await session()
        for i in range(4):                      # t.me інколи віддає порожню сторінку навіть для №1, тому кілька спроб
            try:
                async with s.get(link(col, 1), timeout=aiohttp.ClientTimeout(total=20), proxy=PROXY) as r:
                    if r.status == 200 and parse_gift(await r.text(), 1) is not None:
                        _canary_ok = time.monotonic() + 5
                        return False
            except Exception:
                pass
            await asyncio.sleep(0.5 * (i + 1))
        return True


def parse_gift(text, num=None):
    rows = {}
    for k, v in ROW.findall(text):
        key = TAG.sub("", k).strip().lower()
        href = re.search(r'href="([^"]+)"', v)
        rows[key] = (html.unescape(TAG.sub("", v)).strip(), href.group(1) if href else None)
    if "model" not in rows:
        m = re.search(r'<meta property="og:title" content="([^"]*)"', text)
        if num is not None and m and re.search(rf"#\s*{num}\b", html.unescape(m.group(1))):
            return {"owner": "невідомо", "model": "", "backdrop": "", "symbol": ""}
        return None
    owner = rows.get("owner")
    owner_s = "невідомо"
    if owner:
        owner_s = f"{owner[0]} ({owner[1]})" if owner[1] else owner[0]
    g = lambda k: rows.get(k, ("", None))[0]
    issued = None
    for k, (v, _) in rows.items():
        if k in ("owner", "model", "backdrop", "symbol"):
            continue
        mm = re.search(r"(\d[\d\s\u00a0,.]*)/\s*(\d[\d\s\u00a0,.]*)", v)
        if mm:
            issued = int(re.sub(r"\D", "", mm.group(1)) or 0) or None
            break
    return {"owner": owner_s, "model": g("model"), "backdrop": g("backdrop"), "symbol": g("symbol"), "issued": issued}


async def fetch_gift(col, num):
    """dict — існує; None — немає; 'error' — збій мережі/ліміт (треба повторити)."""
    global _strikes, _rps_cur, _ok
    s = await session()
    misses = 0
    for attempt in range(12):
        await gate()
        await pace()
        try:
            async with s.get(link(col, num), timeout=aiohttp.ClientTimeout(total=20), proxy=PROXY) as r:
                st = r.status
                if st in (403, 429) or st >= 500:
                    ra = r.headers.get("Retry-After")
                    penalize(int(ra) if ra and ra.isdigit() else None)
                    continue
                if st != 200:
                    return None
                text = await r.text()
        except Exception:
            await asyncio.sleep(1 + attempt)
            continue
        g = parse_gift(text, num)
        if g is not None:
            _strikes = 0
            _ok += 1
            if _ok % 100 == 0:
                _rps_cur = min(RPS, _rps_cur * 1.2)
        if g is None:
            misses += 1
            if misses < tries_needed(col, num):
                await asyncio.sleep(0.3 * misses)      # порожня відповідь може бути збоєм t.me — перепитуємо
                continue
            if num != 1 and await blocked(col):
                penalize()                             # навіть №1 без даних — це справді ліміт t.me
                misses = 0
                continue
        return g
    return "error"


async def find_max(col):
    """Швидко шукає останній існуючий номер: стрибки ×2, потім двійковий пошук (десятки запитів замість сотень тисяч).
    Кожну точку перевіряє вікном із 30 номерів, щоб поодинокі прогалини не збивали пошук. 0 = не вдалось."""
    async def alive(n):
        res = await probe_all(col, range(n, n + 30), SEM, rounds=4)
        return any(isinstance(g, dict) for g in res.values())

    g1 = await fetch_gift(col, 1)
    if isinstance(g1, dict) and g1.get("issued"):
        _issued[col] = g1["issued"]
        kv_set(f"issued:{col}", g1["issued"])
        return min(g1["issued"], SCAN_LIMIT)          # на сторінці є «Випущено X/Y» — точна кількість
    if not await alive(1):
        return 0
    lo, hi, n = 1, None, 1000
    while n <= SCAN_LIMIT:
        if await alive(n):
            lo, n = n, n * 2
        else:
            hi = n
            break
    if hi is None:
        return SCAN_LIMIT
    while hi - lo > 30:
        mid = (lo + hi) // 2
        if await alive(mid):
            lo = mid
        else:
            hi = mid
    return lo + 30


async def exists(col, num):
    return isinstance(await fetch_gift(col, num), dict)


async def probe_all(col, nums, sem=SEM, rounds=3):
    """Перевіряє номери. Повертає {num: dict|None}. Помилкові перепитує (rounds=None — доки не вийде).
    Номери, які так і не вдалося перевірити, у результат не потрапляють."""
    result, todo, rnd = {}, list(nums), 0

    async def one(n):
        async with sem:
            return n, await fetch_gift(col, n)

    while todo:
        res = await asyncio.gather(*(one(n) for n in todo))
        todo = []
        for n, g in res:
            if g == "error":
                todo.append(n)
            else:
                result[n] = g
        rnd += 1
        if todo:
            if rounds is not None and rnd >= rounds:
                break
            await asyncio.sleep(min(5 * rnd, 60))
    return result


# ---------- відправка / редагування ----------
async def send(bot, chat, text, markup=None):
    return await bot.send_message(chat, text, reply_markup=markup, parse_mode="HTML",
                                  disable_web_page_preview=True)


async def edit(bot, chat, mid, text, markup=None):
    try:
        await bot.edit_message_text(text, chat_id=chat, message_id=mid, reply_markup=markup,
                                    parse_mode="HTML", disable_web_page_preview=True)
    except TelegramBadRequest as e:
        if "not modified" in str(e).lower():
            return
        m = await send(bot, chat, text, markup)
        kv_set(f"menu:{chat}", m.message_id)


async def drop(bot, chat, mid):
    try:
        await bot.delete_message(chat, mid)
    except Exception:
        pass


async def push(bot, text, markup=None):
    for (cid,) in db.execute("SELECT chat_id FROM subs").fetchall():
        try:
            await send(bot, cid, text, markup)
            await asyncio.sleep(0.05)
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


def home_view():
    watched = db.execute("SELECT COUNT(*) FROM watch").fetchone()[0]
    day = db.execute("SELECT COUNT(*) FROM events WHERE ts>?", (time.time() - 86400,)).fetchone()[0]
    total_snaps = db.execute("SELECT COUNT(*) FROM snap").fetchone()[0]
    ready = sum(1 for (c,) in db.execute("SELECT col FROM snap WHERE done=1") if kv_get(f"verified:{c}"))
    load = f"⏳ Готово до стеження: <b>{ready}</b> із <b>{total_snaps}</b>\n" if ready < total_snaps else ""
    text = (f"🎁 <b>NFT-монітор</b>\n👀 Стежу за подарунками: <b>{watched}</b>\n{load}"
            f"🆕 Нових за добу: <b>{day}</b>\n\nОбери подарунок:")
    on = {r[0] for r in db.execute("SELECT col FROM watch")}
    rows = [[B(text="📡 Моніторинг", callback_data="mon:0"), B(text="📊 Статистика", callback_data="stat")],
            [B(text="👀 Стежити за всіма подарунками", callback_data="watchall")],
            [B(text="🔍 Власник за посиланням", callback_data="find")]]
    row = []
    for name, slug in GIFTS.items():
        row.append(B(text=("👀 " if slug in on else "🎁 ") + name, callback_data=f"col:{slug}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    mode = kv_get("mode", "slow")
    rows.append([B(text=f"⏱ Перевірка: {'кожні 10 сек' if mode == 'fast' else 'щогодини'}", callback_data="mode")])
    return text, KB(inline_keyboard=rows)


def progress_text(slug, sn):
    """sn = (frontier, pos, found, done). Етап 1: сканування, етап 2: повторна перевірка порожніх."""
    wait = (f"\n⏸ t.me обмежив запити, чекаю і продовжу сам (швидкість знижено до {_rps_cur:.1f}/с)"
            if throttled() else (f"\n🐢 Швидкість: {_rps_cur:.1f} запитів/с" if _rps_cur < RPS else ""))
    if kv_get(f"phase:{slug}") == "verify" or (sn[3] and not kv_get(f"verified:{slug}")):
        vp = kv_get(f"vprog:{slug}")
        if vp:
            d, t = map(int, vp.split("/"))
            return f"🔧 Етап 2/2: перевіряю порожні клітинки: <b>{d * 100 // max(t, 1)}%</b> ({d} із {t}){wait}"
        return "🔧 Етап 2/2: готуюсь перевіряти порожні клітинки…"
    est = int(kv_get(f"est:{slug}", 0) or 0)
    if est:
        return (f"⏳ Етап 1/2: сканую номери: <b>{sn[1] * 100 // max(sn[0], 1)}%</b>\n"
                f"🔢 №{sn[1]} із {sn[0]} (останній номер приблизно {est})\n💾 Знайдено: <b>{sn[2]}</b> NFT{wait}")
    if kv_get(f"est:{slug}") is None:
        return "🔎 Шукаю останній номер колекції…" + wait
    er = int(kv_get(f"empty:{slug}", 0))
    return (f"⏳ Етап 1/2: сканую номери\n🔢 Дійшов до №<b>{sn[1]}</b>, знайдено <b>{sn[2]}</b> NFT\n"
            f"🔚 Порожніх підряд: {er} із {STOP_AFTER_EMPTY} (стоп, коли набереться){wait}")


def gift_view(slug):
    name = NAME.get(slug, slug)
    w = db.execute("SELECT last FROM watch WHERE col=?", (slug,)).fetchone()
    sn = db.execute("SELECT frontier, pos, found, done FROM snap WHERE col=?", (slug,)).fetchone()
    new = db.execute("SELECT COUNT(*) FROM events WHERE col=? AND ts>?", (slug, time.time() - NEW_HOURS * 3600)).fetchone()[0]
    if not w:
        status = "⚪️ Не стежу"
    elif sn and sn[3] and kv_get(f"verified:{slug}"):
        status = (f"👀 Стежу\n💾 Запам'ятав: <b>{count_known(slug)}</b> NFT (перевірено 1–{sn[0]})\n"
                  f"🔢 Останній номер: <b>{w[0]}</b>")
    elif sn:
        status = progress_text(slug, sn)
    else:
        status = f"👀 Стежу, останній №{w[0]}"
    text = f"🎁 <b>{esc(name)}</b>\n{status}\n🆕 Нових за {NEW_HOURS} год: <b>{new}</b>"
    rows = [
        [B(text="⛔ Не стежити" if w else "👀 Стежити за новими", callback_data=f"watch:{slug}")],
        [B(text="🆕 Нові тут", callback_data=f"cn:{slug}"), B(text="🔗 Колекція", url=link(slug, 1))],
        [B(text="🔢 Ввести номер", callback_data=f"num:{slug}"), B(text="🔄 Оновити", callback_data=f"col:{slug}")],
        [B(text="🗂 Запам'ятані номери", callback_data=f"nums:{slug}")] + (
            [B(text="♻️ Пересканувати", callback_data=f"rescan:{slug}")] if w else []),
        [B(text="⬅️ Назад", callback_data="home")],
    ]
    return text, KB(inline_keyboard=rows)


def nums_view(slug):
    name = esc(NAME.get(slug, slug))
    nums = [r[0] for r in db.execute("SELECT num FROM known WHERE col=? ORDER BY num", (slug,))]
    if not nums:
        text = f"🗂 <b>{name}</b>\nПоки нічого не запам'ятав."
    else:
        have, mx = set(nums), nums[-1]
        holes = [n for n in range(1, mx + 1) if n not in have]
        text = (f"🗂 <b>{name}</b>\n💾 Запам'ятано: <b>{len(nums)}</b> NFT\n"
                f"🔢 Від №{nums[0]} до №{mx}\n⚪️ Порожніх клітинок: <b>{len(holes)}</b>")
        if holes:
            text += "\n" + ", ".join(map(str, holes[:30])) + (" …" if len(holes) > 30 else "")
    return text, KB(inline_keyboard=[[B(text="🔧 Перевірити порожні заново", callback_data=f"fix:{slug}")],
                                     [B(text="⬅️ Назад", callback_data=f"col:{slug}")]])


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
        lines.append(f"<b>{esc(nm)} #{num}</b> · {fmt_time(ts)}\n👤 {owner_html(owner)}\n"
                     f"🎨 {esc(model)} · 🖼 {esc(backdrop)}\n")
        kb.append([B(text=f"🔗 {nm} #{num}", url=link(col, num))])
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
    where += (" AND " if where else " WHERE ") + f"{kind}!=''"
    vals = db.execute(f"SELECT {kind}, COUNT(*) c FROM events{where} GROUP BY {kind} "
                      f"ORDER BY c DESC LIMIT 12", args).fetchall()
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
def nft_card(col, num, g):
    text = (f"🆕 <b>{esc(NAME.get(col, col))} #{num}</b>\n\n"
            f"👤 Власник: {owner_html(g['owner'])}{tag_line(g['owner'])}\n"
            f"🎨 Модель: {esc(g['model'])}\n"
            f"🖼 Фон: {esc(g['backdrop'])}\n"
            f"✨ Символ: {esc(g['symbol'])}")
    return text, KB(inline_keyboard=[[B(text="🔗 Відкрити NFT", url=link(col, num))]])


# ---------- стеження ----------
async def check_new(bot, col):
    """Шукає нові NFT: вікно за найбільшим відомим номером + (раз на годину) частину порожніх клітинок."""
    pushed = 0

    async def register(found):
        nonlocal pushed
        for n, g in sorted(found):
            if db.execute("SELECT 1 FROM known WHERE col=? AND num=?", (col, n)).fetchone():
                continue
            db.execute("INSERT OR IGNORE INTO known VALUES(?,?)", (col, n))
            db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?)",
                       (time.time(), col, n, g["owner"], g["model"], g["backdrop"], g["symbol"]))
            pushed += 1
            if pushed <= MAX_PUSH:
                await push(bot, *nft_card(col, n, g))
            elif pushed == MAX_PUSH + 1:
                await push(bot, f"…і ще нові {esc(NAME.get(col, col))}, дивись «📡 Моніторинг».")
        db.commit()

    have = {r[0] for r in db.execute("SELECT num FROM known WHERE col=?", (col,))}
    mx = max(have) if have else 0
    holes = [n for n in range(1, mx + 1) if n not in have]
    if holes and time.time() - float(kv_get(f"holes_ts:{col}", 0)) >= 3600:
        kv_set(f"holes_ts:{col}", time.time())
        off = int(kv_get(f"off:{col}", 0)) % len(holes)
        kv_set(f"off:{col}", off + MAX_RECHECK)
        res = await probe_all(col, holes[off:off + MAX_RECHECK], VSEM, rounds=2)
        await register([(n, g) for n, g in res.items() if isinstance(g, dict)])
    while True:
        res = await probe_all(col, range(mx + 1, mx + 1 + WINDOW), SEM, rounds=2)
        found = [(n, g) for n, g in res.items() if isinstance(g, dict)]
        if not found:
            break
        await register(found)
        mx = max(n for n, _ in found)
    db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
    db.commit()
    if pushed:
        await bump_menu(bot)


async def verify_holes(col):
    """Повільно перевіряє ще раз усі порожні клітинки нижче найбільшого номера (захист від хибних «немає»)."""
    have = {r[0] for r in db.execute("SELECT num FROM known WHERE col=?", (col,))}
    mx = max(have) if have else 0
    holes = [n for n in range(1, mx + 1) if n not in have]
    kv_set(f"phase:{col}", "verify")
    kv_set(f"vprog:{col}", f"0/{len(holes)}")
    added, todo = 0, holes
    for rnd in range(3):                       # до 3 проходів з паузою
        still = []
        for i in range(0, len(todo), CHUNK):
            part = todo[i:i + CHUNK]
            res = await probe_all(col, part, VSEM, rounds=5)
            hit = [(col, n) for n, g in res.items() if isinstance(g, dict)]
            if hit:
                db.executemany("INSERT OR IGNORE INTO known VALUES(?,?)", hit)
                db.commit()
                added += len(hit)
            still += [n for n in part if not isinstance(res.get(n), dict)]
            if rnd == 0:
                kv_set(f"vprog:{col}", f"{min(i + CHUNK, len(holes))}/{len(holes)}")
        todo = still
        if not todo:
            break
        await asyncio.sleep(5)
    kv_set(f"phase:{col}", "")
    return added


_fixing = set()


async def recheck(bot, col):
    """Ручна повторна перевірка порожніх клітинок."""
    if col in _fixing:
        return
    _fixing.add(col)
    try:
        added = await verify_holes(col)
        total, mx = count_known(col), max_known(col)
        db.execute("UPDATE snap SET found=? WHERE col=?", (total, col))
        db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
        db.commit()
        if added:
            await push(bot, f"🔧 <b>{esc(NAME.get(col, col))}</b>: знайшов ще {added} NFT, тепер запам'ятано <b>{total}</b>.")
            await bump_menu(bot)
    except Exception as e:
        print("recheck error", col, repr(e))
    finally:
        _fixing.discard(col)


def still_scanning(col):
    return bool(db.execute("SELECT 1 FROM snap WHERE col=? AND done=0", (col,)).fetchone())


async def scan_one(bot, col, frontier, pos):
    """Сканує номери pos+1..frontier. Помилки мережі НЕ зупиняють сканування: збійні номери перепитуються."""
    if kv_get(f"est:{col}") is None and pos == 0:
        mx_est = await find_max(col)
        kv_set(f"est:{col}", mx_est)
        if mx_est and not FULL_SCAN:
            frontier = min(SCAN_LIMIT, mx_est + MARGIN)
            db.execute("UPDATE snap SET frontier=? WHERE col=?", (frontier, col))
            db.commit()
    est = int(kv_get(f"est:{col}", 0) or 0)
    frontier = min(frontier, SCAN_LIMIT)
    empty_run = max(0, pos - max_known(col))
    while pos < frontier:
        if not still_scanning(col):
            return                                      # користувач вимкнув/перезапустив
        nums = list(range(pos + 1, min(pos + CHUNK, frontier) + 1))
        res = await probe_all(col, nums, SEM, rounds=None)
        hit = [(col, n) for n in nums if isinstance(res.get(n), dict)]
        for n in nums:
            empty_run = 0 if isinstance(res.get(n), dict) else empty_run + 1
        if hit:
            db.executemany("INSERT OR IGNORE INTO known VALUES(?,?)", hit)
        pos = nums[-1]
        kv_set(f"empty:{col}", empty_run)
        if STOP_AFTER_EMPTY and not est and not FULL_SCAN and empty_run >= STOP_AFTER_EMPTY:
            frontier = pos
            db.execute("UPDATE snap SET frontier=? WHERE col=?", (frontier, col))
        db.execute("UPDATE snap SET pos=?, found=? WHERE col=?", (pos, count_known(col), col))
        db.commit()
        if frontier == pos:
            break
    if not still_scanning(col):
        return
    await verify_holes(col)
    if not db.execute("SELECT 1 FROM snap WHERE col=?", (col,)).fetchone():
        return
    total, mx = count_known(col), max_known(col)
    db.execute("UPDATE snap SET done=1, pos=?, found=? WHERE col=?", (pos, total, col))
    db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
    db.commit()
    kv_set(f"verified:{col}", 1)
    holes = mx - total
    extra = f"\nПорожніх клітинок до №{mx}: {holes}, перевірятиму їх регулярно." if holes > 0 else ""
    await push(bot, f"✅ <b>{esc(NAME.get(col, col))}</b>: знайдено <b>{total}</b> NFT, "
                    f"запам'ятав усі номери (перевірено 1–{frontier}).{extra}\nДалі стежу за новими.")
    await bump_menu(bot)


async def snapshot_loop(bot):
    """Повне сканування: запам'ятовує, які номери існують. Продовжується після перезапуску."""
    while True:
        row = db.execute("SELECT col, frontier, pos FROM snap WHERE done=0 LIMIT 1").fetchone()
        if row:
            await scan_one(bot, *row)
            continue
        # старі дані могли містити хибні «порожні» клітинки: перевіряємо їх один раз автоматично
        todo = [r[0] for r in db.execute("SELECT col FROM snap WHERE done=1").fetchall()
                if not kv_get(f"verified:{r[0]}")]
        if todo:
            col = todo[0]
            added = await verify_holes(col)
            total, mx = count_known(col), max_known(col)
            db.execute("UPDATE snap SET found=? WHERE col=?", (total, col))
            db.execute("UPDATE watch SET last=? WHERE col=?", (mx, col))
            db.commit()
            kv_set(f"verified:{col}", 1)
            if added:
                await push(bot, f"🔧 <b>{esc(NAME.get(col, col))}</b>: виправив дані, тепер запам'ятано "
                                f"<b>{total}</b> NFT (знайшов ще {added}).")
                await bump_menu(bot)
        else:
            await asyncio.sleep(5)


async def watcher_loop(bot):
    while True:
        cols = db.execute("SELECT w.col FROM watch w JOIN snap s ON s.col=w.col WHERE s.done=1").fetchall()
        for (col,) in cols:
            if not kv_get(f"verified:{col}"):
                continue
            try:
                await check_new(bot, col)
            except Exception as e:
                print("watch error", col, repr(e))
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


async def forever(name, fn, *args):
    """Перезапускає фонову задачу, якщо вона впала (раніше одна помилка тихо зупиняла сканування)."""
    while True:
        try:
            await fn(*args)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"{name} crashed: {e!r}, перезапуск через 10 с")
            await asyncio.sleep(10)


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


@dp.message(Command("test"))
async def test_cmd(m: Message):
    """/test — швидка перевірка: IP бота і чи віддає t.me дані для кількох відомих NFT."""
    s = await session()
    lines = ["🧪 <b>Тест з'єднання</b>"]
    try:
        async with s.get("https://api.ipify.org", timeout=aiohttp.ClientTimeout(total=10), proxy=PROXY) as r:
            lines.append(f"IP бота: <code>{esc(await r.text())}</code>")
    except Exception as e:
        lines.append(f"IP: не вдалось дізнатись ({esc(type(e).__name__)})")
    for n in (1, 3, 6, 7):
        try:
            async with s.get(link("MythMask", n), timeout=aiohttp.ClientTimeout(total=20), proxy=PROXY) as r:
                text, h = await r.text(), r.headers
                ok = parse_gift(text, n) is not None
                lines.append(f"MythMask-{n}: HTTP {r.status}, {len(text)} байт, {'✅ дані є' if ok else '❌ без даних'}"
                             + (f", Retry-After {esc(h['Retry-After'])}" if "Retry-After" in h else ""))
        except Exception as e:
            lines.append(f"MythMask-{n}: помилка {esc(type(e).__name__)}")
        await asyncio.sleep(1)
    for n in (2, 7):
        pat = ""
        for _ in range(5):
            try:
                async with s.get(link("MythMask", n), timeout=aiohttp.ClientTimeout(total=20), proxy=PROXY) as r:
                    pat += "✅" if parse_gift(await r.text(), n) is not None else "❌"
            except Exception:
                pat += "⚠️"
            await asyncio.sleep(1)
        lines.append(f"MythMask-{n}, 5 спроб підряд: {pat}")
    lines.append(f"Швидкість зараз: {_rps_cur:.1f} з {RPS:.0f} запитів/с")
    await send(m.bot, m.chat.id, "\n".join(lines))


@dp.message(Command("diag"))
async def diag(m: Message, command: CommandObject):
    """/diag MythMask 5 — показує, що саме віддає t.me для цього номера."""
    parts = (command.args or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        return await send(m.bot, m.chat.id, "Формат: <code>/diag MythMask 5</code>")
    col, num = parts[0], int(parts[1])
    try:
        s = await session()
        async with s.get(link(col, num), timeout=aiohttp.ClientTimeout(total=20), proxy=PROXY) as r:
            status, url, text = r.status, str(r.url), await r.text()
        keys = [TAG.sub("", k).strip() for k, _ in ROW.findall(text)]
        title = re.search(r"<title>(.*?)</title>", text, re.S)
        ogt = re.search(r'<meta property="og:title" content="([^"]*)"', text)
        body = re.sub(r"\s+", " ", html.unescape(TAG.sub(" ", text))).strip()[:400]
        res = parse_gift(text, num)
        blk = await blocked(col)
        out = (f"🛠 <b>{esc(col)}-{num}</b>\nHTTP: {status}\nURL: {esc(url)}\nДовжина: {len(text)}\n"
               f"Рядки таблиці: {esc(', '.join(keys) or 'немає')}\n"
               f"title: {esc(title.group(1).strip() if title else '-')}\n"
               f"og:title: {esc(ogt.group(1) if ogt else '-')}\n"
               f"Розпізнано як: {'існує' if res else 'НЕ існує'}\n"
               f"Випущено (зі сторінки): {res.get('issued') if res else '-'}\n"
               f"t.me обмежує запити зараз: {'ТАК' if blk else 'ні'}\n"
               f"Поточна швидкість: {_rps_cur:.1f} з {RPS:.0f} запитів/с\n\n{esc(body)}")
    except Exception as e:
        out = f"🛠 Помилка запиту: {esc(repr(e))}"
    await send(m.bot, m.chat.id, out[:3900])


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
            reset_col(slug, unwatch=True)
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
            reset_col(slug)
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
        reset_col(slug)
        await ack("Пересканую з нуля…")
        await show(gift_view(slug))
    elif d.startswith("fix:"):
        slug = d[4:]
        asyncio.create_task(recheck(bot, slug))
        await ack("Перевіряю порожні, це може зайняти хвилину")
        await show(nums_view(slug))
    elif d.startswith("nums:"):
        await show(nums_view(d[5:]))
    elif d == "watchall":
        await ack("Підключаю всі подарунки…")
        added, bad = [], []
        for name, slug in GIFTS.items():
            if db.execute("SELECT 1 FROM watch WHERE col=?", (slug,)).fetchone():
                continue
            if await exists(slug, 1):
                db.execute("INSERT OR REPLACE INTO watch VALUES(?,?,?,?)", (slug, 0, 0, time.time()))
                reset_col(slug)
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
    elif d == "find":
        waiting[c.from_user.id] = {"kind": "link", "chat": chat, "msg": mid}
        await show(("🔍 <b>Власник за посиланням</b>\nНадішли посилання на NFT, наприклад\n"
                    "<code>https://t.me/nft/PlushPepe-123</code>",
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
            text = (f"🎁 <b>{name} #{num}</b>\n\n👤 Власник: {owner_html(g['owner'])}{tag_line(g['owner'])}\n🎨 Модель: {esc(g['model'])}\n"
                    f"🖼 Фон: {esc(g['backdrop'])}\n✨ Символ: {esc(g['symbol'])}")
        elif g is None:
            text = f"🎁 <b>{name} #{num}</b>\n\nТакого номера ще немає."
        else:
            text = f"🎁 <b>{name} #{num}</b>\n\nНе вдалося перевірити, спробуй пізніше."
        rows = [[B(text="🔗 Відкрити NFT", url=link(slug, num))],
                [B(text="🔢 Інший номер", callback_data=f"num:{slug}"), B(text="⬅️ Назад", callback_data=f"col:{slug}")]]
        await edit(bot, w["chat"], w["msg"], text, KB(inline_keyboard=rows))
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
            tag = owner_tag(g["owner"])
            text = (f"🔍 <b>{name} #{num}</b>\n\n👤 Власник: {owner_html(g['owner'])}\n"
                    + (f"🏷 Тег: <code>{esc(tag)}</code>\n" if tag else "🏷 Тег: приховано або немає\n")
                    + f"🎨 Модель: {esc(g['model'])}\n🖼 Фон: {esc(g['backdrop'])}\n✨ Символ: {esc(g['symbol'])}")
            top = [B(text="🔗 Відкрити NFT", url=link(slug, num))]
            if tag:
                top.append(B(text="👤 Профіль власника", url=f"https://t.me/{tag[1:]}"))
            rows.insert(0, top)
        elif g is None:
            text = f"🔍 <b>{name} #{num}</b>\n\nТакої NFT не знайшов."
        else:
            text = f"🔍 <b>{name} #{num}</b>\n\nНе вдалося перевірити, спробуй пізніше."
        await edit(bot, w["chat"], w["msg"], text, KB(inline_keyboard=rows))
    elif w["kind"] == "owner":
        flt.setdefault(w["chat"], {})["owner"] = txt.lstrip("@")
        text, markup = monitor_view(w["chat"], 0)
        await edit(bot, w["chat"], w["msg"], text, markup)


async def main():
    bot = Bot(TOKEN)
    tasks = [asyncio.create_task(forever("watcher", watcher_loop, bot)),
             asyncio.create_task(forever("snapshot", snapshot_loop, bot)),
             asyncio.create_task(forever("digest", digest_loop, bot))]
    try:
        await dp.start_polling(bot)
    finally:
        for t in tasks:
            t.cancel()


if __name__ == "__main__":
    asyncio.run(main())
