"""
Telegram View Bot — Improved (No aiogram)
=========================================
Pure async Python bot using only:
  - aiohttp     (Telegram Bot API + view sending)
  - aiosqlite   (database)
  - python-dotenv (optional, for .env config)

Replaces the original aiogram-based bot with a hand-rolled Bot API client
and a manual update dispatcher. Adds retries, graceful shutdown, session
pooling, per-user cooldowns, smarter progress reporting, and several new
admin/user commands.

Run:
    pip install aiohttp aiosqlite python-dotenv
    python telegram_view_bot.py

Or with .env file (recommended):
    BOT_TOKEN=...
    python telegram_view_bot.py
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import re
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

import aiohttp
import aiosqlite

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ============================================================
#                        CONFIGURATION
# ============================================================
class Config:
    BOT_TOKEN: str = os.getenv("BOT_TOKEN", "8843634798:AAEcHaOz8R_4SGmJkcn_soCtTXyiAwviGVY")

    # Channels for force-join (only public channels can be auto-verified).
    CHANNELS: Dict[str, Dict[str, Any]] = {
        "ch1": {"url": "https://t.me/+yioPUEe8TDE1MGE1", "name": "Channel 1", "check": False},
        "ch2": {"url": "https://t.me/+ahPsT-KLERA0YzI1", "name": "Channel 2", "check": False},
        "ch3": {"url": "https://t.me/+lZNmZ6gtwkAwOGU1", "name": "Channel 3", "check": False},
        "ch4": {"url": "https://t.me/NGYT777GGG",       "name": "NGYT777GGG", "check": True,
                "username": "NGYT777GGG"},
    }

    FORWARD_CHANNEL: str = "@NGYT777GGG"

    ADMIN_IDS: List[int] = [int(x) for x in os.getenv("ADMIN_IDS", "5183160805,7467384643").split(",") if x]

    PREMIUM_LINK: str = os.getenv("PREMIUM_LINK", "https://t.me/BugRec")

    FREE_VIEWS: int = 100

    REFERRAL_BASE: int = 100
    REFERRAL_REWARDS: Dict[int, int] = {1: 100, 5: 700, 10: 1300}

    PROXY_HOST: str = os.getenv("PROXY_HOST", "residential.floxy.io")
    PROXY_PORT: int = int(os.getenv("PROXY_PORT", "12321"))
    PROXY_USER: str = os.getenv("PROXY_USER", "52f68b178622")
    PROXY_PASS: str = os.getenv("PROXY_PASS", "05c758b4610e")
    PROXY_URL: str = f"http://{PROXY_USER}:{PROXY_PASS}@{PROXY_HOST}:{PROXY_PORT}"

    VIEW_CONCURRENCY: int = 50
    VIEW_MAX_RETRIES: int = 2
    VIEW_PROGRESS_TICK_SEC: float = 1.5

    USER_COOLDOWN_SEC: int = 20  # per-user cooldown between view jobs
    BROADCAST_RATE_SEC: float = 0.05  # ~20 msg/sec (Telegram allows ~30 globally)

    DB_PATH: str = os.getenv("DB_PATH", "bot_data.db")

    POLL_TIMEOUT_SEC: int = 30
    POLL_ERROR_BACKOFF_SEC: int = 5


CFG = Config()

UA_LIST = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Edg/120.0.0.0",
]

# ============================================================
#                        LOGGING
# ============================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("viewbot")
logging.getLogger("aiosqlite").setLevel(logging.WARNING)
logging.getLogger("aiohttp.access").setLevel(logging.WARNING)


# ============================================================
#                  STATE CONSTANTS (FSM)
# ============================================================
STATE_IDLE = "idle"
STATE_WAITING_URL = "waiting_url"
STATE_ADMIN_BROADCAST = "admin_broadcast"
STATE_ADMIN_ADDPOINTS_UID = "admin_addpoints_uid"
STATE_ADMIN_ADDPOINTS_AMT = "admin_addpoints_amt"


# ============================================================
#                  TELEGRAM BOT API WRAPPER
# ============================================================
class TelegramBot:
    """Minimal async Telegram Bot API client built on aiohttp."""

    def __init__(self, token: str, session: aiohttp.ClientSession):
        self.token = token
        self.base = f"https://api.telegram.org/bot{token}"
        self.session = session
        self._me: Optional[dict] = None

    async def _call(self, method: str, **payload) -> Optional[dict]:
        """Call a Bot API method with simple retry on 429/5xx."""
        url = f"{self.base}/{method}"
        for attempt in range(3):
            try:
                async with self.session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=60)) as resp:
                    if resp.status == 429:
                        data = await resp.json()
                        retry_after = data.get("parameters", {}).get("retry_after", 1)
                        logger.warning(f"[tg] rate limited on {method}, sleeping {retry_after}s")
                        await asyncio.sleep(retry_after)
                        continue
                    if resp.status >= 500:
                        logger.warning(f"[tg] {method} HTTP {resp.status}, retrying")
                        await asyncio.sleep(1.5 * (attempt + 1))
                        continue
                    data = await resp.json()
                    if not data.get("ok"):
                        logger.warning(f"[tg] {method} error: {data.get('description')}")
                        return None
                    return data["result"]
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                logger.warning(f"[tg] {method} network error: {e}")
                await asyncio.sleep(1.5 * (attempt + 1))
        return None

    async def get_me(self) -> dict:
        if not self._me:
            self._me = await self._call("getMe")
        return self._me or {}

    async def send_message(
        self,
        chat_id: int | str,
        text: str,
        parse_mode: Optional[str] = "Markdown",
        reply_markup: Optional[dict] = None,
        disable_web_page_preview: bool = True,
        reply_to_message_id: Optional[int] = None,
    ) -> Optional[dict]:
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": parse_mode,
            "disable_web_page_preview": disable_web_page_preview,
        }
        if reply_markup:
            payload["reply_markup"] = reply_markup
        if reply_to_message_id:
            payload["reply_to_message_id"] = reply_to_message_id
        return await self._call("sendMessage", **payload)

    async def edit_message_text(
        self,
        chat_id: int | str,
        message_id: int,
        text: str,
        parse_mode: Optional[str] = "Markdown",
        reply_markup: Optional[dict] = None,
    ) -> Optional[dict]:
        return await self._call(
            "editMessageText",
            chat_id=chat_id,
            message_id=message_id,
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=True,
        )

    async def delete_message(self, chat_id: int | str, message_id: int) -> bool:
        r = await self._call("deleteMessage", chat_id=chat_id, message_id=message_id)
        return r is True

    async def forward_message(self, chat_id, from_chat_id, message_id) -> Optional[dict]:
        return await self._call(
            "forwardMessage",
            chat_id=chat_id,
            from_chat_id=from_chat_id,
            message_id=message_id,
        )

    async def copy_message(self, chat_id, from_chat_id, message_id) -> Optional[int]:
        r = await self._call(
            "copyMessage",
            chat_id=chat_id,
            from_chat_id=from_chat_id,
            message_id=message_id,
        )
        if r and "message_id" in r:
            return r["message_id"]
        return None

    async def get_chat_member(self, chat_id, user_id) -> Optional[dict]:
        return await self._call("getChatMember", chat_id=chat_id, user_id=user_id)

    async def answer_callback_query(self, callback_query_id: str, text: str = "", show_alert: bool = False) -> bool:
        r = await self._call(
            "answerCallbackQuery",
            callback_query_id=callback_query_id,
            text=text,
            show_alert=show_alert,
        )
        return r is True

    async def send_chat_action(self, chat_id, action: str = "typing") -> None:
        await self._call("sendChatAction", chat_id=chat_id, action=action)


# ============================================================
#                  KEYBOARD BUILDERS (raw dicts)
# ============================================================
def inline_kb(rows: List[List[dict]]) -> dict:
    return {"inline_keyboard": rows}

def reply_kb(rows: List[List[str]], resize: bool = True, one_time: bool = False) -> dict:
    return {
        "keyboard": [[{"text": t} for t in row] for row in rows],
        "resize_keyboard": resize,
        "one_time_keyboard": one_time,
    }

def reply_kb_remove() -> dict:
    return {"remove_keyboard": True}

def btn(text: str, callback_data: Optional[str] = None, url: Optional[str] = None) -> dict:
    b: Dict[str, Any] = {"text": text}
    if callback_data:
        b["callback_data"] = callback_data
    if url:
        b["url"] = url
    return b


# ============================================================
#                  SIMPLE IN-MEMORY FSM
# ============================================================
class FSM:
    """Per-user state + data storage. In-memory only (lost on restart)."""

    def __init__(self) -> None:
        self._store: Dict[int, Dict[str, Any]] = {}

    def get(self, user_id: int) -> Dict[str, Any]:
        return self._store.get(user_id, {"state": STATE_IDLE, "data": {}})

    def set_state(self, user_id: int, state: str) -> None:
        s = self._store.setdefault(user_id, {"state": STATE_IDLE, "data": {}})
        s["state"] = state

    def update_data(self, user_id: int, **kw) -> None:
        s = self._store.setdefault(user_id, {"state": STATE_IDLE, "data": {}})
        s["data"].update(kw)

    def get_data(self, user_id: int) -> Dict[str, Any]:
        return self._store.get(user_id, {"state": STATE_IDLE, "data": {}})["data"]

    def clear(self, user_id: int) -> None:
        self._store.pop(user_id, None)


fsm = FSM()


# ============================================================
#                  DATABASE LAYER
# ============================================================
async def init_db() -> None:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        await db.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id     INTEGER PRIMARY KEY,
                username    TEXT,
                full_name   TEXT,
                points      INTEGER DEFAULT 0,
                is_premium  INTEGER DEFAULT 0,
                referrer_id INTEGER DEFAULT NULL,
                total_referrals INTEGER DEFAULT 0,
                joined_at   TEXT DEFAULT (datetime('now')),
                is_banned   INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS view_jobs (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id     INTEGER,
                channel     TEXT,
                msg_id      TEXT,
                forwarded_msg_id INTEGER DEFAULT NULL,
                views_requested INTEGER,
                views_sent  INTEGER DEFAULT 0,
                status      TEXT DEFAULT 'pending',
                created_at  TEXT DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS referrals (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                referrer_id INTEGER,
                referred_id INTEGER,
                rewarded    INTEGER DEFAULT 0,
                created_at  TEXT DEFAULT (datetime('now'))
            );

            CREATE INDEX IF NOT EXISTS idx_jobs_user ON view_jobs(user_id);
            CREATE INDEX IF NOT EXISTS idx_refs_referred ON referrals(referred_id);
            """
        )
        await db.commit()


async def get_user(user_id: int) -> Optional[aiosqlite.Row]:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM users WHERE user_id=?", (user_id,)) as cur:
            return await cur.fetchone()


async def create_user(user_id: int, username: str, full_name: str, referrer_id: Optional[int]) -> None:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO users (user_id, username, full_name, points, referrer_id) VALUES (?,?,?,?,?)",
            (user_id, username, full_name, CFG.FREE_VIEWS, referrer_id),
        )
        await db.commit()


async def update_user_profile(user_id: int, username: str, full_name: str) -> None:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        await db.execute(
            "UPDATE users SET username=?, full_name=? WHERE user_id=?",
            (username, full_name, user_id),
        )
        await db.commit()


async def update_points(user_id: int, delta: int) -> None:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        await db.execute(
            "UPDATE users SET points = MAX(0, points + ?) WHERE user_id=?",
            (delta, user_id),
        )
        await db.commit()


async def get_points(user_id: int) -> int:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        async with db.execute("SELECT points FROM users WHERE user_id=?", (user_id,)) as cur:
            row = await cur.fetchone()
            return row[0] if row else 0


async def get_total_users() -> int:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as cur:
            row = await cur.fetchone()
            return row[0] if row else 0


async def get_all_users() -> List[int]:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        async with db.execute("SELECT user_id FROM users WHERE is_banned=0") as cur:
            return [r[0] for r in await cur.fetchall()]


async def add_referral(referrer_id: int, referred_id: int) -> bool:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        async with db.execute("SELECT id FROM referrals WHERE referred_id=?", (referred_id,)) as cur:
            if await cur.fetchone():
                return False
        await db.execute(
            "INSERT INTO referrals (referrer_id, referred_id) VALUES (?,?)",
            (referrer_id, referred_id),
        )
        await db.execute(
            "UPDATE users SET total_referrals = total_referrals + 1 WHERE user_id=?",
            (referrer_id,),
        )
        await db.commit()
        return True


async def get_referral_count(user_id: int) -> int:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        async with db.execute(
            "SELECT total_referrals FROM users WHERE user_id=?", (user_id,)
        ) as cur:
            row = await cur.fetchone()
            return row[0] if row else 0


async def create_view_job(user_id: int, channel: str, msg_id: str, views: int) -> int:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO view_jobs (user_id, channel, msg_id, views_requested) VALUES (?,?,?,?)",
            (user_id, channel, msg_id, views),
        )
        await db.commit()
        return cur.lastrowid


async def update_job_status(job_id: int, sent: int, status: str, fwd_msg_id: Optional[int] = None) -> None:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        if fwd_msg_id:
            await db.execute(
                "UPDATE view_jobs SET views_sent=?, status=?, forwarded_msg_id=? WHERE id=?",
                (sent, status, fwd_msg_id, job_id),
            )
        else:
            await db.execute(
                "UPDATE view_jobs SET views_sent=?, status=? WHERE id=?",
                (sent, status, job_id),
            )
        await db.commit()


async def ban_user(user_id: int, banned: bool = True) -> None:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        await db.execute(
            "UPDATE users SET is_banned=? WHERE user_id=?",
            (1 if banned else 0, user_id),
        )
        await db.commit()


async def get_global_stats() -> Dict[str, int]:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as cur:
            total = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE is_premium=1") as cur:
            premium = (await cur.fetchone())[0]
        async with db.execute("SELECT COALESCE(SUM(views_sent),0) FROM view_jobs") as cur:
            total_views = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM view_jobs") as cur:
            total_jobs = (await cur.fetchone())[0]
    return {"users": total, "premium": premium, "views": total_views, "jobs": total_jobs}


async def get_user_stats(user_id: int) -> Dict[str, int]:
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        async with db.execute(
            "SELECT COALESCE(SUM(views_sent),0), COUNT(*) FROM view_jobs WHERE user_id=?",
            (user_id,),
        ) as cur:
            row = await cur.fetchone()
    return {"views": row[0], "jobs": row[1]}


# ============================================================
#                  VIEW SENDING ENGINE
# ============================================================
class ViewEngine:
    """Sends fake views to Telegram posts via the t.me embed mechanism."""

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self._sem = asyncio.Semaphore(CFG.VIEW_CONCURRENCY)

    async def _send_once(self, channel: str, msg_id: str) -> bool:
        ua = random.choice(UA_LIST)
        proxy = CFG.PROXY_URL
        timeout = aiohttp.ClientTimeout(total=20)

        try:
            # 1) get cookie
            async with self.session.get(
                f"https://t.me/{channel}/{msg_id}",
                headers={"User-Agent": ua, "Accept": "text/html"},
                proxy=proxy,
                timeout=timeout,
                allow_redirects=True,
            ) as resp:
                raw_cookie = resp.headers.get("set-cookie", "")
                cookie = raw_cookie.split(";")[0] if raw_cookie else ""
            if not cookie:
                return False

            embed_headers = {
                "User-Agent": ua,
                "Cookie": cookie,
                "Referer": f"https://t.me/{channel}/{msg_id}?embed=1",
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "*/*",
                "Origin": "https://t.me",
            }

            # 2) get embed key
            async with self.session.post(
                f"https://t.me/{channel}/{msg_id}?embed=1",
                json={"_rl": "1"},
                headers=embed_headers,
                proxy=proxy,
                timeout=timeout,
            ) as resp:
                body = await resp.text()
                m = re.search(r'data-view="([^"]+)"', body)
                if not m:
                    return False
                key = m.group(1)

            # 3) hit view counter
            verify_headers = dict(embed_headers)
            verify_headers["X-Requested-With"] = "XMLHttpRequest"
            async with self.session.get(
                f"https://t.me/v/?views={key}",
                headers=verify_headers,
                proxy=proxy,
                timeout=timeout,
            ) as resp:
                return resp.status in (200, 204)

        except Exception as e:
            logger.debug(f"view failed for {channel}/{msg_id}: {e}")
            return False

    async def send_with_retry(self, channel: str, msg_id: str) -> bool:
        for attempt in range(CFG.VIEW_MAX_RETRIES + 1):
            async with self._sem:
                ok = await self._send_once(channel, msg_id)
            if ok:
                return True
            # small jitter before retry
            if attempt < CFG.VIEW_MAX_RETRIES:
                await asyncio.sleep(random.uniform(0.2, 0.6))
        return False

    async def run_job(
        self,
        bot: TelegramBot,
        user_id: int,
        job_id: int,
        channel: str,
        msg_id: str,
        views_count: int,
        notify_msg_id: Optional[int],
        forwarded_msg_ids: Optional[List[int]],
    ) -> None:
        targets: List[Tuple[str, str]] = []
        if forwarded_msg_ids:
            ch_name = CFG.FORWARD_CHANNEL.lstrip("@")
            targets = [(ch_name, str(fmid)) for fmid in forwarded_msg_ids]
        else:
            targets = [(channel, msg_id)]

        sent = 0
        failed = 0
        total = views_count

        async def worker(ch: str, mid: str, counter: Dict[str, int]):
            ok = await self.send_with_retry(ch, mid)
            if ok:
                counter["sent"] += 1
            else:
                counter["failed"] += 1

        counter = {"sent": 0, "failed": 0}
        tasks: List[asyncio.Task] = []
        for _ in range(views_count):
            ch, mid = random.choice(targets)
            tasks.append(asyncio.create_task(worker(ch, mid, counter)))

        # Progress reporter
        stop = asyncio.Event()
        prog_task = asyncio.create_task(
            self._progress_loop(bot, user_id, notify_msg_id, total, counter, stop)
        )

        await asyncio.gather(*tasks, return_exceptions=True)
        stop.set()
        try:
            await asyncio.wait_for(prog_task, timeout=3)
        except asyncio.TimeoutError:
            prog_task.cancel()

        sent = counter["sent"]
        failed = counter["failed"]
        await update_job_status(job_id, sent, "done")
        await update_points(user_id, -views_count)

        bal = await get_points(user_id)
        done_text = (
            f"✅ *View Job Complete!*\n\n"
            f"📊 Views Sent: `{sent}`\n"
            f"❌ Failed: `{failed}`\n"
            f"💎 Points Remaining: `{bal}`"
        )
        try:
            if notify_msg_id:
                await bot.edit_message_text(done_text, user_id, notify_msg_id)
            else:
                await bot.send_message(user_id, done_text)
        except Exception:
            pass

    async def _progress_loop(
        self,
        bot: TelegramBot,
        user_id: int,
        msg_id: Optional[int],
        total: int,
        counter: Dict[str, int],
        stop: asyncio.Event,
    ) -> None:
        last_pct = -1
        while not stop.is_set():
            done = counter["sent"] + counter["failed"]
            pct = int(done / total * 100) if total > 0 else 100
            if msg_id and pct != last_pct:
                bar = "▓" * (pct // 10) + "░" * (10 - pct // 10)
                try:
                    await bot.edit_message_text(
                        f"⏳ *Sending Views...*\n\n`[{bar}] {pct}%`\n`{done}/{total}` views processed",
                        chat_id=user_id,
                        message_id=msg_id,
                    )
                    last_pct = pct
                except Exception:
                    pass
            try:
                await asyncio.wait_for(stop.wait(), timeout=CFG.VIEW_PROGRESS_TICK_SEC)
            except asyncio.TimeoutError:
                continue


# ============================================================
#                  HELPERS
# ============================================================
async def check_joined_public(bot: TelegramBot, user_id: int) -> bool:
    """Check membership in the one public channel we can verify."""
    try:
        m = await bot.get_chat_member(f"@{CFG.CHANNELS['ch4']['username']}", user_id)
        if not m:
            return False
        return m.get("status") not in ("left", "kicked", "banned")
    except Exception:
        return False


def parse_post_link(link: str) -> Tuple[Optional[str], Optional[str]]:
    link = link.strip().rstrip("/")
    m = re.search(r"t\.me/([^/?\s]+)/(\d+)", link)
    if m:
        return m.group(1), m.group(2)
    return None, None


async def process_referral(bot: TelegramBot, referrer_id: int, referred_id: int) -> None:
    ok = await add_referral(referrer_id, referred_id)
    if not ok:
        return
    count = await get_referral_count(referrer_id)
    reward = CFG.REFERRAL_BASE
    if count == 5:
        reward = CFG.REFERRAL_REWARDS[5]
    elif count == 10:
        reward = CFG.REFERRAL_REWARDS[10]
    await update_points(referrer_id, reward)
    bal = await get_points(referrer_id)
    try:
        await bot.send_message(
            referrer_id,
            f"🎉 *New Referral!*\n\n"
            f"Someone joined via your link!\n"
            f"✅ Total Referrals: `{count}`\n"
            f"🎁 Reward: `+{reward}` views\n"
            f"💰 Balance: `{bal}` views",
        )
    except Exception:
        pass


# Per-user cooldown tracking (in-memory)
_cooldowns: Dict[int, float] = {}
def check_cooldown(user_id: int, seconds: int) -> Tuple[bool, int]:
    now = time.time()
    last = _cooldowns.get(user_id, 0)
    remaining = int(seconds - (now - last))
    if remaining > 0:
        return False, remaining
    _cooldowns[user_id] = now
    return True, 0


# ============================================================
#                  KEYBOARDS
# ============================================================
def force_join_keyboard() -> dict:
    return inline_kb([
        [btn("📢 Channel 1", url=CFG.CHANNELS["ch1"]["url"])],
        [btn("📢 Channel 2", url=CFG.CHANNELS["ch2"]["url"])],
        [btn("📢 Channel 3", url=CFG.CHANNELS["ch3"]["url"])],
        [btn("📢 Channel 4 (Public)", url=CFG.CHANNELS["ch4"]["url"])],
        [btn("✅ I've Joined All", callback_data="check_join")],
    ])

def main_menu_keyboard() -> dict:
    return reply_kb([
        ["👁 Send Views", "💰 My Balance"],
        ["👥 Refer Friends", "📊 Stats"],
        ["💎 Get Premium", "❓ Help"],
    ])

def admin_keyboard() -> dict:
    return reply_kb([
        ["📢 Broadcast", "➕ Add Points"],
        ["👥 Total Users", "🚫 Ban User"],
        ["📊 Bot Stats", "◀️ Back to Menu"],
    ])

def cancel_keyboard() -> dict:
    return reply_kb([["❌ Cancel"]], resize=True)


# ============================================================
#                  BOT CONTEXT (shared state)
# ============================================================
class BotCtx:
    bot: TelegramBot
    engine: ViewEngine
    session: aiohttp.ClientSession
    running: bool = True
    view_queue: "asyncio.Queue[Tuple]" = asyncio.Queue()

ctx = BotCtx()


# ============================================================
#                  MESSAGE HANDLERS
# ============================================================
async def cmd_start(payload_args: str, message: dict):
    user = message["from"]
    user_id = user["id"]
    username = user.get("username") or ""
    full_name = (user.get("first_name") or "") + " " + (user.get("last_name") or "")
    full_name = full_name.strip()

    referrer_id: Optional[int] = None
    if payload_args and payload_args.lstrip("-").isdigit():
        rid = int(payload_args)
        if rid != user_id:
            referrer_id = rid

    db_user = await get_user(user_id)
    if not db_user:
        await create_user(user_id, username, full_name, referrer_id)
    else:
        await update_user_profile(user_id, username, full_name)

    db_user = await get_user(user_id)
    if db_user and db_user["is_banned"]:
        await ctx.bot.send_message(user_id, "🚫 You have been banned from this bot.")
        return

    joined = await check_joined_public(ctx.bot, user_id)
    if not joined:
        await ctx.bot.send_message(
            user_id,
            "👋 *Welcome!*\n\n"
            "To use this bot, please join all our channels first:\n\n"
            "1️⃣ Join all 4 channels below\n"
            "2️⃣ Click ✅ *I've Joined All*",
            reply_markup=force_join_keyboard(),
        )
        return

    await show_main_menu(user_id, db_user, referrer_id)


async def show_main_menu(user_id: int, user=None, referrer_id: Optional[int] = None):
    if user is None:
        user = await get_user(user_id)
    is_premium = bool(user["is_premium"]) if user else False
    points = user["points"] if user else CFG.FREE_VIEWS

    if referrer_id and user:
        asyncio.create_task(process_referral(ctx.bot, referrer_id, user_id))

    is_admin = user_id in CFG.ADMIN_IDS
    first_name = (await get_user(user_id))["full_name"].split()[0] if user else "friend"
    text = (
        f"🤖 *Telegram View Bot*\n\n"
        f"👋 Hello, *{first_name}*!\n\n"
        f"💰 Balance: `{points}` views\n"
        f"{'💎 Status: Premium' if is_premium else '🆓 Status: Free'}\n\n"
        f"Choose an option below:"
    )
    await ctx.bot.send_message(user_id, text, reply_markup=main_menu_keyboard())
    if is_admin:
        await ctx.bot.send_message(user_id, "👑 *Admin Panel Available*\n/admin — Open admin panel")


async def cb_check_join(callback: dict):
    user_id = callback["from"]["id"]
    cq_id = callback["id"]
    joined = await check_joined_public(ctx.bot, user_id)
    if not joined:
        await ctx.bot.answer_callback_query(cq_id, "❌ You haven't joined @NGYT777GGG yet! Please join first.", show_alert=True)
        return
    await ctx.bot.answer_callback_query(cq_id, "✅ Verified!")
    # delete the original join prompt message
    msg = callback.get("message", {})
    chat_id = msg.get("chat", {}).get("id")
    msg_id = msg.get("message_id")
    if chat_id and msg_id:
        await ctx.bot.delete_message(chat_id, msg_id)
    user = await get_user(user_id)
    points = user["points"] if user else CFG.FREE_VIEWS
    await ctx.bot.send_message(
        user_id,
        f"✅ *Verified! Welcome!*\n\n"
        f"💰 Balance: `{points}` views\n"
        f"🎁 New user bonus: `{CFG.FREE_VIEWS}` free views\n\n"
        f"Use the menu below:",
        reply_markup=main_menu_keyboard(),
    )


async def ensure_joined(message: dict) -> bool:
    user_id = message["from"]["id"]
    user = await get_user(user_id)
    if not user:
        await ctx.bot.send_message(user_id, "Please /start first.")
        return False
    if user["is_banned"]:
        await ctx.bot.send_message(user_id, "🚫 You are banned.")
        return False
    joined = await check_joined_public(ctx.bot, user_id)
    if not joined:
        await ctx.bot.send_message(
            user_id,
            "Please join all channels first!",
            reply_markup=force_join_keyboard(),
        )
        return False
    return True


async def menu_send_views(message: dict):
    if not await ensure_joined(message):
        return
    user_id = message["from"]["id"]

    ok, remaining = check_cooldown(user_id, CFG.USER_COOLDOWN_SEC)
    if not ok:
        await ctx.bot.send_message(
            user_id,
            f"⏳ Cooldown active. Try again in `{remaining}s`.",
        )
        return

    points = await get_points(user_id)
    if points <= 0:
        await ctx.bot.send_message(
            user_id,
            "❌ *Not enough view balance!*\n\n"
            "Options to get more views:\n"
            "• Refer friends (+100 per refer)\n"
            f"• Buy Premium: {CFG.PREMIUM_LINK}",
        )
        return

    fsm.set_state(user_id, STATE_WAITING_URL)
    await ctx.bot.send_message(
        user_id,
        f"📎 *Send Views to a Post*\n\n"
        f"💰 Your balance: `{points}` views\n\n"
        f"Send me the post link (e.g. `https://t.me/channel/123`).\n\n"
        f"ℹ️ *Note:* For private channels, make sure to add the bot as admin first.",
        reply_markup=cancel_keyboard(),
    )


async def handle_waiting_url(message: dict):
    user_id = message["from"]["id"]
    text = (message.get("text") or "").strip()

    if text == "❌ Cancel":
        fsm.clear(user_id)
        await back_to_menu(user_id)
        return

    channel, msg_id = parse_post_link(text)
    if not channel or not msg_id:
        await ctx.bot.send_message(
            user_id,
            "❌ Invalid link! Please send a valid Telegram post link.\n"
            "Example: `https://t.me/mychannel/123`",
        )
        return

    points = await get_points(user_id)
    if points <= 0:
        fsm.clear(user_id)
        await ctx.bot.send_message(user_id, "❌ No view balance left!")
        await back_to_menu(user_id)
        return

    user = await get_user(user_id)
    is_premium = bool(user["is_premium"]) if user else False
    views_to_send = min(points, 10000 if is_premium else points)
    fsm.clear(user_id)

    forward_count = 5 if (is_premium and views_to_send >= 10000) else 1

    status_msg = await ctx.bot.send_message(
        user_id,
        "⏳ *Processing...*\n\nForwarding post to public channel...",
    )
    status_msg_id = status_msg.get("message_id") if status_msg else None

    forwarded_msg_ids: List[int] = []
    from_chat = f"@{channel}" if not channel.startswith("-") else int(channel)
    for _ in range(forward_count):
        try:
            fwd = await ctx.bot.forward_message(CFG.FORWARD_CHANNEL, from_chat, int(msg_id))
            if fwd and "message_id" in fwd:
                forwarded_msg_ids.append(fwd["message_id"])
                if forward_count > 1:
                    await asyncio.sleep(2)
        except Exception as e:
            logger.warning(f"forward failed: {e}")

    if not forwarded_msg_ids:
        if status_msg_id:
            await ctx.bot.edit_message_text(
                "❌ *Could not forward post.*\n\n"
                "Make sure the bot is admin in your private channel, or the post is accessible.",
                chat_id=user_id,
                message_id=status_msg_id,
            )
        return

    job_id = await create_view_job(user_id, channel, msg_id, views_to_send)
    await update_job_status(job_id, 0, "running", forwarded_msg_ids[0])

    ch_name = CFG.FORWARD_CHANNEL.lstrip("@")
    fwd_links = "\n".join(f"• `https://t.me/{ch_name}/{mid}`" for mid in forwarded_msg_ids)
    if status_msg_id:
        await ctx.bot.edit_message_text(
            f"🚀 *View Job Started!*\n\n"
            f"📊 Views to Send: `{views_to_send}`\n"
            f"📤 Forwarded {len(forwarded_msg_ids)} time(s):\n{fwd_links}\n\n"
            f"⏳ Processing...",
            chat_id=user_id,
            message_id=status_msg_id,
        )

    # enqueue background job
    await ctx.view_queue.put(
        (user_id, job_id, channel, msg_id, views_to_send, status_msg_id, forwarded_msg_ids)
    )


async def menu_balance(message: dict):
    if not await ensure_joined(message):
        return
    user_id = message["from"]["id"]
    user = await get_user(user_id)
    if not user:
        return
    is_premium = bool(user["is_premium"])
    refs = await get_referral_count(user_id)
    await ctx.bot.send_message(
        user_id,
        f"💰 *Your Account*\n\n"
        f"🆔 ID: `{user_id}`\n"
        f"👀 View Balance: `{user['points']}`\n"
        f"👥 Total Referrals: `{refs}`\n"
        f"💎 Premium: {'Yes ✅' if is_premium else 'No ❌'}\n"
        f"📅 Joined: `{(user['joined_at'] or '')[:10]}`",
    )


async def menu_refer(message: dict):
    if not await ensure_joined(message):
        return
    user_id = message["from"]["id"]
    refs = await get_referral_count(user_id)
    me = await ctx.bot.get_me()
    bot_username = me.get("username", "")
    ref_link = f"https://t.me/{bot_username}?start={user_id}"
    reward_text = (
        "🎁 *Referral Rewards:*\n"
        "• Per referral: +100 views\n"
        "• 5 referrals: +700 views (bonus!)\n"
        "• 10 referrals: +1300 views (bonus!)"
    )
    await ctx.bot.send_message(
        user_id,
        f"👥 *Refer & Earn Views!*\n\n"
        f"Your referral link:\n`{ref_link}`\n\n"
        f"Your referrals so far: `{refs}`\n\n"
        f"{reward_text}",
        reply_markup=inline_kb([
            [btn("📤 Share Referral Link", url=f"https://t.me/share/url?url={ref_link}&text=Get%20free%20Telegram%20views!")]
        ]),
    )


async def menu_stats(message: dict):
    if not await ensure_joined(message):
        return
    user_id = message["from"]["id"]
    user = await get_user(user_id)
    if not user:
        return
    refs = await get_referral_count(user_id)
    ust = await get_user_stats(user_id)
    glob = await get_global_stats()
    await ctx.bot.send_message(
        user_id,
        f"📊 *Statistics*\n\n"
        f"👤 *Your Stats:*\n"
        f"  • Total Views Sent: `{ust['views']}`\n"
        f"  • Total Jobs: `{ust['jobs']}`\n"
        f"  • Referrals: `{refs}`\n"
        f"  • Balance: `{user['points']}` views\n\n"
        f"🌐 *Global Stats:*\n"
        f"  • Total Users: `{glob['users']}`\n"
        f"  • Premium Users: `{glob['premium']}`\n"
        f"  • Total Views Sent: `{glob['views']}`",
    )


async def menu_premium(message: dict):
    if not await ensure_joined(message):
        return
    user_id = message["from"]["id"]
    await ctx.bot.send_message(
        user_id,
        f"💎 *Get Premium Access*\n\n"
        f"Premium Benefits:\n"
        f"✅ Up to 10,000 views per post\n"
        f"✅ Auto-share post 5 times with different forwards\n"
        f"✅ Priority view processing\n"
        f"✅ Unlimited referral earnings\n\n"
        f"To purchase premium, contact:\n👉 {CFG.PREMIUM_LINK}",
        reply_markup=inline_kb([[btn("💎 Buy Premium", url=CFG.PREMIUM_LINK)]]),
    )


async def menu_help(message: dict):
    user_id = message["from"]["id"]
    is_admin = user_id in CFG.ADMIN_IDS
    text = (
        "❓ *Help & Commands*\n\n"
        "👤 *User Commands:*\n"
        "• /start — Start / show main menu\n"
        "• /cancel — Cancel current action\n"
        "• /help — Show this help\n\n"
        "🤖 *Features:*\n"
        "• 👁 Send Views — send views to any t.me post\n"
        "• 💰 My Balance — check your points\n"
        "• 👥 Refer Friends — earn views per referral\n"
        "• 📊 Stats — your + global stats\n"
        "• 💎 Get Premium — 10k views + 5x forwarding\n\n"
        f"🎁 New users get `{CFG.FREE_VIEWS}` free views.\n"
        f"⏳ Per-user cooldown: `{CFG.USER_COOLDOWN_SEC}s` between view jobs."
    )
    if is_admin:
        text += (
            "\n\n👑 *Admin Commands:*\n"
            "• /admin — open admin panel\n"
            "• /ban <id> • /unban <id>\n"
            "• /addpremium <id> • /removepremium <id>\n"
            "• /userinfo <id>\n"
            "• /stats — global bot stats\n"
            "• /broadcast — send message to all users"
        )
    await ctx.bot.send_message(user_id, text)


async def back_to_menu(user_id: int):
    user = await get_user(user_id)
    is_premium = bool(user["is_premium"]) if user else False
    await ctx.bot.send_message(
        user_id,
        "🏠 *Main Menu:*",
        reply_markup=main_menu_keyboard(),
    )


# ============================================================
#                  ADMIN HANDLERS
# ============================================================
async def cmd_admin(message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    fsm.clear(user_id)
    total = await get_total_users()
    await ctx.bot.send_message(
        user_id,
        f"👑 *Admin Panel*\n\n👥 Total Users: `{total}`\n\nChoose an action:",
        reply_markup=admin_keyboard(),
    )


async def admin_broadcast_start(message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    fsm.set_state(user_id, STATE_ADMIN_BROADCAST)
    await ctx.bot.send_message(
        user_id,
        "📢 Send the message to broadcast to all users:",
        reply_markup=cancel_keyboard(),
    )


async def admin_broadcast_send(message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    if (message.get("text") or "") == "❌ Cancel":
        fsm.clear(user_id)
        await cmd_admin(message)
        return

    users = await get_all_users()
    fsm.clear(user_id)
    success = 0
    failed = 0
    status_msg = await ctx.bot.send_message(user_id, f"📤 Broadcasting to {len(users)} users...")
    status_msg_id = status_msg.get("message_id") if status_msg else None

    for uid in users:
        try:
            r = await ctx.bot.copy_message(uid, message["chat"]["id"], message["message_id"])
            if r:
                success += 1
            else:
                failed += 1
        except Exception:
            failed += 1
        await asyncio.sleep(CFG.BROADCAST_RATE_SEC)

    if status_msg_id:
        await ctx.bot.edit_message_text(
            f"✅ *Broadcast Complete!*\n\n✅ Sent: `{success}`\n❌ Failed: `{failed}`",
            chat_id=user_id,
            message_id=status_msg_id,
        )
    await cmd_admin(message)


async def admin_addpoints_start(message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    fsm.set_state(user_id, STATE_ADMIN_ADDPOINTS_UID)
    await ctx.bot.send_message(
        user_id,
        "➕ *Add Points to User*\n\nEnter the User ID:",
        reply_markup=cancel_keyboard(),
    )


async def admin_addpoints_uid(message: dict):
    user_id = message["from"]["id"]
    if (message.get("text") or "") == "❌ Cancel":
        fsm.clear(user_id)
        await cmd_admin(message)
        return
    txt = (message.get("text") or "").strip()
    if not txt.lstrip("-").isdigit():
        await ctx.bot.send_message(user_id, "❌ Invalid User ID. Try again:")
        return
    fsm.update_data(user_id, target_uid=int(txt))
    fsm.set_state(user_id, STATE_ADMIN_ADDPOINTS_AMT)
    await ctx.bot.send_message(user_id, "Enter the number of view points to add:")


async def admin_addpoints_amount(message: dict):
    user_id = message["from"]["id"]
    if (message.get("text") or "") == "❌ Cancel":
        fsm.clear(user_id)
        await cmd_admin(message)
        return
    txt = (message.get("text") or "").strip()
    if not txt.isdigit() or int(txt) <= 0:
        await ctx.bot.send_message(user_id, "❌ Invalid amount. Enter a positive number:")
        return

    data = fsm.get_data(user_id)
    target_uid = data.get("target_uid")
    amount = int(txt)
    admin_id = user_id
    fsm.clear(user_id)

    target_user = await get_user(target_uid)
    if not target_user:
        await ctx.bot.send_message(user_id, f"❌ User `{target_uid}` not found in database.")
        await cmd_admin(message)
        return

    admin_points = await get_points(admin_id)
    if admin_points < amount:
        await ctx.bot.send_message(
            user_id,
            f"❌ Not enough admin balance!\nYour balance: `{admin_points}` points\nRequested: `{amount}` points",
        )
        await cmd_admin(message)
        return

    await update_points(admin_id, -amount)
    await update_points(target_uid, amount)
    new_target_bal = await get_points(target_uid)
    new_admin_bal = await get_points(admin_id)

    await ctx.bot.send_message(
        user_id,
        f"✅ *Points Added!*\n\n"
        f"👤 User `{target_uid}`: +`{amount}` points (Balance: `{new_target_bal}`)\n"
        f"👑 Your balance: `{new_admin_bal}` points",
    )
    try:
        await ctx.bot.send_message(
            target_uid,
            f"🎁 *You received {amount} view points!*\n\n💰 Your new balance: `{new_target_bal}` views",
        )
    except Exception:
        pass
    await cmd_admin(message)


async def admin_total_users(message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    glob = await get_global_stats()
    await ctx.bot.send_message(
        user_id,
        f"👥 *User Statistics*\n\n"
        f"Total Users: `{glob['users']}`\n"
        f"Premium Users: `{glob['premium']}`\n"
        f"Total View Jobs: `{glob['jobs']}`\n"
        f"Total Views Sent: `{glob['views']}`",
    )


async def admin_ban_prompt(message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    await ctx.bot.send_message(
        user_id,
        "🚫 Send the ban command:\n\nFormat: `/ban <user_id>`",
    )


async def cmd_ban(args: str, message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    if not args.strip().isdigit():
        await ctx.bot.send_message(user_id, "Usage: /ban <user_id>")
        return
    uid = int(args.strip())
    await ban_user(uid, True)
    await ctx.bot.send_message(user_id, f"✅ User `{uid}` has been banned.")
    try:
        await ctx.bot.send_message(uid, "🚫 You have been banned from this bot.")
    except Exception:
        pass


async def cmd_unban(args: str, message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    if not args.strip().isdigit():
        await ctx.bot.send_message(user_id, "Usage: /unban <user_id>")
        return
    uid = int(args.strip())
    await ban_user(uid, False)
    await ctx.bot.send_message(user_id, f"✅ User `{uid}` has been unbanned.")


async def cmd_addpremium(args: str, message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    if not args.strip().isdigit():
        await ctx.bot.send_message(user_id, "Usage: /addpremium <user_id>")
        return
    uid = int(args.strip())
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        await db.execute("UPDATE users SET is_premium=1 WHERE user_id=?", (uid,))
        await db.commit()
    await ctx.bot.send_message(user_id, f"✅ User `{uid}` is now Premium!")
    try:
        await ctx.bot.send_message(
            uid,
            "🎉 *You are now a Premium user!*\n\nEnjoy 10,000 views & 5x forwarding!",
        )
    except Exception:
        pass


async def cmd_removepremium(args: str, message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    if not args.strip().isdigit():
        await ctx.bot.send_message(user_id, "Usage: /removepremium <user_id>")
        return
    uid = int(args.strip())
    async with aiosqlite.connect(CFG.DB_PATH) as db:
        await db.execute("UPDATE users SET is_premium=0 WHERE user_id=?", (uid,))
        await db.commit()
    await ctx.bot.send_message(user_id, f"✅ Removed premium from user `{uid}`.")


async def cmd_userinfo(args: str, message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    if not args.strip().lstrip("-").isdigit():
        await ctx.bot.send_message(user_id, "Usage: /userinfo <user_id>")
        return
    uid = int(args.strip())
    user = await get_user(uid)
    if not user:
        await ctx.bot.send_message(user_id, f"❌ User `{uid}` not found.")
        return
    refs = await get_referral_count(uid)
    ust = await get_user_stats(uid)
    await ctx.bot.send_message(
        user_id,
        f"👤 *User Info*\n\n"
        f"ID: `{uid}`\n"
        f"Name: {user['full_name']}\n"
        f"Username: @{user['username'] or 'N/A'}\n"
        f"Balance: `{user['points']}` views\n"
        f"Premium: {'✅' if user['is_premium'] else '❌'}\n"
        f"Banned: {'✅' if user['is_banned'] else '❌'}\n"
        f"Referrals: `{refs}`\n"
        f"Total Jobs: `{ust['jobs']}`\n"
        f"Total Views Sent: `{ust['views']}`\n"
        f"Joined: `{(user['joined_at'] or '')[:10]}`",
    )


async def cmd_stats(args: str, message: dict):
    user_id = message["from"]["id"]
    if user_id not in CFG.ADMIN_IDS:
        return
    glob = await get_global_stats()
    await ctx.bot.send_message(
        user_id,
        f"📊 *Bot Statistics*\n\n"
        f"Total Users: `{glob['users']}`\n"
        f"Premium Users: `{glob['premium']}`\n"
        f"Total View Jobs: `{glob['jobs']}`\n"
        f"Total Views Sent: `{glob['views']}`",
    )


async def admin_back(message: dict):
    fsm.clear(message["from"]["id"])
    await back_to_menu(message["from"]["id"])


async def cmd_cancel(args: str, message: dict):
    user_id = message["from"]["id"]
    fsm.clear(user_id)
    await back_to_menu(user_id)


# ============================================================
#                  UPDATE DISPATCHER
# ============================================================
TEXT_HANDLERS: Dict[str, Callable[[dict], Awaitable[None]]] = {
    "👁 Send Views": menu_send_views,
    "💰 My Balance": menu_balance,
    "👥 Refer Friends": menu_refer,
    "📊 Stats": menu_stats,
    "💎 Get Premium": menu_premium,
    "❓ Help": menu_help,
    "📢 Broadcast": admin_broadcast_start,
    "➕ Add Points": admin_addpoints_start,
    "👥 Total Users": admin_total_users,
    "🚫 Ban User": admin_ban_prompt,
    "📊 Bot Stats": admin_total_users,
    "◀️ Back to Menu": admin_back,
}

COMMAND_HANDLERS: Dict[str, Callable[[str, dict], Awaitable[None]]] = {
    "admin": lambda a, m: cmd_admin(m),
    "ban": cmd_ban,
    "unban": cmd_unban,
    "addpremium": cmd_addpremium,
    "removepremium": cmd_removepremium,
    "userinfo": cmd_userinfo,
    "stats": cmd_stats,
    "cancel": cmd_cancel,
    "help": lambda a, m: menu_help(m),
}


async def dispatch_message(message: dict):
    user_id = message["from"]["id"]
    text = message.get("text") or ""

    # command?
    if text.startswith("/"):
        parts = text[1:].split(" ", 1)
        cmd = parts[0].lower().split("@")[0]
        args = parts[1] if len(parts) > 1 else ""
        if cmd == "start":
            await cmd_start(args, message)
            return
        handler = COMMAND_HANDLERS.get(cmd)
        if handler:
            await handler(args, message)
            return
        # unknown command — ignore
        return

    # state-based?
    state = fsm.get(user_id)["state"]
    if state == STATE_WAITING_URL:
        await handle_waiting_url(message)
        return
    if state == STATE_ADMIN_BROADCAST:
        await admin_broadcast_send(message)
        return
    if state == STATE_ADMIN_ADDPOINTS_UID:
        await admin_addpoints_uid(message)
        return
    if state == STATE_ADMIN_ADDPOINTS_AMT:
        await admin_addpoints_amount(message)
        return

    # plain text button?
    handler = TEXT_HANDLERS.get(text)
    if handler:
        await handler(message)
        return


async def dispatch_callback(callback: dict):
    data = callback.get("data") or ""
    if data == "check_join":
        await cb_check_join(callback)
        return
    # acknowledge unhandled callbacks so the spinner stops
    try:
        await ctx.bot.answer_callback_query(callback["id"])
    except Exception:
        pass


async def handle_update(update: dict):
    if "message" in update:
        try:
            await dispatch_message(update["message"])
        except Exception as e:
            logger.exception(f"message handler error: {e}")
    elif "callback_query" in update:
        try:
            await dispatch_callback(update["callback_query"])
        except Exception as e:
            logger.exception(f"callback handler error: {e}")


# ============================================================
#                  LONG POLLING LOOP
# ============================================================
async def poll_loop():
    offset = 0
    logger.info("Starting long-poll loop")
    while ctx.running:
        try:
            payload = {"timeout": CFG.POLL_TIMEOUT_SEC, "offset": offset, "allowed_updates": ["message", "callback_query"]}
            url = f"https://api.telegram.org/bot{CFG.BOT_TOKEN}/getUpdates"
            async with ctx.session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=CFG.POLL_TIMEOUT_SEC + 10)) as resp:
                if resp.status != 200:
                    logger.warning(f"getUpdates HTTP {resp.status}")
                    await asyncio.sleep(CFG.POLL_ERROR_BACKOFF_SEC)
                    continue
                data = await resp.json()
                if not data.get("ok"):
                    logger.warning(f"getUpdates error: {data.get('description')}")
                    await asyncio.sleep(CFG.POLL_ERROR_BACKOFF_SEC)
                    continue
                updates = data.get("result", [])
                for upd in updates:
                    offset = upd["update_id"] + 1
                    asyncio.create_task(handle_update(upd))
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning(f"poll error: {e}")
            await asyncio.sleep(CFG.POLL_ERROR_BACKOFF_SEC)
    logger.info("Poll loop stopped")


# ============================================================
#                  VIEW JOB WORKER
# ============================================================
async def view_worker():
    """Single shared worker that processes view jobs from the queue sequentially per fetch."""
    while ctx.running:
        try:
            job = await asyncio.wait_for(ctx.view_queue.get(), timeout=1.0)
        except asyncio.TimeoutError:
            continue
        try:
            (user_id, job_id, channel, msg_id, views_count, notify_msg_id, forwarded_msg_ids) = job
            await ctx.engine.run_job(
                ctx.bot, user_id, job_id, channel, msg_id,
                views_count, notify_msg_id, forwarded_msg_ids,
            )
        except Exception as e:
            logger.exception(f"view job error: {e}")
        finally:
            ctx.view_queue.task_done()


# ============================================================
#                  MAIN
# ============================================================
async def main():
    await init_db()
    logger.info("Database initialized.")

    connector = aiohttp.TCPConnector(ssl=False, limit=200, limit_per_host=50)
    session = aiohttp.ClientSession(connector=connector)
    bot = TelegramBot(CFG.BOT_TOKEN, session)
    engine = ViewEngine(session)

    ctx.bot = bot
    ctx.engine = engine
    ctx.session = session
    ctx.running = True

    me = await bot.get_me()
    logger.info(f"Bot started: @{me.get('username')}")

    # Start workers
    poll_task = asyncio.create_task(poll_loop(), name="poll")
    worker_task = asyncio.create_task(view_worker(), name="view_worker")

    # Graceful shutdown
    stop_event = asyncio.Event()

    def _stop_handler(*_):
        logger.info("Shutdown signal received.")
        ctx.running = False
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop_handler)
        except NotImplementedError:
            # Windows fallback
            signal.signal(sig, lambda *_: _stop_handler())

    await stop_event.wait()
    logger.info("Draining workers...")
    poll_task.cancel()
    worker_task.cancel()
    try:
        await asyncio.gather(poll_task, worker_task, return_exceptions=True)
    except Exception:
        pass
    await session.close()
    logger.info("Bye.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
