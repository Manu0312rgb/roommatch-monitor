"""
Roommatch auto-responder (built for GitHub Actions, also runs fine on a server or at home).

Flow of one scan:
  1. Open the English listing page with the filters in LIST_URL below
     (locations + optionally direct offer only). While logged in, this page shows
     the matching offers for your account.
  2. Log in through ROOM.nl FIRST (same order as the original version), then open the list.
     In loop mode the browser stays logged in and later scans only refresh the list;
     it logs in again if the "Log in" button reappears.
     Reusing a saved session between runs is OPT-IN (ROOMMATCH_REUSE_SESSION=1) and OFF
     by default: it is a risk if the site keeps part of the login outside the cookies.
  3. For every listing not handled yet:
       - open it from the list (Respond only works after clicking the listing),
       - skip it if "Delete response" / "Verwijder reactie" is already there,
       - send the listing to Telegram,
       - click "Respond" / "Reageer", close the reminder popup (Escape),
         and confirm that "Delete response" / "Verwijder reactie" appeared,
       - send the outcome to Telegram.
  4. State is kept in roommatch_seen.sqlite3 (table `offers`), committed by the workflow.

To add or remove areas, edit LOCATIONS below.

Environment variables:
  ROOMMATCH_EMAIL, ROOMMATCH_PASSWORD            login (GitHub Secrets)
  ROOMMATCH_TELEGRAM_BOT_TOKEN / _CHAT_ID        notifications (GitHub Secrets)
  ROOMMATCH_DIRECT_ONLY    "1" (default) direct offers only, "0" all offer types
  ROOMMATCH_AUTO_RESPOND   "1" (default) click Respond, "0" = notify only (dry run)
  ROOMMATCH_MAX_RESPONSES  max Respond clicks per scan (default 5)
  ROOMMATCH_HEADLESS       "1" (default) headless, "0" to watch it locally
  ROOMMATCH_LOOP_MINUTES   "0" (default) = one scan then exit. N > 0 = keep the browser
                           open for N minutes: stay logged in and just refresh the list
  ROOMMATCH_POLL_SECONDS   target spacing between scan starts during peak hours (default 9, min 5)
  ROOMMATCH_POLL_JITTER_SECONDS  random +/- jitter added to peak poll interval (default 1.5)
  ROOMMATCH_OFFPEAK_POLL_SECONDS target spacing outside peak hours (default 40; "0" disables throttling)
  ROOMMATCH_OFFPEAK_JITTER_SECONDS random +/- jitter added to off-peak poll interval (default 5)
  ROOMMATCH_PEAK_TZ        IANA timezone for the peak schedule (default Europe/Amsterdam)
  ROOMMATCH_PEAK_START_HOUR peak window start hour inclusive, 0-23 (default 8)
  ROOMMATCH_PEAK_END_HOUR  peak window end hour exclusive, 0-24 (default 18)
  ROOMMATCH_PEAK_WEEKDAYS_ONLY "1" (default) Mon-Fri only, "0" every day
  ROOMMATCH_MIN_PAUSE_SECONDS minimum sleep after a scan finishes (default 2, min 0.5)
  ROOMMATCH_MAX_RATE_LIMIT_RETRIES HTTP 429 retries before failing in loop mode (default 8)
  ROOMMATCH_BLOCK_ASSETS   "1" (default) abort images/media/fonts and trackers, "0" load everything
  ROOMMATCH_MAX_CONSECUTIVE_FAILURES  loop mode retries before failing (default 5)
  ROOMMATCH_RESET_FAILED   "1" = at start, forget listings marked failed so they are retried (one-off)
  ROOMMATCH_REUSE_SESSION  "0" (default) log in at the start of every run; "1" reuse the saved session
  ROOMMATCH_SESSION_FILE   where the session is saved when reuse is on (default roommatch_session.json)
  ROOMMATCH_SESSION_KEY    optional Fernet key; if set, the session file is encrypted.
                           REQUIRED on GitHub Actions (public repo), otherwise the session
                           is not saved there. Generate one with:
                           python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
"""

import argparse
import asyncio
import contextlib
import hashlib
import json
import logging
import os
import random
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError

try:  # only needed when ROOMMATCH_SESSION_KEY is set
    from cryptography.fernet import Fernet
except ImportError:  # pragma: no cover
    Fernet = None

START_URL = "https://www.roommatch.nl/"

# Listing page + filters, kept in the raw (already encoded) form used by the Roommatch
# URL. To add an area, select it on the site and copy its `locatie=...` part here.
BASE_LIST_URL = "https://www.roommatch.nl/en/offerings/to-rent"
SORT = "gesorteerd-op=prijs%2B"  # price, ascending
LOCATIONS = [
    "Delft-Regio%2BHaaglanden%252F%2BLeiden",
    "Den%2BHaag-Regio%2BHaaglanden%252F%2BLeiden",
    "Leidschendam-Voorburg-Regio%2BHaaglanden%252F%2BLeiden",
    "Midden-Delfland-Regio%2BHaaglanden%252F%2BLeiden",
    "Den%2BHoorn-Midden-Delfland-Regio%2BHaaglanden%252F%2BLeiden",
]
# toekenning=3 -> direct offer ("direct aanbod") only.
DIRECT_ONLY = os.getenv("ROOMMATCH_DIRECT_ONLY", "1").strip() == "1"
LIST_URL = BASE_LIST_URL + "#?" + "&".join(
    [SORT] + [f"locatie={loc}" for loc in LOCATIONS] + (["toekenning=3"] if DIRECT_ONLY else [])
)

# English / Dutch (/ French for login) labels.
LOGIN_LABEL = r"^(?:log\s*in|inloggen|se\s+connecter)$"
ROOM_LOGIN_LABEL = r"(?:log\s*in|inloggen|se\s+connecter).*(?:via|met|avec)\s*ROOM\.nl"
NEXT_LABEL = r"^(?:next|suivant|volgende|continue|doorgaan|log\s*in|inloggen|sign\s*in|aanmelden|se\s+connecter)$"
LOGGED_IN_LABEL = r"^(?:log\s*out|uitloggen|sign\s*out|se\s+d[eé]connecter|my\s+account|mijn\s+account|my\s+profile|mijn\s+profiel)$"
RESPOND_LABEL = r"^\s*(?:respond|reageer)\s*$"
DELETE_LABEL = r"^\s*(?:(?:delete|remove)\s+response|verwijder\s+reactie|reactie\s+verwijderen)\s*$"
CLOSE_LABEL = r"^\s*(?:close|sluiten|sluit|ok|okay|got\s*it|begrepen|understood|×|x)\s*$"
COOKIE_DISMISS_LABEL = r"^(?:accept\s+all|alle\s+cookies\s+accepteren|alles\s+accepteren|accepteren|accept|akkoord|alleen\s+noodzakelijk|reject\s+all)$"
REAGEER_SECTION_SELECTOR = '#reageer-section, [data-testid="aanbod-reageer-section"]'
ADD_REACTIE_BUTTON_SELECTOR = (
    'button[data-testid="add-reactie-button"], '
    'a[data-testid="add-reactie-button"], '
    '[role="button"][data-testid="add-reactie-button"], '
    '[data-testid="add-reactie-button"] button, '
    '[data-testid="add-reactie-button"] a, '
    '[data-testid="add-reactie-button"] [role="button"]'
)
JUMP_TO_RESPOND_ICON_SELECTOR = '[data-icon-name*="arrow-down" i], [data-testid*="arrow-down" i]'
EMPTY_LIST_RE = re.compile(
    r"\b(?:0\s+(?:results?|offerings?|dwellings?|woningen|resultaten)|"
    r"no\s+(?:results?|offerings?|dwellings?|matching\s+offers?)|"
    r"geen\s+(?:aanbod|woningen|resultaten))\b",
    re.IGNORECASE,
)
GATEWAY_ERROR_RE = re.compile(
    r"\b(?:502\s+bad\s+gateway|503\s+service|504\s+gateway|just\s+a\s+moment|"
    r"too\s+many\s+requests|rate\s+limit(?:ed)?)\b",
    re.IGNORECASE,
)
RATE_LIMIT_BODY_RE = re.compile(
    r"\b(?:just\s+a\s+moment|too\s+many\s+requests|rate\s+limit(?:ed)?)\b",
    re.IGNORECASE,
)

HEADLESS = os.getenv("ROOMMATCH_HEADLESS", "1").strip() == "1"
AUTO_RESPOND = os.getenv("ROOMMATCH_AUTO_RESPOND", "1").strip() == "1"
MAX_RESPONSES = max(1, int(os.getenv("ROOMMATCH_MAX_RESPONSES", "5").strip() or "5"))
LOOP_MINUTES = max(0.0, float(os.getenv("ROOMMATCH_LOOP_MINUTES", "0").strip() or "0"))
POLL_SECONDS = max(5, int(float(os.getenv("ROOMMATCH_POLL_SECONDS", "9").strip() or "9")))
POLL_JITTER_SECONDS = max(
    0.0, float(os.getenv("ROOMMATCH_POLL_JITTER_SECONDS", "1.5").strip() or "1.5")
)
_raw_offpeak = float(os.getenv("ROOMMATCH_OFFPEAK_POLL_SECONDS", "40").strip() or "40")
OFFPEAK_POLL_SECONDS = 0 if _raw_offpeak <= 0 else max(POLL_SECONDS, int(_raw_offpeak))
OFFPEAK_JITTER_SECONDS = max(
    0.0, float(os.getenv("ROOMMATCH_OFFPEAK_JITTER_SECONDS", "5").strip() or "5")
)
PEAK_TZ = os.getenv("ROOMMATCH_PEAK_TZ", "Europe/Amsterdam").strip() or "Europe/Amsterdam"
PEAK_START_HOUR = max(0, min(23, int(os.getenv("ROOMMATCH_PEAK_START_HOUR", "8").strip() or "8")))
PEAK_END_HOUR = max(0, min(24, int(os.getenv("ROOMMATCH_PEAK_END_HOUR", "18").strip() or "18")))
PEAK_WEEKDAYS_ONLY = os.getenv("ROOMMATCH_PEAK_WEEKDAYS_ONLY", "1").strip() == "1"
MIN_PAUSE_SECONDS = max(0.5, float(os.getenv("ROOMMATCH_MIN_PAUSE_SECONDS", "2").strip() or "2"))
MAX_RATE_LIMIT_RETRIES = max(
    1, int(os.getenv("ROOMMATCH_MAX_RATE_LIMIT_RETRIES", "8").strip() or "8")
)
BLOCK_ASSETS = os.getenv("ROOMMATCH_BLOCK_ASSETS", "1").strip() == "1"

BLOCKED_RESOURCE_TYPES = frozenset({"image", "media", "font"})
BLOCKED_TRACKER_HOSTS = (
    "google-analytics.com",
    "googletagmanager.com",
    "analytics.google.com",
    "doubleclick.net",
    "hotjar.com",
    "clarity.ms",
    "connect.facebook.net",
    "maps.googleapis.com",
    "maps.gstatic.com",
    "tile.openstreetmap.org",
)


def _get_peak_tz():
    try:
        return ZoneInfo(PEAK_TZ)
    except Exception:
        log.warning("Invalid ROOMMATCH_PEAK_TZ=%r; falling back to UTC.", PEAK_TZ)
        return timezone.utc


def _is_peak_window(now=None):
    """True when `now` falls inside the configured peak polling window."""
    if OFFPEAK_POLL_SECONDS <= 0:
        return True
    dt = now if now is not None else datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    local = dt.astimezone(_get_peak_tz())
    if PEAK_WEEKDAYS_ONLY and local.weekday() >= 5:
        return False
    if PEAK_START_HOUR == PEAK_END_HOUR:
        return True
    if PEAK_START_HOUR < PEAK_END_HOUR:
        return PEAK_START_HOUR <= local.hour < PEAK_END_HOUR
    return local.hour >= PEAK_START_HOUR or local.hour < PEAK_END_HOUR


def _next_poll_interval(now=None):
    """Target spacing (seconds) between consecutive scan starts, with symmetric jitter."""
    if _is_peak_window(now):
        base = float(POLL_SECONDS)
        jitter_cfg = float(POLL_JITTER_SECONDS)
    else:
        base = float(max(POLL_SECONDS, OFFPEAK_POLL_SECONDS))
        jitter_cfg = float(OFFPEAK_JITTER_SECONDS)
    if jitter_cfg <= 0:
        return base
    jitter = min(jitter_cfg, base)
    return base + random.uniform(-jitter, jitter)


MAX_CONSECUTIVE_FAILURES = max(
    1, int(os.getenv("ROOMMATCH_MAX_CONSECUTIVE_FAILURES", "5").strip() or "5")
)  # loop mode: give up (and let the supervisor restart us) after this many
SCAN_MARGIN_SECONDS = 10.0  # stop before the deadline so cron jobs don't overlap
MAX_ATTEMPTS = 3            # retries for a listing whose Respond failed
ALERT_COOLDOWN = 6 * 3600   # seconds between "something is broken" alerts

EMAIL = os.getenv("ROOMMATCH_EMAIL", "").strip()
PASSWORD = os.getenv("ROOMMATCH_PASSWORD", "")
TELEGRAM_BOT_TOKEN = os.getenv("ROOMMATCH_TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("ROOMMATCH_TELEGRAM_CHAT_ID", "").strip()

SESSION_FILE = Path(os.getenv("ROOMMATCH_SESSION_FILE", "roommatch_session.json"))
SESSION_KEY = os.getenv("ROOMMATCH_SESSION_KEY", "").strip()
# A session is as good as a password. On GitHub Actions (public repo) it is only kept when encrypted.
REUSE_SESSION = os.getenv("ROOMMATCH_REUSE_SESSION", "0").strip() == "1"
USE_SESSION = REUSE_SESSION and (bool(SESSION_KEY) or os.getenv("GITHUB_ACTIONS", "").lower() != "true")

DB_PATH = Path("roommatch_seen.sqlite3")
DEBUG_DIR = Path("debug")

# (rows saved as "skipped_city" by an older version are deliberately not "done": they get re-checked)
DONE_STATUSES = {"responded", "already_responded"}
_notified_this_process = set()  # avoids repeating the same Telegram message on every refresh in loop mode

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("roommatch_monitor.log", encoding="utf-8")],
)
log = logging.getLogger("roommatch")


class TransientSiteError(RuntimeError):
    """Temporary site/network failure (e.g. HTTP 5xx/429 or transient navigation hiccup)."""


class RateLimitError(TransientSiteError):
    """HTTP 429 or bot-challenge page requesting a temporary backoff."""

    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


class LoginError(RuntimeError):
    """Login flow failed or session could not be established."""


# --------------------------------------------------------------------------- #
# Saved session (cookies) so we do not have to log in every run
# --------------------------------------------------------------------------- #
def _fernet():
    if not SESSION_KEY:
        return None
    if Fernet is None:
        raise RuntimeError("ROOMMATCH_SESSION_KEY is set but 'cryptography' is not installed (add it to requirements.txt).")
    return Fernet(SESSION_KEY.encode())


def load_session():
    """Playwright storage_state saved by a previous run, or None."""
    if not USE_SESSION or not SESSION_FILE.exists():
        return None
    try:
        raw = SESSION_FILE.read_bytes()
        f = _fernet()
        if f:
            raw = f.decrypt(raw)
        state = json.loads(raw)
        log.info("Loaded saved session (%d cookies).", len(state.get("cookies", [])))
        return state
    except Exception as exc:
        log.warning("Ignoring unreadable session file (%s); will log in normally.", type(exc).__name__)
        return None


async def save_session(context):
    if not USE_SESSION:
        return
    try:
        raw = json.dumps(await context.storage_state()).encode()
        f = _fernet()
        if f:
            raw = f.encrypt(raw)
        SESSION_FILE.write_bytes(raw)
        try:
            os.chmod(SESSION_FILE, 0o600)
        except OSError:
            pass
    except Exception as exc:
        log.warning("Could not save session: %s", exc)


# --------------------------------------------------------------------------- #
# Database
# --------------------------------------------------------------------------- #
def _connect():
    return contextlib.closing(sqlite3.connect(DB_PATH))


def init_db():
    with _connect() as con, con:
        # Old tables (`listings`) from the previous monitor are left untouched.
        con.execute("""
            CREATE TABLE IF NOT EXISTS offers (
                key TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                url TEXT NOT NULL,
                status TEXT,
                attempts INTEGER DEFAULT 0,
                notified INTEGER DEFAULT 0,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS metadata (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)


def reset_failed():
    """One-off cleanup: forget listings that were marked failed (or left unfinished) so they get retried."""
    with _connect() as con, con:
        n = con.execute("DELETE FROM offers WHERE status IS NULL OR status = 'failed'").rowcount
    log.info("Reset: forgot %d failed/unfinished listing(s); they will be retried.", n)


def get_offer(key):
    with _connect() as con:
        row = con.execute(
            "SELECT status, attempts, notified FROM offers WHERE key = ?", (key,)
        ).fetchone()
    return {"status": row[0], "attempts": row[1] or 0, "notified": row[2] or 0} if row else None


def has_done_slug(slug):
    """True if a listing with this slug was already responded to (e.g. under /en/ or Dutch path)."""
    if not slug:
        return False
    escaped = slug.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    with _connect() as con:
        row = con.execute(
            "SELECT status FROM offers WHERE (url LIKE ? ESCAPE '\\' OR url LIKE ? ESCAPE '\\') "
            "AND status IN ('responded', 'already_responded') LIMIT 1",
            (f"%/{escaped}", f"%/{escaped}/"),
        ).fetchone()
    return bool(row)


def save_offer(item, status=None, attempts=None, notified=None):
    row = get_offer(item["key"]) or {"status": None, "attempts": 0, "notified": 0}
    with _connect() as con, con:
        con.execute(
            """INSERT OR REPLACE INTO offers(key, title, url, status, attempts, notified, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)""",
            (
                item["key"], item["title"], item["url"],
                status if status is not None else row["status"],
                attempts if attempts is not None else row["attempts"],
                notified if notified is not None else row["notified"],
            ),
        )


def get_meta(key, default=None):
    with _connect() as con:
        row = con.execute("SELECT value FROM metadata WHERE key = ?", (key,)).fetchone()
    return row[0] if row else default


def set_meta(key, value):
    with _connect() as con, con:
        con.execute("INSERT OR REPLACE INTO metadata(key, value) VALUES (?, ?)", (key, str(value)))


# --------------------------------------------------------------------------- #
# Telegram
# --------------------------------------------------------------------------- #
def _redact_secret(text):
    s = str(text)
    if TELEGRAM_BOT_TOKEN:
        s = s.replace(TELEGRAM_BOT_TOKEN, "***")
    return s


def _send_telegram_sync(request):
    with urllib.request.urlopen(request, timeout=20) as resp:
        resp.read()


async def notify(message):
    log.info("TELEGRAM: %s", message.replace("\n", " | "))
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return True
    data = urllib.parse.urlencode({
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message[:4000],
        "disable_web_page_preview": "false",
    }).encode()
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage", data=data
    )
    try:
        await asyncio.to_thread(_send_telegram_sync, request)
        return True
    except Exception as exc:
        log.warning("Telegram notification failed: %s", _redact_secret(exc))
        return False


async def alert_once(message):
    """Send a 'something is wrong' message at most once per ALERT_COOLDOWN."""
    now = int(time.time())
    last = int(get_meta("last_alert", "0") or 0)
    if now - last >= ALERT_COOLDOWN:
        if await notify(message):
            set_meta("last_alert", now)


# --------------------------------------------------------------------------- #
# Browser helpers
# --------------------------------------------------------------------------- #
def visible(page, locator):
    """Restrict a locator to visible elements (works across open shadow DOM)."""
    return locator.and_(page.locator(":visible"))


def interactive_locator(page, pattern):
    """Button or link matching `pattern`."""
    regex = re.compile(pattern, re.IGNORECASE)
    return page.get_by_role("button", name=regex).or_(page.get_by_role("link", name=regex))


def action_locator(page, pattern):
    """Button, link or plain text matching `pattern` (any of them)."""
    regex = re.compile(pattern, re.IGNORECASE)
    return interactive_locator(page, pattern).or_(page.get_by_text(regex))


async def click_label(page, pattern, description, timeout=15000):
    combined = visible(page, action_locator(page, pattern)).first
    inter = visible(page, interactive_locator(page, pattern)).first
    try:
        await combined.wait_for(state="visible", timeout=timeout)
        target = inter if await inter.is_visible() else combined
        await target.click(timeout=min(timeout, 10000))
        log.info("Clicked: %s", description)
    except Exception as exc:
        raise RuntimeError(f"Could not find/click '{description}'.") from exc


async def settle(page, timeout=10000):
    try:
        await page.wait_for_load_state("networkidle", timeout=timeout)
        return True
    except Exception:
        return False


async def dismiss_cookie_banner(page, timeout=800):
    """Best-effort dismiss of cookie consent banners so they don't cover buttons."""
    try:
        containers = page.locator(
            '[id*="cookie" i], [class*="cookie" i], [id*="consent" i], '
            '[class*="consent" i], [aria-label*="cookie" i]'
        )
        regex = re.compile(COOKIE_DISMISS_LABEL, re.IGNORECASE)
        btn = visible(
            page,
            containers.get_by_role("button", name=regex).or_(containers.get_by_role("link", name=regex)),
        ).first
        if timeout > 0:
            await btn.wait_for(state="visible", timeout=timeout)
        elif not await btn.is_visible():
            return
        await btn.click(timeout=1500)
        log.info("Dismissed cookie banner.")
        await page.wait_for_timeout(300)
    except Exception:
        pass


async def save_debug(page, reason=""):
    DEBUG_DIR.mkdir(exist_ok=True)
    now = time.time()
    stamp = time.strftime("%Y%m%d_%H%M%S", time.localtime(now)) + f"_{int((now % 1) * 1000):03d}"
    saved_any = False

    try:
        url = ""
        title = ""
        closed = True
        if page is not None:
            closed = page.is_closed()
            try:
                url = page.url
            except Exception:
                pass
            if not closed:
                try:
                    title = await asyncio.wait_for(page.title(), timeout=3.0)
                except Exception:
                    pass
        meta_text = f"timestamp={stamp}\nreason={reason}\nclosed={closed}\nurl={url}\ntitle={title}\n"
        (DEBUG_DIR / f"page_{stamp}.meta.txt").write_text(meta_text, encoding="utf-8")
        saved_any = True
    except Exception as exc:
        log.warning("Could not save debug metadata: %s", exc)

    if page is None or page.is_closed():
        if saved_any:
            log.info("Debug metadata saved (page closed): debug/page_%s.meta.txt", stamp)
        return

    try:
        await page.screenshot(
            path=str(DEBUG_DIR / f"page_{stamp}.png"),
            full_page=True,
            animations="disabled",
            timeout=8000,
        )
        saved_any = True
    except Exception:
        try:
            await page.screenshot(
                path=str(DEBUG_DIR / f"page_{stamp}.png"),
                full_page=False,
                animations="disabled",
                timeout=5000,
            )
            saved_any = True
        except Exception as exc:
            log.warning("Could not save debug screenshot: %s", exc)

    try:
        txt = await page.locator("body").inner_text(timeout=5000)
        (DEBUG_DIR / f"page_{stamp}.txt").write_text(txt, encoding="utf-8")
        saved_any = True
    except Exception as exc:
        log.warning("Could not save debug text: %s", exc)

    try:
        html = await asyncio.wait_for(page.content(), timeout=5.0)
        (DEBUG_DIR / f"page_{stamp}.html").write_text(html, encoding="utf-8")
        saved_any = True
    except Exception as exc:
        log.warning("Could not save debug HTML: %s", exc)

    if saved_any:
        log.info("Debug snapshot saved: debug/page_%s.*", stamp)


async def launch_browser(p):
    launch_args = ["--disable-blink-features=AutomationControlled"]
    try:
        return await p.chromium.launch(headless=HEADLESS, args=launch_args)
    except Exception as exc:
        log.warning("Default Playwright Chromium launch failed (%s); trying system Chrome channel.", exc)
        return await p.chromium.launch(channel="chrome", headless=HEADLESS, args=launch_args)


def _should_block_request(resource_type, url):
    if resource_type in BLOCKED_RESOURCE_TYPES:
        return True
    try:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
    except Exception:
        return False
    if not host:
        return False
    return any(host == h or host.endswith(f".{h}") for h in BLOCKED_TRACKER_HOSTS)


async def _block_assets_route(route):
    try:
        req = route.request
        if _should_block_request(req.resource_type, req.url):
            await route.abort()
        else:
            await route.continue_()
    except Exception:
        pass


async def create_context(browser, storage_state=None):
    context = await browser.new_context(
        viewport={"width": 1440, "height": 1000},
        locale="en-US",
        storage_state=storage_state,
    )
    if BLOCK_ASSETS:
        await context.route("**/*", _block_assets_route)
    return context


async def _dismiss_dialog(dialog):
    try:
        log.info("Dismissing browser %s dialog: %s", dialog.type, dialog.message[:200])
        await dialog.dismiss()
    except Exception:
        pass


async def create_page(context):
    page = await context.new_page()
    page.set_default_timeout(10000)
    page.on("dialog", lambda d: asyncio.ensure_future(_dismiss_dialog(d)))
    return page


async def _safe_close_context(context):
    if context is None:
        return
    try:
        await context.close()
    except Exception:
        pass


# --------------------------------------------------------------------------- #
# URL / Response / Auth helpers
# --------------------------------------------------------------------------- #
def _start_host_regex():
    parsed = urlparse(START_URL)
    host = parsed.hostname or "roommatch.nl"
    if host in ("www.roommatch.nl", "roommatch.nl"):
        return re.compile(r"^https://(?:www\.)?roommatch\.nl/")
    return re.compile(rf"^{re.escape(parsed.scheme)}://{re.escape(parsed.netloc)}/")


def is_on_start_host(url):
    return bool(_start_host_regex().match(url or ""))


def _is_oauth_callback_url(url):
    return bool(re.search(r"(?:[?&#](?:code|access_token|id_token|error)=|/callback(?:/|\?|$))", url or "", re.I))


def _norm_host(netloc):
    """Lower-cased host[:port] without a leading 'www.' (roommatch.nl == www.roommatch.nl)."""
    return (netloc or "").lower().removeprefix("www.")


def url_has_filters(url, base_list_url=None, direct_only=None, require_english=False):
    if not url:
        return False
    base = BASE_LIST_URL if base_list_url is None else base_list_url
    direct = DIRECT_ONLY if direct_only is None else direct_only
    parsed = urlparse(url)
    base_parsed = urlparse(base)
    if parsed.netloc and base_parsed.netloc and _norm_host(parsed.netloc) != _norm_host(base_parsed.netloc):
        return False
    base_path = base_parsed.path.rstrip("/")
    path = parsed.path.rstrip("/")
    if require_english:
        path_ok = path == base_path or path.startswith(base_path + "/")
    else:
        path_ok = (
            path == base_path
            or path.startswith(base_path + "/")
            or path == "/aanbod/te-huur"
            or path.startswith("/aanbod/te-huur/")
        )
    if not path_ok:
        return False
    if "locatie=" not in url:
        return False
    if direct and "toekenning=3" not in url:
        return False
    return True


def _parse_retry_after(resp):
    """Best-effort parse of a numeric Retry-After HTTP header in seconds."""
    if resp is None:
        return None
    try:
        headers = resp.headers or {}
    except Exception:
        return None
    raw = None
    for k, v in headers.items():
        if str(k).lower() == "retry-after":
            raw = str(v).strip()
            break
    if not raw:
        return None
    try:
        val = float(raw)
        return val if val > 0 else None
    except ValueError:
        return None


def _check_response_status(resp, action_desc):
    if resp is None:
        return
    if resp.status == 429:
        raise RateLimitError(
            f"HTTP 429 while {action_desc}",
            retry_after=_parse_retry_after(resp),
        )
    if resp.status >= 500:
        raise TransientSiteError(f"HTTP {resp.status} while {action_desc}")


async def is_logged_out(page, timeout=2500):
    """True when the header shows a visible 'Log in' button/link."""
    login_loc = visible(page, interactive_locator(page, LOGIN_LABEL)).first
    if timeout <= 0:
        try:
            return await login_loc.is_visible()
        except Exception:
            return False
    logged_in_loc = visible(page, interactive_locator(page, LOGGED_IN_LABEL)).first
    try:
        await login_loc.or_(logged_in_loc).first.wait_for(state="visible", timeout=timeout)
        return await login_loc.is_visible()
    except Exception:
        return False


# Backward-compatible alias in case external callers import logged_out.
logged_out = is_logged_out


async def wait_for_auth_settled(page, timeout=10000):
    """Wait for OAuth callback / SPA auth hydration to finish and confirm not logged out."""
    deadline = time.monotonic() + timeout / 1000.0
    min_confirm_time = time.monotonic() + min(0.5, timeout / 4000.0)
    logged_in_loc = visible(page, interactive_locator(page, LOGGED_IN_LABEL)).first
    login_loc = visible(page, interactive_locator(page, LOGIN_LABEL)).first

    while time.monotonic() < deadline:
        if is_on_start_host(page.url) and not _is_oauth_callback_url(page.url):
            try:
                body_text = (await page.locator("body").inner_text(timeout=1000)).strip()
            except Exception:
                body_text = ""
            if body_text:
                try:
                    login_vis = await login_loc.is_visible()
                except Exception:
                    login_vis = False
                try:
                    logged_in_vis = await logged_in_loc.is_visible()
                except Exception:
                    logged_in_vis = False

                if logged_in_vis and not login_vis:
                    return True
                if not login_vis and time.monotonic() >= min_confirm_time:
                    return True
        await asyncio.sleep(0.25)

    if not is_on_start_host(page.url) or _is_oauth_callback_url(page.url):
        return False
    try:
        body_text = (await page.locator("body").inner_text(timeout=1000)).strip()
    except Exception:
        body_text = ""
    if not body_text:
        return False
    return not await is_logged_out(page, timeout=300)


# --------------------------------------------------------------------------- #
# Login
# --------------------------------------------------------------------------- #
async def submit_step(page, field, description):
    """Validate a login step: click Next/Log in/submit button, else press Enter."""
    submit_btn = visible(page, page.locator('button[type="submit"], input[type="submit"]'))
    next_btn = visible(page, interactive_locator(page, NEXT_LABEL))
    combined = next_btn.or_(submit_btn).first
    try:
        await combined.wait_for(state="visible", timeout=10000)
        target = next_btn.first if await next_btn.first.is_visible() else submit_btn.first
        await target.click(timeout=10000)
        log.info("Clicked: %s", description)
        return
    except Exception:
        log.info("No submit/next button for '%s'; pressing Enter.", description)
    await field.press("Enter")


async def _find_visible_email_input(page):
    selectors = [
        'input[type="email"]',
        'input[name*="email" i]',
        'input[name*="user" i]',
        'input[autocomplete="email"]',
        'input[autocomplete="username"]',
    ]
    # Only allow plain text inputs once navigated off Roommatch onto ROOM.nl login.
    if not is_on_start_host(page.url):
        selectors.append('input[type="text"]')
    loc = visible(page, page.locator(", ".join(selectors))).first
    try:
        if await loc.is_visible():
            return loc
    except Exception:
        pass
    return None


async def login(page):
    log.info("Opening Roommatch...")
    resp = await page.goto(START_URL, wait_until="domcontentloaded", timeout=45000)
    _check_response_status(resp, "opening Roommatch")
    await settle(page, timeout=8000)
    await dismiss_cookie_banner(page)

    try:
        already_logged_in = (
            not await is_logged_out(page, timeout=3000)
            and await visible(page, interactive_locator(page, LOGGED_IN_LABEL)).first.is_visible()
        )
    except Exception:
        already_logged_in = False
    if already_logged_in:
        log.info("Already logged in on Roommatch; skipping login flow.")
        return

    await click_label(page, LOGIN_LABEL, "Log in / Inloggen", timeout=20000)
    await dismiss_cookie_banner(page)
    await click_label(page, ROOM_LOGIN_LABEL, "Log in via ROOM.nl", timeout=20000)

    password_loc = visible(page, page.locator('input[type="password"]')).first
    logged_in_loc = visible(page, interactive_locator(page, LOGGED_IN_LABEL)).first
    left_start_host = False
    email_input = None
    password_input = None
    sso_done = False

    deadline = time.monotonic() + 25.0
    while time.monotonic() < deadline:
        if not is_on_start_host(page.url):
            left_start_host = True

        email_input = await _find_visible_email_input(page)
        if email_input is not None:
            break

        try:
            if await password_loc.is_visible():
                password_input = password_loc
                break
        except Exception:
            pass

        try:
            logged_in_vis = await logged_in_loc.is_visible()
        except Exception:
            logged_in_vis = False
        if is_on_start_host(page.url) and not _is_oauth_callback_url(page.url):
            if logged_in_vis and not await is_logged_out(page, timeout=200):
                sso_done = True
                break
            if left_start_host and not await is_logged_out(page, timeout=300):
                try:
                    if (await page.locator("body").inner_text(timeout=500)).strip():
                        sso_done = True
                        break
                except Exception:
                    pass

        await asyncio.sleep(0.25)
    else:
        raise LoginError(f"Timed out waiting for ROOM.nl login form or SSO redirect (at {page.url}).")

    if email_input is not None:
        await email_input.fill(EMAIL)
        await submit_step(page, email_input, "Next (email)")

    if not sso_done and password_input is None:
        pw_deadline = time.monotonic() + 25.0
        while time.monotonic() < pw_deadline:
            if not is_on_start_host(page.url):
                left_start_host = True
            try:
                if await password_loc.is_visible():
                    password_input = password_loc
                    break
            except Exception:
                pass
            if left_start_host and is_on_start_host(page.url) and not _is_oauth_callback_url(page.url):
                if not await is_logged_out(page, timeout=300):
                    sso_done = True
                    break
            await asyncio.sleep(0.25)
        else:
            raise LoginError(f"Timed out waiting for password step on ROOM.nl (at {page.url}).")

    if password_input is not None:
        await password_input.fill(PASSWORD)
        await submit_step(page, password_input, "Next (password)")

    if not sso_done:
        try:
            await page.wait_for_url(_start_host_regex(), timeout=45000)
        except PlaywrightTimeoutError as exc:
            raise LoginError(f"Did not return to Roommatch after submitting credentials (at {page.url}).") from exc

    await settle(page, timeout=15000)
    await dismiss_cookie_banner(page)
    if not await wait_for_auth_settled(page, timeout=10000):
        log.warning("Auth still settling or 'Log in' visible right after ROOM.nl return.")
    log.info("Logged in, back on Roommatch: %s", page.url.split("#")[0])


async def _wait_for_list_or_auth_ready(page, timeout=12000):
    """Wait until listings, an empty-list message, a Log in button, or a gateway/rate-limit page appears."""
    detail_links = page.locator('a[href*="/detail"]').first
    empty_loc = visible(page, page.get_by_text(EMPTY_LIST_RE)).first
    login_loc = visible(page, interactive_locator(page, LOGIN_LABEL)).first
    error_loc = visible(page, page.get_by_text(GATEWAY_ERROR_RE)).first
    return await _wait_any([
        asyncio.create_task(detail_links.wait_for(state="attached", timeout=timeout)),
        asyncio.create_task(empty_loc.wait_for(state="visible", timeout=timeout)),
        asyncio.create_task(login_loc.wait_for(state="visible", timeout=timeout)),
        asyncio.create_task(error_loc.wait_for(state="visible", timeout=timeout)),
    ])


async def open_list(page, list_url, refresh_only=False):
    """Open the filtered listing page (English) and let the SPA read the filters.
    refresh_only=True: if we are already on the filtered list, just reload it."""
    already_there = url_has_filters(page.url, require_english=True)
    if refresh_only and already_there:
        try:
            resp = await page.reload(wait_until="domcontentloaded", timeout=45000)
            _check_response_status(resp, "reloading list")
        except TransientSiteError:
            raise
        except Exception as exc:
            log.warning("Reloading list failed (%s); falling back to full navigation.", exc)
            resp = await page.goto(list_url, wait_until="domcontentloaded", timeout=45000)
            _check_response_status(resp, "loading list (fallback)")
    else:
        resp = await page.goto(list_url, wait_until="domcontentloaded", timeout=45000)
        _check_response_status(resp, "opening list")
        resp = await page.reload(wait_until="domcontentloaded", timeout=45000)  # make the SPA re-read the hash
        _check_response_status(resp, "reloading list for hash filters")

    if not url_has_filters(page.url, require_english=False):
        log.warning("Filters missing from URL (%s); re-applying list URL.", page.url)
        resp = await page.goto(list_url, wait_until="domcontentloaded", timeout=45000)
        _check_response_status(resp, "re-applying list filters")
        resp = await page.reload(wait_until="domcontentloaded", timeout=45000)
        _check_response_status(resp, "reloading list for hash filters")
        if not url_has_filters(page.url, require_english=False):
            raise RuntimeError(f"Filters not active in URL after navigation: {page.url}")

    ready = await _wait_for_list_or_auth_ready(page, timeout=12000)
    await dismiss_cookie_banner(page, timeout=0 if (refresh_only and ready) else 800)

    if not url_has_filters(page.url, require_english=False):
        log.warning("Filters missing from URL after render (%s); re-applying list URL.", page.url)
        resp = await page.goto(list_url, wait_until="domcontentloaded", timeout=45000)
        _check_response_status(resp, "re-applying list filters")
        resp = await page.reload(wait_until="domcontentloaded", timeout=45000)
        _check_response_status(resp, "reloading list for hash filters")
        if not url_has_filters(page.url, require_english=False):
            raise RuntimeError(f"Filters not active in URL after navigation: {page.url}")
        ready = await _wait_for_list_or_auth_ready(page, timeout=12000)
        if not url_has_filters(page.url, require_english=False):
            raise RuntimeError(f"Filters not active in URL after navigation: {page.url}")

    return ready


# --------------------------------------------------------------------------- #
# Listings
# --------------------------------------------------------------------------- #
DETAIL_PATH_RE = re.compile(r"^(?:/[A-Za-z0-9_-]+)*/details?/[^/]+$")

READ_LINKS_JS = """els => els.map(a => {
    let cardText = '';
    let el = a;
    for (let i = 0; i < 6 && el; i++) {
        const t = (el.innerText || '').replace(/\\s+/g, ' ').trim();
        if (t.length >= 8 && t.length < 1200) { cardText = t; break; }
        el = el.parentElement || (el.getRootNode && el.getRootNode().host) || null;
    }
    return {
        href: a.getAttribute('href') || '',
        text: (a.innerText || a.getAttribute('aria-label') || '').trim(),
        card_text: cardText
    };
})"""


async def _wait_any(tasks):
    pending = set(tasks)
    try:
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                if t.exception() is None:
                    return True
        return False
    finally:
        for t in pending:
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t


async def _extract_listings(page):
    raw = await page.locator("a[href]").evaluate_all(READ_LINKS_JS)
    host = urlparse(page.url).netloc
    found = {}
    for a in raw:
        href = (a.get("href") or "").strip()
        if not href or href.startswith(("mailto:", "tel:", "javascript:")):
            continue
        full = urljoin(page.url.split("#")[0], href)
        parsed = urlparse(full)
        if parsed.netloc and _norm_host(parsed.netloc) != _norm_host(host):
            continue
        clean_path = parsed.path.rstrip("/")
        if not DETAIL_PATH_RE.fullmatch(clean_path):
            continue
        title = re.sub(r"\s+", " ", a.get("text") or "").strip()
        card = re.sub(r"\s+", " ", a.get("card_text") or "").strip()
        if len(title) < 3:
            title = card
        canonical = parsed._replace(path=clean_path, query="", fragment="").geturl()
        key = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        candidate_title = (title or "Roommatch listing")[:300]
        existing = found.get(key)
        if existing is None or len(candidate_title) > len(existing["title"]):
            found[key] = {
                "key": key,
                "title": candidate_title,
                "card": (card or (existing["card"] if existing else ""))[:300],
                "url": canonical,
            }
    return list(found.values())


def _has_actionable_item(items, transient_retries=None):
    for item in items:
        row = get_offer(item["key"])
        slug = item["url"].rstrip("/").rsplit("/", 1)[-1]
        if row and (
            row["status"] in DONE_STATUSES
            or (row["status"] == "failed" and row["attempts"] >= MAX_ATTEMPTS)
        ):
            continue
        if has_done_slug(slug):
            continue
        if transient_retries is not None and transient_retries.get(item["key"], 0) >= 2:
            continue
        return True
    return False


async def collect_listings(page, settled=True, transient_retries=None):
    # Playwright locators see inside open shadow DOM (document.querySelectorAll does not),
    # and the site is built from web components.
    detail_links = page.locator('a[href*="/detail"]')
    empty_loc = visible(page, page.get_by_text(EMPTY_LIST_RE)).first
    wait_ms = 5000 if settled else 10000
    await _wait_any([
        asyncio.create_task(detail_links.first.wait_for(state="attached", timeout=wait_ms)),
        asyncio.create_task(empty_loc.wait_for(state="visible", timeout=wait_ms)),
    ])

    items = await _extract_listings(page)
    if len(items) >= 5 and not _has_actionable_item(items, transient_retries=transient_retries):
        # Scroll a little so lazily rendered cards appear, stopping early if nothing new loads.
        prev_count = await detail_links.count()
        stagnant = 0
        loaded_more = False
        for _ in range(3):
            try:
                await page.mouse.wheel(0, 3000)
            except Exception:
                break
            await page.wait_for_timeout(300)
            new_count = await detail_links.count()
            if new_count > prev_count:
                prev_count = new_count
                stagnant = 0
                loaded_more = True
            else:
                stagnant += 1
                if stagnant >= 2:
                    break
        if loaded_more:
            await page.wait_for_timeout(800)
            items = await _extract_listings(page)

    return items


async def close_popup(page):
    """Close the reminder popup that appears after responding.
    Escape is the primary method (confirmed to work); close buttons are a fallback.
    Never clicks 'delete'."""
    dialogs = visible(
        page,
        page.locator('[role="dialog"], [aria-modal="true"], .modal, [class*="modal"], [class*="popup"]'),
    )
    saw_dialog = False
    try:
        await dialogs.first.wait_for(state="visible", timeout=1200)
        saw_dialog = True
    except Exception:
        saw_dialog = False

    try:
        await page.keyboard.press("Escape")
    except Exception:
        pass

    if saw_dialog:
        try:
            await dialogs.first.wait_for(state="hidden", timeout=600)
        except Exception:
            pass
    else:
        try:
            if await dialogs.count() == 0:
                return
            await dialogs.first.wait_for(state="hidden", timeout=600)
        except Exception:
            pass

    try:
        if await dialogs.count() == 0:
            return
    except Exception:
        return

    regex = re.compile(CLOSE_LABEL, re.IGNORECASE)
    for locator in (
        visible(page, dialogs.get_by_role("button", name=regex)),
        visible(page, dialogs.get_by_role("link", name=regex)),
    ):
        try:
            btn = locator.first
            await btn.wait_for(state="visible", timeout=1500)
            await btn.click(timeout=2000)
            log.info("Closed popup with its close button.")
            try:
                await dialogs.first.wait_for(state="hidden", timeout=600)
            except Exception:
                pass
            return
        except Exception:
            continue


async def open_from_list(page, item, list_url):
    """Respond only works after opening the listing from the list, so: load the
    filtered Matching-offers list, click the listing, and return the page that
    shows it (a new tab if the site opens one). None if it is no longer listed."""
    slug = item["url"].rstrip("/").rsplit("/", 1)[-1]
    safe_slug = slug.replace("\\", "\\\\").replace('"', '\\"')
    exact_sel = (
        f'a[href$="/details/{safe_slug}"], a[href$="/details/{safe_slug}/"], '
        f'a[href$="/detail/{safe_slug}"], a[href$="/detail/{safe_slug}/"]'
    )
    fallback_sel = f'a[href*="/details/{safe_slug}"], a[href*="/detail/{safe_slug}"]'

    async def _pick_visible_link():
        exact = visible(page, page.locator(exact_sel)).first
        if await exact.is_visible():
            return exact
        fb = visible(page, page.locator(fallback_sel)).first
        if await fb.is_visible():
            return fb
        return None

    link = await _pick_visible_link() if url_has_filters(page.url, require_english=False) else None
    if link is None and not url_has_filters(page.url, require_english=False) and re.search(r"/details?/", page.url):
        try:
            await page.go_back(wait_until="domcontentloaded", timeout=5000)
        except Exception:
            pass
        if url_has_filters(page.url, require_english=False):
            combined = visible(page, page.locator(f"{exact_sel}, {fallback_sel}")).first
            try:
                await combined.wait_for(state="visible", timeout=2500)
            except PlaywrightTimeoutError:
                pass
            link = await _pick_visible_link()
    if link is None:
        await open_list(page, list_url)
        combined = visible(page, page.locator(f"{exact_sel}, {fallback_sel}")).first
        try:
            await combined.wait_for(state="visible", timeout=10000)
        except PlaywrightTimeoutError:
            for _ in range(3):
                try:
                    await page.mouse.wheel(0, 3000)
                except Exception:
                    break
                await page.wait_for_timeout(400)
            try:
                await combined.wait_for(state="visible", timeout=10000)
            except PlaywrightTimeoutError:
                return None
        link = await _pick_visible_link()
        if link is None:
            return None

    context = page.context
    before_pages = set(context.pages)
    await link.scroll_into_view_if_needed()
    await link.click(timeout=8000)

    async def _wait_for_target():
        nav_deadline = time.monotonic() + 15.0
        while time.monotonic() < nav_deadline:
            new_pages = [p for p in context.pages if p not in before_pages]
            if new_pages:
                return new_pages[-1]
            if re.search(r"/details?/", page.url):
                return page
            await asyncio.sleep(0.05)
        return None

    target = await _wait_for_target()
    if target is None:
        log.warning("First click on %s did not navigate; retrying once.", item["url"])
        link = (await _pick_visible_link()) or link
        await link.scroll_into_view_if_needed()
        await link.click(timeout=8000)
        target = await _wait_for_target()
        if target is None:
            raise TransientSiteError(f"Clicking listing did not navigate to detail page: {item['url']}")

    try:
        await target.wait_for_load_state("domcontentloaded", timeout=15000)
    except Exception:
        pass
    return target


async def process_listing(page, item, row, list_url):
    """Returns (new_status, clicked_respond)."""
    work = await open_from_list(page, item, list_url)
    if work is None:
        log.info("No longer in the filtered list, skipped for now: %s", item["url"])
        return None, False
    try:
        return await respond_on_listing(work, item, row)
    finally:
        if work is not page and not work.is_closed():
            try:
                await work.close()
            except Exception:
                pass


async def _notify_new_listing_once(item, row, save_notified=True):
    if (not row or not row["notified"]) and item["key"] not in _notified_this_process:
        await notify(f"🏠 New matching listing\n{item['title']}\n{item['url']}")
        _notified_this_process.add(item["key"])
        if save_notified and AUTO_RESPOND:
            save_offer(item, notified=1)


async def _is_element_disabled(locator):
    try:
        if await locator.is_disabled():
            return True
    except Exception:
        pass
    try:
        return (await locator.get_attribute("aria-disabled") or "").lower() == "true"
    except Exception:
        return False


def _respond_locators(page):
    reageer_section = page.locator(REAGEER_SECTION_SELECTOR)
    respond_inter = interactive_locator(page, RESPOND_LABEL)
    jump_icon = page.locator(JUMP_TO_RESPOND_ICON_SELECTOR)
    return {
        "reageer_section_vis": visible(page, reageer_section).first,
        "add_reactie_btn": visible(page, page.locator(ADD_REACTIE_BUTTON_SELECTOR)).first,
        "section_respond": visible(page, interactive_locator(reageer_section, RESPOND_LABEL)).first,
        "all_respond": visible(page, respond_inter),
        "jump_respond": visible(page, respond_inter.filter(has=jump_icon)),
        "non_jump_respond": visible(page, respond_inter.filter(has_not=jump_icon)),
        "delete_any": visible(page, action_locator(page, DELETE_LABEL)).first,
    }


async def _pick_respond_target(locs):
    if await locs["add_reactie_btn"].is_visible():
        return locs["add_reactie_btn"], "add_reactie"
    if await locs["section_respond"].is_visible():
        return locs["section_respond"], "reageer_section"
    if await locs["reageer_section_vis"].is_visible():
        return None, "section_without_button"
    non_jump_count = await locs["non_jump_respond"].count()
    if non_jump_count >= 2:
        return locs["non_jump_respond"].last, "fallback_last"
    if non_jump_count == 1:
        return locs["non_jump_respond"].first, "fallback_single"
    if await locs["jump_respond"].first.is_visible():
        return locs["jump_respond"].first, "jump_only"
    return None, "none"


async def _wait_for_second_step_respond(page, locs, before_url, before_non_jump_count, timeout_s=2.0):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if await locs["delete_any"].is_visible():
            return None, None
        if await locs["add_reactie_btn"].is_visible():
            return locs["add_reactie_btn"], "add_reactie"
        if await locs["section_respond"].is_visible():
            return locs["section_respond"], "reageer_section"
        if await locs["non_jump_respond"].count() > before_non_jump_count:
            return locs["non_jump_respond"].last, "second_respond"
        if page.url != before_url:
            try:
                await page.wait_for_load_state("domcontentloaded", timeout=5000)
            except Exception:
                pass
            await settle(page, timeout=3000)
            ready = (
                locs["delete_any"]
                .or_(locs["add_reactie_btn"])
                .or_(locs["section_respond"])
                .or_(locs["non_jump_respond"].first)
            ).first
            try:
                await ready.wait_for(state="visible", timeout=3000)
            except PlaywrightTimeoutError:
                pass
            if await locs["delete_any"].is_visible():
                return None, None
            el, kind = await _pick_respond_target(locs)
            if el is not None and kind not in ("none", "section_without_button", "jump_only"):
                return el, f"url_change_{kind}"
            return None, None
        await asyncio.sleep(0.1)
    return None, None


async def respond_on_listing(page, item, row):
    locs = _respond_locators(page)
    delete_any = locs["delete_any"]
    actionable_ready = (
        delete_any
        .or_(locs["add_reactie_btn"])
        .or_(locs["section_respond"])
        .or_(locs["non_jump_respond"].first)
    ).first
    initial_ready = (
        actionable_ready
        .or_(locs["all_respond"].first)
        .or_(locs["reageer_section_vis"])
    ).first
    try:
        await initial_ready.wait_for(state="visible", timeout=20000)
    except PlaywrightTimeoutError:
        pass

    if await delete_any.is_visible():
        log.info("Already responded: %s", item["url"])
        return "already_responded", False

    respond_el, target_kind = await _pick_respond_target(locs)

    if target_kind == "jump_only":
        try:
            await actionable_ready.or_(locs["reageer_section_vis"]).first.wait_for(state="visible", timeout=2500)
        except PlaywrightTimeoutError:
            pass
        if await delete_any.is_visible():
            log.info("Already responded: %s", item["url"])
            return "already_responded", False
        respond_el, target_kind = await _pick_respond_target(locs)

    if target_kind == "section_without_button":
        try:
            await delete_any.or_(locs["add_reactie_btn"]).or_(locs["section_respond"]).first.wait_for(
                state="visible", timeout=2500
            )
        except PlaywrightTimeoutError:
            pass
        if await delete_any.is_visible():
            log.info("Already responded: %s", item["url"])
            return "already_responded", False
        respond_el, target_kind = await _pick_respond_target(locs)

    if respond_el is None or not await respond_el.is_visible():
        if await is_logged_out(page, timeout=2000):
            log.warning("Session logged out on listing page: %s", item["url"])
            return "logged_out", False
        if not AUTO_RESPOND:
            log.warning("Dry run: no Respond button found on %s", item["url"])
            await _notify_new_listing_once(item, row, save_notified=False)
            return None, False  # dry run: nothing recorded
        await _notify_new_listing_once(item, row)
        await save_debug(page, reason="no_respond_button")
        await notify(f"⚠️ No Respond button found (closed, not eligible, or layout changed):\n{item['url']}")
        return "failed", False

    if not AUTO_RESPOND:
        await _notify_new_listing_once(item, row, save_notified=False)
        return None, False  # dry run: nothing recorded, will be handled by a real run

    if target_kind == "jump_only":
        if await _is_element_disabled(respond_el):
            await _notify_new_listing_once(item, row)
            await save_debug(page, reason="respond_disabled")
            await notify(f"⚠️ Respond button is disabled (not eligible or response limit reached):\n{item['url']}")
            return "failed", False
        await respond_el.click(timeout=8000)
        log.info("Clicked jump-to-Respond button: %s", item["url"])
        try:
            await actionable_ready.wait_for(state="visible", timeout=8000)
        except PlaywrightTimeoutError:
            pass
        if await delete_any.is_visible():
            notify_task = asyncio.create_task(_notify_new_listing_once(item, row))
            try:
                await close_popup(page)
            finally:
                await notify_task
            await notify(f"✅ Responded: {item['title']}\n{item['url']}")
            return "responded", True
        respond_el, target_kind = await _pick_respond_target(locs)
        if (
            target_kind in ("none", "section_without_button", "jump_only")
            or respond_el is None
            or not await respond_el.is_visible()
        ):
            if await is_logged_out(page, timeout=2000):
                log.warning("Session logged out on listing page: %s", item["url"])
                return "logged_out", False
            await _notify_new_listing_once(item, row)
            await save_debug(page, reason="no_respond_button")
            await notify(f"⚠️ No Respond button found (closed, not eligible, or layout changed):\n{item['url']}")
            return "failed", False

    if await _is_element_disabled(respond_el):
        await _notify_new_listing_once(item, row)
        await save_debug(page, reason="respond_disabled")
        await notify(f"⚠️ Respond button is disabled (not eligible or response limit reached):\n{item['url']}")
        return "failed", False

    before_url = page.url
    before_non_jump_count = (
        await locs["non_jump_respond"].count()
        if target_kind in ("fallback_single", "fallback_last")
        else 0
    )
    # Click Respond before waiting on Telegram HTTP so direct offers are submitted immediately.
    await respond_el.click(timeout=8000)
    log.info("Clicked Respond (%s): %s", target_kind, item["url"])

    if target_kind in ("fallback_single", "fallback_last"):
        second_el, second_kind = await _wait_for_second_step_respond(
            page, locs, before_url, before_non_jump_count, timeout_s=2.0
        )
        if second_el is not None:
            if await _is_element_disabled(second_el):
                await _notify_new_listing_once(item, row)
                await save_debug(page, reason="respond_disabled")
                await notify(
                    f"⚠️ Respond button is disabled (not eligible or response limit reached):\n{item['url']}"
                )
                return "failed", False
            await second_el.click(timeout=8000)
            log.info("Clicked second-step Respond (%s): %s", second_kind, item["url"])

    notify_task = asyncio.create_task(_notify_new_listing_once(item, row))
    try:
        await close_popup(page)

        try:
            await delete_any.wait_for(state="visible", timeout=15000)
        except PlaywrightTimeoutError:
            resp = await page.reload(wait_until="domcontentloaded", timeout=30000)
            _check_response_status(resp, "confirming response after reload")
            await settle(page, timeout=10000)
            try:
                await delete_any.wait_for(state="visible", timeout=10000)
            except PlaywrightTimeoutError:
                await notify_task
                await save_debug(page, reason="respond_unconfirmed")
                await notify(f"❌ Respond clicked but could not confirm it worked:\n{item['url']}")
                return "failed", True
    finally:
        if not notify_task.done():
            await notify_task
        else:
            notify_task.result()

    await notify(f"✅ Responded: {item['title']}\n{item['url']}")
    return "responded", True


async def diagnose_empty(page):
    """Manual runs only: explain why the list is empty."""
    hrefs = await page.locator("a[href]").evaluate_all("els => els.map(a => a.getAttribute('href') || '')")
    detail = [h for h in hrefs if "detail" in h.lower()]
    log.info("DIAG page %s: %d links, %d contain 'detail': %s", page.url, len(hrefs), len(detail), detail[:5])


async def scan_once(page, context, fresh_login=False, refresh_only=False, debug_empty=False, transient_retries=None):
    """One scan. fresh_login: log in, THEN open the list. Otherwise refresh and return
    'relogin' if the 'Log in' button reappears."""
    if fresh_login:
        await login(page)
        log.info("Opening list: %s", LIST_URL)
        settled = await open_list(page, LIST_URL, refresh_only=False)
        if not await wait_for_auth_settled(page, timeout=8000):
            log.warning("Header shows 'Log in' after opening list; reloading once to let session settle.")
            settled = await open_list(page, LIST_URL, refresh_only=True)
            if not await wait_for_auth_settled(page, timeout=8000):
                raise LoginError("Still logged out after logging in.")
    else:
        log.info("%s list: %s", "Refreshing" if refresh_only else "Opening", LIST_URL)
        settled = await open_list(page, LIST_URL, refresh_only=refresh_only)
        if refresh_only:
            if await is_logged_out(page, timeout=0):
                log.info("Logged out (session expired): requesting clean re-login.")
                return "relogin"
            if not settled and await is_logged_out(page, timeout=2500):
                log.info("Logged out (session expired): requesting clean re-login.")
                return "relogin"
        elif await is_logged_out(page, timeout=2500):
            log.info("Logged out (session expired): requesting clean re-login.")
            return "relogin"

    if USE_SESSION:
        await save_session(context)

    log.info("List page loaded: %s", page.url)
    if "/en/" not in urlparse(page.url).path:
        log.warning("The list page is not the English one; listing titles may be in Dutch.")

    items = await collect_listings(page, settled=settled, transient_retries=transient_retries)
    log.info("%d listing(s) on the filtered list.", len(items))

    if not items:
        if refresh_only and await is_logged_out(page, timeout=300):
            log.info("Logged out (session expired): requesting clean re-login.")
            return "relogin"
        # Normal when nothing matches. Nothing is written to the DB here, so an
        # empty scan never creates a commit.
        body_raw = await page.locator("body").inner_text(timeout=5000)
        body = re.sub(r"\s+", " ", body_raw).strip()
        log.info("No listings. Page text starts with: %s", body[:300])
        if RATE_LIMIT_BODY_RE.search(body):
            raise RateLimitError(f"Rate limit or bot-challenge page on list scan: {body[:120]!r}")
        if not body or GATEWAY_ERROR_RE.search(body):
            raise TransientSiteError(f"Empty or gateway error page on list scan: {body[:120]!r}")
        if debug_empty:
            await save_debug(page, reason="debug_empty")
            try:
                await diagnose_empty(page)
            except Exception:
                log.exception("Diagnostics failed.")
        return "ok"

    clicks = 0
    for item in items:
        row = get_offer(item["key"])
        slug = item["url"].rstrip("/").rsplit("/", 1)[-1]
        if row and (
            row["status"] in DONE_STATUSES
            or (row["status"] == "failed" and row["attempts"] >= MAX_ATTEMPTS)
        ):
            continue
        if has_done_slug(slug):
            continue
        if transient_retries is not None and transient_retries.get(item["key"], 0) >= 2:
            continue
        if clicks >= MAX_RESPONSES:
            log.info("Respond limit reached for this scan (%d); the rest waits for the next scan.", MAX_RESPONSES)
            break

        try:
            status, clicked = await process_listing(page, item, row, LIST_URL)
        except (TransientSiteError, PlaywrightTimeoutError) as exc:
            log.exception("Transient error processing listing: %s", item["url"])
            await save_debug(page, reason=f"listing_transient_{type(exc).__name__}")
            if transient_retries is not None:
                transient_retries[item["key"]] = transient_retries.get(item["key"], 0) + 1
            continue
        except Exception as exc:
            log.exception("Processing failed: %s", item["url"])
            await save_debug(page, reason=f"listing_error_{type(exc).__name__}")
            status, clicked = "failed", False

        if status == "logged_out":
            log.warning("Lost login while processing %s; triggering immediate re-login.", item["url"])
            return "relogin"

        clicks += 1 if clicked else 0
        if status:
            attempts = (row["attempts"] if row else 0) + (1 if status == "failed" else 0)
            save_offer(item, status=status, attempts=attempts)

    return "ok"


async def run(browser, saved_session=None):
    peak_desc = (
        f"{POLL_SECONDS}±{POLL_JITTER_SECONDS:g}s"
        if POLL_JITTER_SECONDS > 0
        else f"{POLL_SECONDS}s"
    )
    if OFFPEAK_POLL_SECONDS > 0:
        offpeak_desc = (
            f"{max(POLL_SECONDS, OFFPEAK_POLL_SECONDS)}±{OFFPEAK_JITTER_SECONDS:g}s"
            if OFFPEAK_JITTER_SECONDS > 0
            else f"{max(POLL_SECONDS, OFFPEAK_POLL_SECONDS)}s"
        )
        days_desc = "Mon-Fri" if PEAK_WEEKDAYS_ONLY else "daily"
        schedule_desc = (
            f"peak {peak_desc} ({days_desc} {PEAK_START_HOUR:02d}:00-{PEAK_END_HOUR:02d}:00 {PEAK_TZ}), "
            f"off-peak {offpeak_desc}"
        )
    else:
        schedule_desc = f"refresh every {peak_desc}"
    log.info(
        "Direct offer only: %s | areas: %d | assets blocked: %s | %s",
        "yes" if DIRECT_ONLY else "NO",
        len(LOCATIONS),
        "yes" if BLOCK_ASSETS else "no",
        f"loop {LOOP_MINUTES:g} min, {schedule_desc}" if LOOP_MINUTES > 0 else "single scan",
    )
    debug_empty_env = os.getenv("ROOMMATCH_DEBUG_EMPTY", "0").strip() == "1"
    deadline = time.monotonic() + LOOP_MINUTES * 60
    cycle = 0
    consecutive_failures = 0
    rate_limit_hits = 0
    cooldown_extra = 0.0
    last_peak_state = None
    successful_cycles = 0
    transient_retries = {}
    need_login = saved_session is None

    context = await create_context(browser, storage_state=saved_session)
    page = await create_page(context)
    try:
        while True:
            cycle += 1
            started = time.monotonic()
            if LOOP_MINUTES > 0 and OFFPEAK_POLL_SECONDS > 0:
                in_peak = _is_peak_window()
                if in_peak != last_peak_state:
                    last_peak_state = in_peak
                    if in_peak:
                        log.info("Switching to peak polling (~%s).", peak_desc)
                    else:
                        log.info("Switching to off-peak polling (~%s).", offpeak_desc)
            try:
                if need_login and cycle > 1:
                    await _safe_close_context(context)
                    context = await create_context(browser, storage_state=None)
                    page = await create_page(context)
                elif page.is_closed():
                    page = await create_page(context)

                result = await scan_once(
                    page,
                    context,
                    fresh_login=need_login,
                    refresh_only=(cycle > 1 and not need_login),
                    debug_empty=debug_empty_env and cycle == 1,
                    transient_retries=transient_retries,
                )
                if result == "relogin":
                    log.info("Session lost; recreating browser context and logging in again.")
                    await _safe_close_context(context)
                    context = await create_context(browser, storage_state=None)
                    page = await create_page(context)
                    recovery = await scan_once(
                        page,
                        context,
                        fresh_login=True,
                        refresh_only=False,
                        debug_empty=debug_empty_env and cycle == 1,
                        transient_retries=transient_retries,
                    )
                    if recovery != "ok":
                        raise LoginError("Immediate recovery re-login did not complete.")

                need_login = False
                consecutive_failures = 0
                rate_limit_hits = 0
                if cooldown_extra > 0:
                    cooldown_extra = max(0.0, cooldown_extra - 5.0)
                successful_cycles += 1
            except RateLimitError as exc:
                rate_limit_hits += 1
                await save_debug(page, reason=f"cycle_{cycle}_rate_limit_{rate_limit_hits}")

                if LOOP_MINUTES <= 0:
                    if rate_limit_hits < 2:
                        pause = min(15.0, float(exc.retry_after or 5.0))
                        log.warning(
                            "Rate limited on single scan (%d/2): %s; retrying in %.1fs.",
                            rate_limit_hits,
                            exc,
                            pause,
                        )
                        await asyncio.sleep(pause)
                        continue
                    raise

                if rate_limit_hits >= MAX_RATE_LIMIT_RETRIES:
                    raise

                base_backoff = min(180.0, 20.0 * (2 ** (rate_limit_hits - 1)))
                pause = max(base_backoff, float(exc.retry_after or 0.0)) + random.uniform(0.0, 5.0)
                cooldown_extra = max(cooldown_extra, 10.0)
                if time.monotonic() + pause + SCAN_MARGIN_SECONDS >= deadline:
                    if successful_cycles > 0:
                        log.info(
                            "Stopping loop near deadline after rate limit (%d successful scan(s)).",
                            successful_cycles,
                        )
                        return True
                    raise
                log.warning(
                    "Rate limited on scan %d (%d/%d): %s; keeping session and backing off %.1fs.",
                    cycle,
                    rate_limit_hits,
                    MAX_RATE_LIMIT_RETRIES,
                    exc,
                    pause,
                )
                await asyncio.sleep(pause)
                continue
            except Exception as exc:
                consecutive_failures += 1
                await save_debug(page, reason=f"cycle_{cycle}_failure_{type(exc).__name__}")

                if LOOP_MINUTES <= 0:
                    if consecutive_failures < 2:
                        need_login = True
                        log.exception("Single scan failed (%d/2); recreating context and retrying once.", consecutive_failures)
                        await asyncio.sleep(2.0)
                        continue
                    raise

                if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                    raise

                need_login = (
                    isinstance(exc, LoginError)
                    or consecutive_failures >= 2
                    or successful_cycles == 0
                )
                if not need_login:
                    try:
                        if not page.is_closed():
                            await page.close()
                    except Exception:
                        pass
                    try:
                        page = await create_page(context)
                    except Exception:
                        log.warning("Could not open a new page in the current context; will recreate the context.")
                        need_login = True

                log.exception(
                    "Scan %d failed (%d/%d in a row); %s.",
                    cycle,
                    consecutive_failures,
                    MAX_CONSECUTIVE_FAILURES,
                    "will recreate context and log in again" if need_login else "will recreate page and retry without logging in",
                )
                pause = min(float(POLL_SECONDS), 5.0 * consecutive_failures)
                if time.monotonic() + pause + SCAN_MARGIN_SECONDS >= deadline:
                    if successful_cycles > 0:
                        log.info("Stopping loop near deadline after %d successful scan(s).", successful_cycles)
                        return True
                    raise
                await asyncio.sleep(pause)
                continue

            # Target interval (with jitter + any post-429 cooldown) is the spacing between
            # scan STARTS, so the pause shrinks by the time the scan took.
            pause = max(
                MIN_PAUSE_SECONDS,
                _next_poll_interval() + cooldown_extra - (time.monotonic() - started),
            )
            if LOOP_MINUTES <= 0 or time.monotonic() + pause + SCAN_MARGIN_SECONDS >= deadline:
                return True
            await asyncio.sleep(pause)
    finally:
        await _safe_close_context(context)


async def run_login_only(browser):
    context = await create_context(browser)
    page = await create_page(context)
    try:
        await login(page)
        if not await wait_for_auth_settled(page, timeout=8000):
            raise LoginError("Header still shows 'Log in' after login test.")
        return True
    except Exception:
        await save_debug(page, reason="login_only_failure")
        raise
    finally:
        await _safe_close_context(context)


async def main(argv=None):
    parser = argparse.ArgumentParser(description="Roommatch monitor & auto-responder")
    parser.add_argument("--login-only", action="store_true", help="Test ROOM.nl login only and exit")
    args = parser.parse_args(argv)

    if not EMAIL or not PASSWORD:
        print("ERROR: set ROOMMATCH_EMAIL and ROOMMATCH_PASSWORD.")
        return 2

    if args.login_only:
        log.info("Mode: LOGIN TEST ONLY")
        async with async_playwright() as p:
            browser = await launch_browser(p)
            try:
                await run_login_only(browser)
                log.info("Login test succeeded.")
                return 0
            except Exception as exc:
                log.exception("Login test failed: %s", exc)
                return 1
            finally:
                await browser.close()

    init_db()
    if os.getenv("ROOMMATCH_RESET_FAILED", "0").strip() == "1":
        reset_failed()
    log.info("Mode: %s", "AUTO-RESPOND" if AUTO_RESPOND else "DRY RUN (notify only)")
    log.info("Direct offer only: %s", "yes" if DIRECT_ONLY else "NO (test: all allocation types)")

    async with async_playwright() as p:
        browser = await launch_browser(p)
        saved = load_session()
        try:
            ok = await run(browser, saved_session=saved)
            return 0 if ok else 1
        except Exception as exc:
            log.exception("Run failed.")
            await alert_once(f"❌ Roommatch monitor failed: {type(exc).__name__}: {str(exc)[:200]}")
            return 1
        finally:
            await browser.close()


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        print("\nStopped.")
        sys.exit(130)
