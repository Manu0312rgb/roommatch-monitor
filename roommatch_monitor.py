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
  ROOMMATCH_POLL_SECONDS   pause between two refreshes in loop mode (default 45, min 15)
  ROOMMATCH_RESET_FAILED   "1" = at start, forget listings marked failed so they are retried (one-off)
  ROOMMATCH_REUSE_SESSION  "0" (default) log in at the start of every run; "1" reuse the saved session
  ROOMMATCH_SESSION_FILE   where the session is saved when reuse is on (default roommatch_session.json)
  ROOMMATCH_SESSION_KEY    optional Fernet key; if set, the session file is encrypted.
                           REQUIRED on GitHub Actions (public repo), otherwise the session
                           is not saved there. Generate one with:
                           python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
"""

import asyncio
import hashlib
import json
import logging
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from urllib.parse import urljoin, urlparse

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
ROOM_LOGIN_LABEL = r"(?:log\s*in|inloggen).*(?:via|met)\s*ROOM\.nl"
NEXT_LABEL = r"^(?:next|suivant|volgende)$"
RESPOND_LABEL = r"^\s*(?:respond|reageer)\s*$"
DELETE_LABEL = r"^\s*(?:delete\s+response|verwijder\s+reactie)\s*$"
CLOSE_LABEL = r"^\s*(?:close|sluiten|sluit|ok|okay|got\s*it|begrepen|understood|×|x)\s*$"

HEADLESS = os.getenv("ROOMMATCH_HEADLESS", "1").strip() == "1"
AUTO_RESPOND = os.getenv("ROOMMATCH_AUTO_RESPOND", "1").strip() == "1"
MAX_RESPONSES = int(os.getenv("ROOMMATCH_MAX_RESPONSES", "5") or "5")
LOOP_MINUTES = float(os.getenv("ROOMMATCH_LOOP_MINUTES", "0") or "0")
POLL_SECONDS = max(15, int(float(os.getenv("ROOMMATCH_POLL_SECONDS", "45") or "45")))
MAX_CONSECUTIVE_FAILURES = 3  # loop mode: give up (and let the supervisor restart us) after this many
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
def init_db():
    with sqlite3.connect(DB_PATH) as con:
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
    with sqlite3.connect(DB_PATH) as con:
        n = con.execute("DELETE FROM offers WHERE status IS NULL OR status = 'failed'").rowcount
    log.info("Reset: forgot %d failed/unfinished listing(s); they will be retried.", n)


def get_offer(key):
    with sqlite3.connect(DB_PATH) as con:
        row = con.execute(
            "SELECT status, attempts, notified FROM offers WHERE key = ?", (key,)
        ).fetchone()
    return {"status": row[0], "attempts": row[1] or 0, "notified": row[2] or 0} if row else None


def save_offer(item, status=None, attempts=None, notified=None):
    row = get_offer(item["key"]) or {"status": None, "attempts": 0, "notified": 0}
    with sqlite3.connect(DB_PATH) as con:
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
    with sqlite3.connect(DB_PATH) as con:
        row = con.execute("SELECT value FROM metadata WHERE key = ?", (key,)).fetchone()
    return row[0] if row else default


def set_meta(key, value):
    with sqlite3.connect(DB_PATH) as con:
        con.execute("INSERT OR REPLACE INTO metadata(key, value) VALUES (?, ?)", (key, str(value)))


# --------------------------------------------------------------------------- #
# Telegram
# --------------------------------------------------------------------------- #
async def notify(message):
    log.info("TELEGRAM: %s", message.replace("\n", " | "))
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return
    data = urllib.parse.urlencode({
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message[:4000],
        "disable_web_page_preview": "false",
    }).encode()
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage", data=data
    )
    try:
        await asyncio.to_thread(urllib.request.urlopen, request, timeout=20)
    except Exception as exc:
        log.warning("Telegram notification failed: %s", exc)


async def alert_once(message):
    """Send a 'something is wrong' message at most once per ALERT_COOLDOWN."""
    now = int(time.time())
    last = int(get_meta("last_alert", "0") or 0)
    if now - last >= ALERT_COOLDOWN:
        set_meta("last_alert", now)
        await notify(message)


# --------------------------------------------------------------------------- #
# Browser helpers
# --------------------------------------------------------------------------- #
def action_locator(page, pattern):
    """Button, link or plain text matching `pattern` (any of them)."""
    regex = re.compile(pattern, re.IGNORECASE)
    return (
        page.get_by_role("button", name=regex)
        .or_(page.get_by_role("link", name=regex))
        .or_(page.get_by_text(regex))
    )


async def click_label(page, pattern, description, timeout=3500):
    regex = re.compile(pattern, re.IGNORECASE)
    candidates = [
        page.get_by_role("button", name=regex),
        page.get_by_role("link", name=regex),
        page.get_by_text(regex),
    ]
    last_error = None
    for locator in candidates:
        try:
            item = locator.first
            await item.wait_for(state="visible", timeout=timeout)
            await item.click(timeout=timeout)
            log.info("Clicked: %s", description)
            return
        except Exception as exc:
            last_error = exc
    raise RuntimeError(f"Could not find/click '{description}'.") from last_error


async def settle(page, timeout=15000):
    try:
        await page.wait_for_load_state("networkidle", timeout=timeout)
    except Exception:
        pass


async def save_debug(page):
    DEBUG_DIR.mkdir(exist_ok=True)
    stamp = time.strftime("%Y%m%d_%H%M%S")
    try:
        await page.screenshot(path=str(DEBUG_DIR / f"page_{stamp}.png"), full_page=True)
        (DEBUG_DIR / f"page_{stamp}.txt").write_text(
            await page.locator("body").inner_text(), encoding="utf-8"
        )
        (DEBUG_DIR / f"page_{stamp}.html").write_text(await page.content(), encoding="utf-8")
        log.info("Debug snapshot saved: debug/page_%s.*", stamp)
    except Exception as exc:
        log.warning("Could not save debug snapshot: %s", exc)


# --------------------------------------------------------------------------- #
# Login
# --------------------------------------------------------------------------- #
async def submit_step(page, field, description):
    """Validate a login step: click Next/Volgende (longer wait), else a submit
    button, else press Enter in the field."""
    try:
        await click_label(page, NEXT_LABEL, description, timeout=10000)
        return
    except Exception:
        log.info("'%s' button not found by label; trying a submit button.", description)
    try:
        btn = page.locator('button[type="submit"], input[type="submit"]').first
        await btn.wait_for(state="visible", timeout=3000)
        await btn.click(timeout=3000)
        log.info("Clicked: %s (submit button)", description)
        return
    except Exception:
        log.info("No submit button; pressing Enter for '%s'.", description)
    await field.press("Enter")


async def login(page):
    log.info("Opening Roommatch...")
    await page.goto(START_URL, wait_until="domcontentloaded", timeout=30000)
    await click_label(page, LOGIN_LABEL, "Log in / Inloggen")
    await click_label(page, ROOM_LOGIN_LABEL, "Log in via ROOM.nl")

    email_input = page.locator('input[type="email"]').first
    try:
        await email_input.wait_for(state="visible", timeout=8000)
    except PlaywrightTimeoutError:
        email_input = page.locator('input:not([type="hidden"]):not([type="password"])').first
        await email_input.wait_for(state="visible", timeout=8000)
    await email_input.fill(EMAIL)
    await submit_step(page, email_input, "Next (email)")

    password_input = page.locator('input[type="password"]').first
    await password_input.wait_for(state="visible", timeout=15000)
    await password_input.fill(PASSWORD)
    await submit_step(page, password_input, "Next (password)")

    await page.wait_for_url(re.compile(r"^https://(www\.)?roommatch\.nl/"), timeout=30000)
    await settle(page)
    log.info("Logged in, back on Roommatch: %s", page.url.split("#")[0])


async def open_list(page, list_url, refresh_only=False):
    """Open the filtered listing page (English) and let the SPA read the filters.
    refresh_only=True: if we are already on the filtered list, just reload it."""
    already_there = page.url.startswith(BASE_LIST_URL) and "locatie=" in page.url
    if refresh_only and already_there:
        await page.reload(wait_until="domcontentloaded", timeout=60000)
    else:
        await page.goto(list_url, wait_until="domcontentloaded", timeout=60000)
        await page.reload(wait_until="domcontentloaded", timeout=60000)  # make the SPA re-read the hash
    await settle(page, 25000)


async def logged_out(page):
    """True when the header shows the 'Log in' button, i.e. the session is missing or expired."""
    regex = re.compile(LOGIN_LABEL, re.IGNORECASE)
    locator = page.get_by_role("button", name=regex).or_(page.get_by_role("link", name=regex)).first
    try:
        await locator.wait_for(state="visible", timeout=2000)
        return True
    except Exception:
        return False


# --------------------------------------------------------------------------- #
# Listings
# --------------------------------------------------------------------------- #
DETAIL_PATH_RE = re.compile(r"^(?:/[A-Za-z0-9_-]+)*/details?/[^/]+$")

WAIT_FOR_DETAIL_LINKS_JS = """() => Array.from(document.querySelectorAll('a[href]')).some(a => {
    try { return /\\/details?\\/[^/]+\\/?$/.test(new URL(a.href, location.href).pathname); }
    catch (_) { return false; }
})"""

READ_LINKS_JS = """els => els.map(a => {
    let cardText = '';
    let el = a;
    for (let i = 0; i < 6 && el; i++, el = el.parentElement) {
        const t = (el.innerText || '').replace(/\\s+/g, ' ').trim();
        if (t.length >= 8 && t.length < 1200) { cardText = t; break; }
    }
    return {
        href: a.getAttribute('href') || '',
        text: (a.innerText || a.getAttribute('aria-label') || '').trim(),
        card_text: cardText
    };
})"""


async def collect_listings(page):
    # Playwright locators see inside open shadow DOM (document.querySelectorAll does not),
    # and the site is built from web components.
    try:
        await page.locator('a[href*="/detail"]').first.wait_for(state="attached", timeout=45000)
    except Exception:
        pass
    # Scroll a little so lazily rendered cards appear, then let things settle.
    for _ in range(4):
        try:
            await page.mouse.wheel(0, 3000)
        except Exception:
            break
        await page.wait_for_timeout(700)
    await page.wait_for_timeout(2500)

    raw = await page.locator("a[href]").evaluate_all(READ_LINKS_JS)
    host = urlparse(page.url).netloc
    found = {}
    for a in raw:
        href = (a.get("href") or "").strip()
        if not href or href.startswith(("mailto:", "tel:", "javascript:")):
            continue
        full = urljoin(page.url.split("#")[0], href)
        parsed = urlparse(full)
        if parsed.netloc and parsed.netloc != host:
            continue
        if not DETAIL_PATH_RE.fullmatch(parsed.path.rstrip("/")):
            continue
        title = re.sub(r"\s+", " ", a.get("text") or "").strip()
        card = re.sub(r"\s+", " ", a.get("card_text") or "").strip()
        if len(title) < 3:
            title = card
        canonical = parsed._replace(query="", fragment="").geturl()
        key = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        found[key] = {"key": key, "title": (title or "Roommatch listing")[:300],
                      "card": card[:300], "url": canonical}
    return list(found.values())


async def close_popup(page):
    """Close the reminder popup that appears after responding.
    Escape is the primary method (confirmed to work); close buttons are a fallback.
    Never clicks 'delete'."""
    await page.wait_for_timeout(1500)
    try:
        await page.keyboard.press("Escape")
        await page.wait_for_timeout(800)
    except Exception:
        pass

    dialogs = page.locator('[role="dialog"], [aria-modal="true"], .modal, [class*="modal"], [class*="popup"]')
    try:
        if not await dialogs.first.is_visible():
            return
    except Exception:
        return

    regex = re.compile(CLOSE_LABEL, re.IGNORECASE)
    for locator in (dialogs.get_by_role("button", name=regex), dialogs.get_by_role("link", name=regex)):
        try:
            btn = locator.first
            await btn.wait_for(state="visible", timeout=1500)
            await btn.click(timeout=2000)
            log.info("Closed popup with its close button.")
            await page.wait_for_timeout(800)
            return
        except Exception:
            continue


async def open_from_list(page, item, list_url):
    """Respond only works after opening the listing from the list, so: load the
    filtered Matching-offers list, click the listing, and return the page that
    shows it (a new tab if the site opens one). None if it is no longer listed."""
    await open_list(page, list_url)

    slug = item["url"].rstrip("/").rsplit("/", 1)[-1]
    link = page.locator(f'a[href*="/details/{slug}"]').first
    try:
        await link.wait_for(state="visible", timeout=30000)
    except PlaywrightTimeoutError:
        return None

    context = page.context
    before = len(context.pages)
    await link.scroll_into_view_if_needed()
    await link.click(timeout=8000)
    await page.wait_for_timeout(1500)
    target = context.pages[-1] if len(context.pages) > before else page
    await settle(target)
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
        if work is not page:
            await work.close()


async def respond_on_listing(page, item, row):
    respond = action_locator(page, RESPOND_LABEL)
    delete = action_locator(page, DELETE_LABEL)
    try:
        await respond.or_(delete).first.wait_for(state="visible", timeout=20000)
    except PlaywrightTimeoutError:
        pass

    if await delete.first.is_visible():
        log.info("Already responded: %s", item["url"])
        return "already_responded", False

    if (not row or not row["notified"]) and item["key"] not in _notified_this_process:
        await notify(f"🏠 New matching listing\n{item['title']}\n{item['url']}")
        _notified_this_process.add(item["key"])
        if AUTO_RESPOND:
            save_offer(item, notified=1)

    if not AUTO_RESPOND:
        return None, False  # dry run: nothing recorded, will be handled by a real run

    if not await respond.first.is_visible():
        await save_debug(page)
        await notify(f"⚠️ No Respond button found (closed, not eligible, or layout changed):\n{item['url']}")
        return "failed", False

    await respond.first.click(timeout=8000)
    log.info("Clicked Respond: %s", item["url"])
    await close_popup(page)

    try:
        await delete.first.wait_for(state="visible", timeout=15000)
    except PlaywrightTimeoutError:
        await page.reload(wait_until="domcontentloaded")
        await settle(page)
        try:
            await delete.first.wait_for(state="visible", timeout=10000)
        except PlaywrightTimeoutError:
            await save_debug(page)
            await notify(f"❌ Respond clicked but could not confirm it worked:\n{item['url']}")
            return "failed", True

    await notify(f"✅ Responded: {item['title']}\n{item['url']}")
    return "responded", True


async def diagnose_empty(page):
    """Manual runs only: explain why the list is empty."""
    hrefs = await page.locator("a[href]").evaluate_all("els => els.map(a => a.getAttribute('href') || '')")
    detail = [h for h in hrefs if "detail" in h.lower()]
    log.info("DIAG page %s: %d links, %d contain 'detail': %s", page.url, len(hrefs), len(detail), detail[:5])


async def scan_once(page, context, fresh_login=False, refresh_only=False, debug_empty=False):
    """One scan. fresh_login: log in, THEN open the list (original order). Otherwise just
    refresh the list and log in again only if the 'Log in' button shows up."""
    if fresh_login:
        await login(page)
        log.info("Opening list: %s", LIST_URL)
        await open_list(page, LIST_URL)
        if await logged_out(page):
            log.warning("Header shows 'Log in' right after logging in; if the listings look wrong, this is why.")
    else:
        log.info("%s list: %s", "Refreshing" if refresh_only else "Opening", LIST_URL)
        await open_list(page, LIST_URL, refresh_only=refresh_only)
        if await logged_out(page):
            log.info("Logged out (session expired): logging in again.")
            await login(page)
            await open_list(page, LIST_URL)
            if await logged_out(page):
                raise RuntimeError("Still logged out after logging in.")
    if USE_SESSION:
        await save_session(context)

    log.info("List page loaded: %s", page.url)
    if "/en/" not in urlparse(page.url).path:
        log.warning("The list page is not the English one; listing titles may be in Dutch.")

    items = await collect_listings(page)
    log.info("%d listing(s) on the filtered list.", len(items))

    if not items:
        # Normal when nothing matches. Nothing is written to the DB here, so an
        # empty scan never creates a commit.
        body = re.sub(r"\s+", " ", await page.locator("body").inner_text())
        log.info("No listings. Page text starts with: %s", body[:300])
        if debug_empty:
            await save_debug(page)
            try:
                await diagnose_empty(page)
            except Exception:
                log.exception("Diagnostics failed.")
        return False

    clicks = 0
    suspect_logout = False
    for item in items:
        row = get_offer(item["key"])
        if row and (row["status"] in DONE_STATUSES
                    or (row["status"] == "failed" and row["attempts"] >= MAX_ATTEMPTS)):
            continue
        if clicks >= MAX_RESPONSES:
            log.info("Respond limit reached for this scan (%d); the rest waits for the next scan.", MAX_RESPONSES)
            break
        try:
            status, clicked = await process_listing(page, item, row, LIST_URL)
        except Exception:
            log.exception("Processing failed: %s", item["url"])
            await save_debug(page)
            status, clicked = "failed", False
        clicks += 1 if clicked else 0
        if status == "failed":
            suspect_logout = True  # a failed Respond is often a lost login: log in again on the next scan
        if status:
            attempts = (row["attempts"] if row else 0) + (1 if status == "failed" else 0)
            save_offer(item, status=status, attempts=attempts)

    return suspect_logout


async def run(page, context, have_session=False):
    log.info("Direct offer only: %s | areas: %d | %s", "yes" if DIRECT_ONLY else "NO", len(LOCATIONS),
             f"loop {LOOP_MINUTES:g} min, refresh every {POLL_SECONDS}s" if LOOP_MINUTES > 0 else "single scan")
    debug_empty_env = os.getenv("ROOMMATCH_DEBUG_EMPTY", "0").strip() == "1"
    deadline = time.monotonic() + LOOP_MINUTES * 60
    cycle = failures = 0
    need_login = not have_session   # log in first on a fresh run, and again after a failed Respond
    while True:
        cycle += 1
        started = time.monotonic()
        try:
            need_login = await scan_once(page, context, fresh_login=need_login,
                                         refresh_only=cycle > 1, debug_empty=debug_empty_env and cycle == 1)
            failures = 0
        except Exception:
            failures += 1
            if LOOP_MINUTES <= 0 or failures >= MAX_CONSECUTIVE_FAILURES:
                raise
            need_login = True
            log.exception("Scan %d failed (%d/%d in a row); will log in again on the next scan.",
                          cycle, failures, MAX_CONSECUTIVE_FAILURES)
            await save_debug(page)
        # POLL_SECONDS is the spacing between scan STARTS, so the pause shrinks by the time the scan took.
        pause = max(5.0, POLL_SECONDS - (time.monotonic() - started))
        if LOOP_MINUTES <= 0 or time.monotonic() + pause >= deadline:
            return True
        await asyncio.sleep(pause)


async def main():
    if not EMAIL or not PASSWORD:
        print("ERROR: set ROOMMATCH_EMAIL and ROOMMATCH_PASSWORD.")
        return 2
    init_db()
    if os.getenv("ROOMMATCH_RESET_FAILED", "0").strip() == "1":
        reset_failed()
    log.info("Mode: %s", "AUTO-RESPOND" if AUTO_RESPOND else "DRY RUN (notify only)")
    log.info("Direct offer only: %s", "yes" if DIRECT_ONLY else "NO (test: all allocation types)")

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=HEADLESS,
            args=["--disable-blink-features=AutomationControlled"],
        )
        saved = load_session()
        context = await browser.new_context(
            viewport={"width": 1440, "height": 1000}, locale="en-US", storage_state=saved
        )
        page = await context.new_page()
        page.set_default_timeout(10000)
        try:
            ok = await run(page, context, have_session=saved is not None)
            return 0 if ok else 1
        except Exception as exc:
            log.exception("Run failed.")
            await save_debug(page)
            await alert_once(f"❌ Roommatch monitor failed: {type(exc).__name__}: {str(exc)[:200]}")
            return 1
        finally:
            await context.close()
            await browser.close()


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        print("\nStopped.")
        sys.exit(130)
