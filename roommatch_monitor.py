"""
Roommatch auto-responder (runs once per execution, built for GitHub Actions).

Flow of one run:
  1. Log in through ROOM.nl (same steps as roommatch_login_test.py).
  2. Click "Matching offers" / "Passend aanbod" (personalised list).
  3. Re-apply the filters: Delft + Den Haag (Regio Haaglanden/Leiden), direct offer only.
  4. For every listing not handled yet:
       - open the detail page,
       - skip it if "Delete response" / "Verwijder reactie" is already there,
       - skip it if it is not in Delft / Den Haag (safety net),
       - send the listing to Telegram,
       - click "Respond" / "Reageer", close the reminder popup,
         and confirm that "Delete response" / "Verwijder reactie" appeared,
       - send the outcome to Telegram.
  5. State is kept in roommatch_seen.sqlite3 (table `offers`), committed by the workflow.

Environment variables:
  ROOMMATCH_EMAIL, ROOMMATCH_PASSWORD            login (GitHub Secrets)
  ROOMMATCH_TELEGRAM_BOT_TOKEN / _CHAT_ID        notifications (GitHub Secrets)
  ROOMMATCH_AUTO_RESPOND   "1" (default) click Respond, "0" = notify only (dry run)
  ROOMMATCH_MAX_RESPONSES  max Respond clicks per run (default 5)
  ROOMMATCH_HEADLESS       "1" (default) headless, "0" to watch it locally
"""

import asyncio
import hashlib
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

START_URL = "https://www.roommatch.nl/"

# Filters, kept in the raw (already encoded) form used by the Roommatch URL hash.
# toekenning=3 -> direct offer ("direct aanbod") only.
DIRECT_ONLY = os.getenv("ROOMMATCH_DIRECT_ONLY", "1").strip() == "1"
FILTER_PARAMS = [
    "locatie=Delft-Regio%2BHaaglanden%252F%2BLeiden",
    "locatie=Den%2BHaag-Regio%2BHaaglanden%252F%2BLeiden",
] + (["toekenning=3"] if DIRECT_ONLY else [])
DEFAULT_SORT = "gesorteerd-op=zoekprofiel"
EN_LIST_URL = "https://www.roommatch.nl/en/offerings/to-rent"
OWN_PARAM_KEYS = {"locatie", "toekenning"}

# English / Dutch (/ French for login) labels.
LOGIN_LABEL = r"^(?:log\s*in|inloggen|se\s+connecter)$"
ROOM_LOGIN_LABEL = r"(?:log\s*in|inloggen).*(?:via|met)\s*ROOM\.nl"
NEXT_LABEL = r"^(?:next|suivant|volgende)$"
MATCHING_LABEL = r"^\s*(?:matching\s+offers?|passend\s+aanbod)\b"
RESPOND_LABEL = r"^\s*(?:respond|reageer)\s*$"
DELETE_LABEL = r"^\s*(?:delete\s+response|verwijder\s+reactie)\s*$"
CLOSE_LABEL = r"^\s*(?:close|sluiten|sluit|ok|okay|got\s*it|begrepen|understood|×|x)\s*$"

# Safety net: only respond to listings whose main content mentions these places.
CITY_RE = re.compile(r"\b(?:Delft|Den\s+Haag|The\s+Hague|'s-Gravenhage)\b", re.IGNORECASE)
REQUIRE_CITY = os.getenv("ROOMMATCH_REQUIRE_CITY", "1").strip() == "1"

HEADLESS = os.getenv("ROOMMATCH_HEADLESS", "1").strip() == "1"
AUTO_RESPOND = os.getenv("ROOMMATCH_AUTO_RESPOND", "1").strip() == "1"
MAX_RESPONSES = int(os.getenv("ROOMMATCH_MAX_RESPONSES", "5") or "5")
MAX_ATTEMPTS = 3            # retries for a listing whose Respond failed
ALERT_COOLDOWN = 6 * 3600   # seconds between "something is broken" alerts

EMAIL = os.getenv("ROOMMATCH_EMAIL", "").strip()
PASSWORD = os.getenv("ROOMMATCH_PASSWORD", "")
TELEGRAM_BOT_TOKEN = os.getenv("ROOMMATCH_TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("ROOMMATCH_TELEGRAM_CHAT_ID", "").strip()

DB_PATH = Path("roommatch_seen.sqlite3")
DEBUG_DIR = Path("debug")

DONE_STATUSES = {"responded", "already_responded", "skipped_city"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("roommatch_monitor.log", encoding="utf-8")],
)
log = logging.getLogger("roommatch")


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
# Login -> Matching offers -> filters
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


ANCESTORS_JS = """el => {
    const out = [];
    let n = el;
    for (let i = 0; i < 10 && n; i++) {
        let d = (n.tagName || '').toLowerCase();
        const href = n.getAttribute && n.getAttribute('href');
        if (href) d += '[href=' + href + ']';
        out.push(d);
        n = n.parentElement || (n.getRootNode && n.getRootNode().host) || null;
    }
    return out;
}"""

HREF_JS = """el => {
    let n = el;
    for (let i = 0; i < 10 && n; i++) {
        const href = n.getAttribute && n.getAttribute('href');
        if (href && !href.startsWith('javascript:') && href !== '#') return href;
        n = n.parentElement || (n.getRootNode && n.getRootNode().host) || null;
    }
    return '';
}"""


async def click_first_visible(locator, timeout=4000):
    for i in range(await locator.count()):
        item = locator.nth(i)
        if await item.is_visible():
            await item.click(timeout=timeout)
            return True
    return False


async def ensure_english(page):
    """The ROOM.nl login lands on the Dutch site; switch the site language to English."""
    dutch = page.get_by_text(re.compile(r"^\s*Passend\s+aanbod\b", re.IGNORECASE))
    try:
        await dutch.first.wait_for(state="attached", timeout=10000)
    except PlaywrightTimeoutError:
        log.info("Site already seems to be in English.")
        return
    try:
        opener_re = re.compile(r"^\s*(?:Nederlands|Taal|Language)\s*$", re.IGNORECASE)
        opened = (
            await click_first_visible(page.get_by_role("button", name=opener_re))
            or await click_first_visible(page.get_by_role("link", name=opener_re))
            or await click_first_visible(page.get_by_text(opener_re))
        )
        if not opened:
            log.info("Language switcher not found; staying on the Dutch site.")
            return
        await page.wait_for_timeout(1000)
        english = re.compile(r"^\s*English\s*$", re.IGNORECASE)
        if await (
            click_first_visible(page.get_by_role("button", name=english))
            if await page.get_by_role("button", name=english).count()
            else click_first_visible(page.get_by_text(english))
        ):
            await settle(page)
            await page.wait_for_timeout(1500)
            log.info("Switched the site to English: %s", page.url.split("#")[0])
        else:
            log.info("English option not found; staying on the Dutch site.")
    except Exception as exc:
        log.info("Could not switch language (%s); continuing.", str(exc).splitlines()[0][:150])


async def open_matching_offers(page):
    """'Passend aanbod' / 'Matching offers' can sit in a collapsed menu, so:
    1) click a visible match, 2) else open the menu and retry,
    3) else follow the link's href, 4) else dispatch the click on the hidden element."""
    matches = page.get_by_text(re.compile(MATCHING_LABEL, re.IGNORECASE))
    try:
        await matches.first.wait_for(state="attached", timeout=20000)
    except PlaywrightTimeoutError:
        raise RuntimeError("No 'Matching offers / Passend aanbod' element found on the page.")

    async def click_visible():
        for i in range(await matches.count()):
            m = matches.nth(i)
            if await m.is_visible():
                await m.click(timeout=5000)
                return True
        return False

    clicked = await click_visible()

    if not clicked:
        menu_re = re.compile(r"^\s*(?:menu|open\s+menu|menu\s+openen|navigatie)\s*$", re.IGNORECASE)
        for locator in (
            page.get_by_role("button", name=menu_re),
            page.locator('[aria-label*="menu" i], [title*="menu" i], [class*="hamburger" i], [class*="burger" i]'),
        ):
            try:
                btn = locator.first
                await btn.wait_for(state="visible", timeout=2000)
                await btn.click(timeout=3000)
                log.info("Opened the navigation menu.")
                await page.wait_for_timeout(1000)
                if await click_visible():
                    clicked = True
                    break
            except Exception:
                continue

    if not clicked:
        first = matches.first
        try:
            log.info("Menu item is hidden; ancestors: %s", " > ".join(await first.evaluate(ANCESTORS_JS)))
            href = await first.evaluate(HREF_JS)
        except Exception:
            href = ""
        if href:
            target = urljoin(page.url, href)
            log.info("Following the menu item's link: %s", target)
            await page.goto(target, wait_until="domcontentloaded", timeout=60000)
        else:
            log.info("No link found; dispatching a click on the hidden menu item.")
            await first.dispatch_event("click")

    log.info("Clicked: Matching offers / Passend aanbod")
    await settle(page)
    await page.wait_for_timeout(2000)
    log.info("Matching offers page: %s", page.url)


def build_filtered_url(current_url):
    """Keep whatever the Matching-offers page already put in the hash
    (e.g. its own 'matching' parameter), then add our location + direct-offer filters."""
    base, _, fragment = current_url.partition("#")
    if not urlparse(base).path.startswith("/en/"):
        base = EN_LIST_URL  # keep the page in English (listing links + notifications)
    fragment = fragment[1:] if fragment.startswith("?") else fragment
    keep = [
        p for p in fragment.split("&")
        if p and p.split("=", 1)[0] not in OWN_PARAM_KEYS
    ]
    if not any(p.startswith("gesorteerd-op=") for p in keep):
        keep.insert(0, DEFAULT_SORT)
    return base + "#?" + "&".join(keep + FILTER_PARAMS)


async def apply_filters(page):
    url = build_filtered_url(page.url)
    log.info("Applying filters: %s", url)
    await page.goto(url, wait_until="domcontentloaded", timeout=60000)
    await page.reload(wait_until="domcontentloaded", timeout=60000)  # make the SPA re-read the hash
    await settle(page, 25000)
    return url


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


async def main_text(page):
    """Text of the main content only (the site header/footer mentions many cities)."""
    for selector in ("main", "article", "[role=main]"):
        loc = page.locator(selector).first
        try:
            if await loc.count():
                txt = await loc.inner_text()
                if len(txt) > 100:
                    return txt
        except Exception:
            pass
    return await page.locator("body").inner_text()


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
    await page.goto(list_url, wait_until="domcontentloaded", timeout=60000)
    await page.reload(wait_until="domcontentloaded", timeout=60000)
    await settle(page, 20000)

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

    if REQUIRE_CITY:
        text = await main_text(page)
        if not CITY_RE.search(text):
            log.info("Outside Delft/Den Haag, skipped: %s", item["url"])
            return "skipped_city", False

    if not row or not row["notified"]:
        await notify(f"🏠 New matching listing\n{item['title']}\n{item['url']}")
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


async def diagnose_empty(page, matching_url):
    """Manual runs only: explain why the filtered list is empty."""
    async def links(pg):
        hrefs = await pg.locator("a[href]").evaluate_all("els => els.map(a => a.getAttribute('href') || '')")
        detail = [h for h in hrefs if "detail" in h.lower()]
        return len(hrefs), detail

    total, detail = await links(page)
    log.info("DIAG filtered page %s: %d links, %d contain 'detail': %s",
             page.url, total, len(detail), detail[:5])
    await page.goto(matching_url, wait_until="domcontentloaded", timeout=60000)
    await settle(page, 20000)
    items = await collect_listings(page)
    total, detail = await links(page)
    log.info("DIAG unfiltered Matching offers page %s: %d listing(s) recognised, %d links, "
             "%d contain 'detail': %s", page.url, len(items), total, len(detail), detail[:5])
    for it in items[:10]:
        log.info("DIAG listing: %s | %s", it["title"][:80], it["url"])


async def run(page):
    await login(page)
    await ensure_english(page)
    await open_matching_offers(page)
    matching_url = page.url
    list_url = await apply_filters(page)

    items = await collect_listings(page)
    log.info("%d listing(s) on the filtered Matching offers page.", len(items))

    if not items:
        # Normal when nothing matches. Nothing is written to the DB here, so an
        # empty scan never creates a commit.
        body = re.sub(r"\s+", " ", await page.locator("body").inner_text())
        log.info("No listings. Page text starts with: %s", body[:300])
        if os.getenv("ROOMMATCH_DEBUG_EMPTY", "0").strip() == "1":
            await save_debug(page)
            try:
                await diagnose_empty(page, matching_url)
            except Exception:
                log.exception("Diagnostics failed.")
        return True

    skipped_city = 0
    clicks = 0
    for item in items:
        row = get_offer(item["key"])
        if row and (row["status"] in DONE_STATUSES
                    or (row["status"] == "failed" and row["attempts"] >= MAX_ATTEMPTS)):
            continue
        if clicks >= MAX_RESPONSES:
            log.info("Respond limit reached for this run (%d); the rest waits for the next run.", MAX_RESPONSES)
            break
        try:
            status, clicked = await process_listing(page, item, row, list_url)
        except Exception:
            log.exception("Processing failed: %s", item["url"])
            await save_debug(page)
            status, clicked = "failed", False
        clicks += 1 if clicked else 0
        if status:
            attempts = (row["attempts"] if row else 0) + (1 if status == "failed" else 0)
            save_offer(item, status=status, attempts=attempts)
        if status == "skipped_city":
            skipped_city += 1

    if skipped_city:
        await notify(
            f"ℹ️ {skipped_city} listing(s) on the page were outside Delft/Den Haag and were skipped. "
            "If that looks wrong, the filters may not have been applied."
        )
    return True


async def main():
    if not EMAIL or not PASSWORD:
        print("ERROR: set ROOMMATCH_EMAIL and ROOMMATCH_PASSWORD.")
        return 2
    init_db()
    log.info("Mode: %s", "AUTO-RESPOND" if AUTO_RESPOND else "DRY RUN (notify only)")
    log.info("Direct offer only: %s", "yes" if DIRECT_ONLY else "NO (test: all allocation types)")

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=HEADLESS,
            args=["--disable-blink-features=AutomationControlled"],
        )
        context = await browser.new_context(viewport={"width": 1440, "height": 1000}, locale="en-US")
        page = await context.new_page()
        page.set_default_timeout(10000)
        try:
            ok = await run(page)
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
