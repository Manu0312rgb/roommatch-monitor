"""
Roommatch listing monitor
- Opens the supplied filtered Roommatch URL in Chromium.
- Keeps your login session in ./roommatch_profile.
- Checks every 10 minutes.
- Stores every listing URL ever detected in SQLite to avoid duplicate alerts,
  including across program restarts.
- First successful scan is a baseline (no alerts for existing listings).
- Starts monitoring automatically after the listings load; no ENTER key needed.
- Listings that disappear are simply ignored; their history is not deleted.

Run: python roommatch_monitor.py
Stop: Ctrl+C
"""

import asyncio
import hashlib
import logging
import os
import re
import sqlite3
import sys
import time
from pathlib import Path
from urllib.parse import urljoin, urlparse

from playwright.async_api import async_playwright

URL = (
    "https://www.roommatch.nl/en/offerings/to-rent?utm_source=chatgpt.com"
    "#?gesorteerd-op=prijs%2B"
    "&locatie=Delft-Regio%2BHaaglanden%252F%2BLeiden"
    "&locatie=Den%2BHaag-Regio%2BHaaglanden%252F%2BLeiden"
    "&ik-zoek-een=5&ik-zoek-een=3"
    "&passendheid=compleet&toekenning=3"
)
CHECK_EVERY_SECONDS = 10 * 60
DB_PATH = Path("roommatch_seen.sqlite3")
PROFILE_DIR = Path("roommatch_profile")
DEBUG_DIR = Path("debug")
# Optional: set this after inspecting the page if the automatic link detection
# does not find the listing cards. Example: ROOMMATCH_LISTING_SELECTOR="a.listing-card"
LISTING_SELECTOR = os.getenv("ROOMMATCH_LISTING_SELECTOR", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("ROOMMATCH_TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("ROOMMATCH_TELEGRAM_CHAT_ID", "").strip()
# Single-scan mode (used by GitHub Actions): scan once, then exit.
RUN_ONCE = os.getenv("RUN_ONCE", "").strip() == "1" or "--once" in sys.argv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("roommatch_monitor.log", encoding="utf-8")],
)
log = logging.getLogger("roommatch")


def init_db():
    with sqlite3.connect(DB_PATH) as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS listings (
                listing_key TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                url TEXT NOT NULL,
                first_seen TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS metadata (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)


def seen_before(key):
    with sqlite3.connect(DB_PATH) as con:
        return con.execute(
            "SELECT 1 FROM listings WHERE listing_key = ?", (key,)
        ).fetchone() is not None


def save_listing(item):
    with sqlite3.connect(DB_PATH) as con:
        con.execute(
            "INSERT OR IGNORE INTO listings(listing_key, title, url) VALUES (?, ?, ?)",
            (item["key"], item["title"], item["url"]),
        )


def baseline_done():
    with sqlite3.connect(DB_PATH) as con:
        return con.execute(
            "SELECT value FROM metadata WHERE key='baseline_done'"
        ).fetchone() is not None


def set_baseline_done():
    with sqlite3.connect(DB_PATH) as con:
        con.execute(
            "INSERT OR REPLACE INTO metadata(key, value) VALUES ('baseline_done', '1')"
        )


async def notify(message):
    log.info("NEW LISTING:\n%s", message)
    if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
        # Telegram notification without an additional Python dependency.
        import urllib.request
        import urllib.parse
        data = urllib.parse.urlencode({
            "chat_id": TELEGRAM_CHAT_ID,
            "text": message,
            "disable_web_page_preview": "false",
        }).encode()
        request = urllib.request.Request(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            data=data,
        )
        try:
            await asyncio.to_thread(urllib.request.urlopen, request, timeout=20)
        except Exception as exc:
            log.warning("Telegram notification failed: %s", exc)
    else:
        # A simple Windows desktop notification; falls back to the log/console.
        try:
            from plyer import notification
            notification.notify(
                title="New Roommatch listing",
                message=message[:240],
                app_name="Roommatch Monitor",
                timeout=15,
            )
        except Exception:
            print("\n" + "=" * 60 + "\nNEW ROOMMATCH LISTING\n" + message +
                  "\n" + "=" * 60 + "\n", flush=True)


async def extract_listings(page):
    """Extract candidate listing-detail links from the rendered page.

    Avoid building CSS selectors from href values: Roommatch may include quotes
    or other characters in attributes, which can make a generated selector
    invalid. Instead, read the link and nearby card text directly from each
    anchor element in the browser.
    """
    card_text_js = """a => {
        let el = a;
        for (let i = 0; i < 6 && el; i++, el = el.parentElement) {
            const t = (el.innerText || '').replace(/\\s+/g, ' ').trim();
            if (t.length >= 8 && t.length < 1200) return t;
        }
        return '';
    }"""

    if LISTING_SELECTOR:
        anchors = page.locator(LISTING_SELECTOR)
        count = await anchors.count()
        raw = []
        for i in range(count):
            a = anchors.nth(i)
            href = await a.get_attribute("href")
            txt = (await a.inner_text()).strip()
            card_text = await a.evaluate(card_text_js)
            if href:
                raw.append({"href": href, "text": txt, "card_text": card_text})
    else:
        raw = await page.locator("a[href]").evaluate_all("""
            els => els.map(a => {
                let cardText = '';
                let el = a;
                for (let i = 0; i < 6 && el; i++, el = el.parentElement) {
                    const t = (el.innerText || '').replace(/\\s+/g, ' ').trim();
                    if (t.length >= 8 && t.length < 1200) {
                        cardText = t;
                        break;
                    }
                }
                return {
                    href: a.getAttribute('href') || '',
                    text: (a.innerText || a.getAttribute('aria-label') || '').trim(),
                    card_text: cardText
                };
            })
        """)

    found = {}
    host = urlparse(URL).netloc
    for a in raw:
        href = (a.get("href") or "").strip()
        if not href or href.startswith(("mailto:", "tel:", "javascript:")):
            continue
        full_url = urljoin(URL.split("#")[0], href)
        parsed = urlparse(full_url)
        if parsed.netloc and parsed.netloc != host:
            continue

        path = parsed.path.rstrip("/")
        # Actual Roommatch rental detail pages use this route pattern.
        # Exclude malformed/navigation links such as /to-rent/link-target="_self".
        if not re.fullmatch(r"/en/offerings/to-rent/details/[A-Za-z0-9-]+", path):
            continue

        title = re.sub(r"\s+", " ", a.get("text") or "").strip()
        if len(title) < 3:
            title = re.sub(r"\s+", " ", a.get("card_text") or "").strip()
        if not title:
            title = "Roommatch listing"

        canonical = parsed._replace(query="", fragment="").geturl()
        key = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        found[key] = {"key": key, "title": title[:500], "url": canonical}

    return list(found.values())


async def save_debug(page):
    DEBUG_DIR.mkdir(exist_ok=True)
    stamp = time.strftime("%Y%m%d_%H%M%S")
    try:
        await page.screenshot(path=str(DEBUG_DIR / f"page_{stamp}.png"), full_page=True)
        (DEBUG_DIR / f"page_{stamp}.txt").write_text(
            await page.locator("body").inner_text(), encoding="utf-8"
        )
        (DEBUG_DIR / f"page_{stamp}.html").write_text(
            await page.content(), encoding="utf-8"
        )
    except Exception as exc:
        log.warning("Could not save debug snapshot: %s", exc)


async def scan(page, first_scan):
    """Load the page once and process the listings.

    Returns (first_scan, ok); ok is False when no listings could be extracted.
    """
    # Re-navigate every time so the current URL filters are reapplied.
    await page.goto(URL, wait_until="domcontentloaded", timeout=90000)
    try:
        await page.wait_for_load_state("networkidle", timeout=25000)
    except Exception:
        pass
    # Wait for the JS-rendered listing links (CI runners can be slower).
    try:
        await page.wait_for_function(
            """() => Array.from(document.querySelectorAll('a[href]')).some(a => {
                try {
                    const path = new URL(a.href, location.href).pathname;
                    return path.startsWith('/en/offerings/to-rent/details/') && /^[A-Za-z0-9-]+$/.test(path.split('/').pop());
                } catch (_) { return false; }
            })""",
            timeout=30000,
        )
    except Exception:
        pass
    await page.wait_for_timeout(6000)

    log.info("Scanning listings page: %s", page.url)
    items = await extract_listings(page)
    if not items:
        log.warning(
            "No listing links detected on this scan. "
            "Saved page screenshot, text and HTML in ./debug for diagnosis."
        )
        await save_debug(page)
        return first_scan, False

    if first_scan:
        # Save the listings already online as the baseline. They are
        # remembered permanently, so they will not trigger alerts later.
        for item in items:
            save_listing(item)
        set_baseline_done()
        log.info(
            "Initial baseline saved: %d existing listings. No alerts sent. "
            "Previously seen URLs will be remembered across restarts.",
            len(items),
        )
        return False, True

    # The database is a lifetime set of URLs already seen. Entries are never
    # removed when listings disappear, so old URLs never alert again.
    new_items = [item for item in items if not seen_before(item["key"])]
    for item in new_items:
        save_listing(item)
        await notify(f'{item["title"]}\n{item["url"]}')
    log.info(
        "Check complete: %d listings currently visible, %d genuinely new. "
        "Disappeared listings are ignored.",
        len(items), len(new_items),
    )
    return first_scan, True


async def main():
    init_db()

    async with async_playwright() as p:
        # ---- Single-scan mode (GitHub Actions) ---------------------------
        # Roommatch listings are public, so no login/profile is needed here.
        if RUN_ONCE:
            browser = await p.chromium.launch(
                headless=True,
                args=["--disable-blink-features=AutomationControlled"],
            )
            context = await browser.new_context(viewport={"width": 1440, "height": 1000})
            page = await context.new_page()
            ok = False
            try:
                _, ok = await scan(page, not baseline_done())
            except Exception:
                log.exception("Check failed.")
                await save_debug(page)
            await browser.close()
            return 0 if ok else 1

        # ---- Continuous mode (local PC, original behaviour) --------------
        PROFILE_DIR.mkdir(exist_ok=True)
        context = await p.chromium.launch_persistent_context(
            user_data_dir=str(PROFILE_DIR.resolve()),
            headless=True,
            viewport={"width": 1440, "height": 1000},
            args=["--disable-blink-features=AutomationControlled"],
        )
        page = context.pages[0] if context.pages else await context.new_page()

        first_scan = not baseline_done()
        while True:
            try:
                first_scan, _ = await scan(page, first_scan)
            except Exception:
                log.exception("Check failed; will retry in 10 minutes.")
                try:
                    await save_debug(page)
                except Exception:
                    pass

            log.info("Next check in %d minutes.", CHECK_EVERY_SECONDS // 60)
            await asyncio.sleep(CHECK_EVERY_SECONDS)


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()) or 0)
    except KeyboardInterrupt:
        print("\nMonitor stopped.")
