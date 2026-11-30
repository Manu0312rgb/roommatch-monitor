"""
Independent Roommatch / ROOM.nl login test.

Tests login only. It does NOT open matching offers, inspect listings,
click Respond, or access the monitor's SQLite database.

Set ROOMMATCH_EMAIL and ROOMMATCH_PASSWORD as environment variables.
For GitHub Actions, set ROOMMATCH_HEADLESS=1.
"""

import asyncio
import os
import re
import sys

from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError

START_URL = "https://www.roommatch.nl/"
HEADLESS = os.getenv("ROOMMATCH_HEADLESS", "0").strip() == "1"

# Accept the common English, Dutch and French labels.
LOGIN_LABEL = r"^(?:log\s*in|inloggen|se\s+connecter)$"
ROOM_LOGIN_LABEL = r"(?:log\s*in|inloggen).*(?:via|met)\s*ROOM\.nl"
NEXT_LABEL = r"^(?:next|suivant|volgende)$"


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
            print(f"Clicked: {description}")
            return
        except Exception as exc:
            last_error = exc

    raise RuntimeError(
        f"Could not find/click '{description}'. "
        f"Check the visible button text and update its language pattern."
    ) from last_error


async def main():
    email = os.getenv("ROOMMATCH_EMAIL", "").strip()
    password = os.getenv("ROOMMATCH_PASSWORD", "")

    if not email or not password:
        print("ERROR: Set ROOMMATCH_EMAIL and ROOMMATCH_PASSWORD first.")
        return 2

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=HEADLESS,
            args=["--disable-blink-features=AutomationControlled"],
        )
        context = await browser.new_context(
            viewport={"width": 1440, "height": 1000},
            locale="en-US",
        )
        page = await context.new_page()
        page.set_default_timeout(8000)

        try:
            print("Opening Roommatch...")
            await page.goto(START_URL, wait_until="domcontentloaded", timeout=30000)

            print("Opening login...")
            await click_label(page, LOGIN_LABEL, "Log in / Inloggen")

            print("Choosing ROOM.nl login...")
            await click_label(page, ROOM_LOGIN_LABEL, "Log in via ROOM.nl")

            print("Waiting for email field...")
            email_input = page.locator('input[type="email"]').first
            try:
                await email_input.wait_for(state="visible", timeout=8000)
            except PlaywrightTimeoutError:
                email_input = page.locator(
                    'input:not([type="hidden"]):not([type="password"])'
                ).first
                await email_input.wait_for(state="visible", timeout=8000)

            print("Entering email...")
            await email_input.fill(email)
            await click_label(page, NEXT_LABEL, "Next / Suivant / Volgende")

            print("Waiting for password field...")
            password_input = page.locator('input[type="password"]').first
            await password_input.wait_for(state="visible", timeout=15000)

            print("Entering password...")
            await password_input.fill(password)
            await click_label(page, NEXT_LABEL, "Next / Suivant / Volgende")

            print("Waiting for redirect to Roommatch...")
            await page.wait_for_url(
                re.compile(r"^https://(www\.)?roommatch\.nl/"),
                timeout=30000,
            )

            print("SUCCESS: Redirected back to Roommatch.")
            print("Login test complete. No listings were opened or applications submitted.")
            return 0

        except PlaywrightTimeoutError as exc:
            print("LOGIN TEST INCOMPLETE: A page element or redirect timed out.")
            print("Possible causes: slow response, changed page layout, or extra verification.")
            print(f"Current page host: {page.url.split('/')[2] if '://' in page.url else 'unknown'}")
            print(f"Details: {str(exc).splitlines()[0][:250]}")
            return 1
        except Exception as exc:
            print(f"LOGIN TEST FAILED: {type(exc).__name__}: {str(exc)[:400]}")
            print(f"Current page host: {page.url.split('/')[2] if '://' in page.url else 'unknown'}")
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
