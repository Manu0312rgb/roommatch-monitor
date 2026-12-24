import asyncio
import http.cookies
import http.server
import json
import logging
import socketserver
import tempfile
import threading
import time
import unittest
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import roommatch_monitor as rm


class MockRoommatchServer:
    """Thread-safe local HTTP server simulating Roommatch + ROOM.nl OAuth flows."""

    def __init__(self):
        self.lock = threading.Lock()
        self.reset()
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def _cookie_dict(self):
                raw = self.headers.get("Cookie", "")
                c = http.cookies.SimpleCookie()
                c.load(raw)
                return {k: v.value for k, v in c.items()}

            def _is_authed(self):
                with outer.lock:
                    token = self._cookie_dict().get("rm_session")
                    return bool(token and token in outer.valid_sessions)

            def _send_html(self, status, html, extra_headers=None):
                body = html.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                if extra_headers:
                    for k, v in extra_headers.items():
                        self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)

            def _send_redirect(self, location, set_cookie=None):
                self.send_response(302)
                self.send_header("Location", location)
                if set_cookie:
                    self.send_header("Set-Cookie", set_cookie)
                self.end_headers()

            def do_GET(self):
                path = self.path.split("?", 1)[0]
                with outer.lock:
                    outer.requests.append((self.command, self.path, self.headers.get("Host", "")))
                    status_override = outer.path_status_queue.get(path)
                    if status_override:
                        entry = status_override.pop(0)
                        if not status_override:
                            del outer.path_status_queue[path]
                        if isinstance(entry, tuple):
                            code, headers = entry
                        else:
                            code, headers = entry, None
                        self._send_html(code, f"<h1>{code} Error</h1>", extra_headers=headers)
                        return

                if path in ("/portal/uploads/dwelling/pictures/slow.png", "/fonts/slow.woff2"):
                    with outer.lock:
                        outer.asset_hits.append(path)
                    time.sleep(3.0)
                    body = b"fakeasset"
                    try:
                        self.send_response(200)
                        ctype = "image/png" if path.endswith(".png") else "font/woff2"
                        self.send_header("Content-Type", ctype)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    return

                if path == "/api/slow-bg":
                    time.sleep(8.0)
                    try:
                        self._send_html(200, '{"ok": true}')
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    return

                if path == "/":
                    authed = self._is_authed()
                    cookie_banner = ""
                    if outer.show_cookie_banner:
                        cookie_banner = """
                        <div id="cookie-consent-banner" style="position:fixed;inset:0;background:rgba(0,0,0,0.6);z-index:9999;">
                          <button id="accept-cookies" onclick="document.getElementById('cookie-consent-banner').remove()">Accept all</button>
                        </div>
                        """
                    search_trap = ""
                    if outer.show_search_input_on_home:
                        search_trap = '<input id="city-search" type="text" placeholder="Search city">'
                    if authed:
                        header_html = '<a href="/logout">Log out</a>'
                    else:
                        header_html = (
                            '<button style="display:none">Log in</button>'
                            '<button id="login-open" onclick="openLoginModal()">Log in</button>'
                        )
                    room_href = f"http://localhost:{outer.port}/room-sso" if outer.sso_auto_redirect else f"http://localhost:{outer.port}/room-email"
                    html = f"""<!doctype html>
                    <html><body>
                    {cookie_banner}
                    <header>{header_html}</header>
                    {search_trap}
                    <div id="modal-root"></div>
                    <script>
                      function openLoginModal() {{
                        setTimeout(() => {{
                          document.getElementById('modal-root').innerHTML =
                            '<a id="room-login" href="{room_href}">Log in via ROOM.nl</a>';
                        }}, {outer.login_modal_delay_ms});
                      }}
                    </script>
                    </body></html>"""
                    self._send_html(200, html)
                    return

                if path == "/room-email":
                    html = """<!doctype html>
                    <html><body>
                      <h1>ROOM.nl Login</h1>
                      <form action="/room-password" method="GET">
                        <input type="text" name="username" autocomplete="username" placeholder="Email">
                        <button type="submit">Next</button>
                      </form>
                    </body></html>"""
                    self._send_html(200, html)
                    return

                if path == "/room-password":
                    html = f"""<!doctype html>
                    <html><body>
                      <h1>Enter password</h1>
                      <form action="http://127.0.0.1:{outer.port}/callback" method="GET">
                        <input type="hidden" name="code" value="oauth_ok_123">
                        <input type="password" name="password">
                        <button type="submit">Log in</button>
                      </form>
                    </body></html>"""
                    self._send_html(200, html)
                    return

                if path == "/room-sso":
                    self._send_redirect(f"http://127.0.0.1:{outer.port}/callback?code=sso_auto_456")
                    return

                if path == "/callback":
                    with outer.lock:
                        outer.session_seq += 1
                        tok = f"sess_{outer.session_seq}"
                        outer.valid_sessions.add(tok)
                    delay = outer.callback_hydrate_delay_ms
                    html = f"""<!doctype html>
                    <html><body>
                      <header><button id="hdr-login">Log in</button></header>
                      <div id="status">Completing sign in...</div>
                      <script>
                        setTimeout(() => {{
                          history.replaceState(null, '', '/');
                          document.querySelector('header').innerHTML = '<a href="/logout">Log out</a>';
                          document.getElementById('status').innerText = 'Signed in';
                        }}, {delay});
                      </script>
                    </body></html>"""
                    self._send_html(200, html, {"Set-Cookie": f"rm_session={tok}; Path=/"})
                    return

                if path == "/en/offerings/to-rent":
                    authed = self._is_authed()
                    with outer.lock:
                        listings = list(outer.listings)
                        use_shadow = outer.use_shadow_dom
                        empty_text = outer.empty_text
                        strip_filters = outer.strip_filters_on_list
                        list_extra_html = outer.list_extra_html
                        lazy_item = outer.lazy_item_on_scroll
                    header = '<a href="/logout">Log out</a>' if authed else '<button>Log in</button>'
                    cards_js = []
                    for item in listings:
                        slug = item["slug"]
                        title = item["title"]
                        new_tab_attr = ' target="_blank"' if item.get("new_tab") else ""
                        if item.get("duplicate_short_link"):
                            cards_js.append(
                                f'<div class="card"><a href="/en/offerings/to-rent/details/{slug}/"{new_tab_attr}></a>'
                                f'<a href="/en/offerings/to-rent/details/{slug}"{new_tab_attr}>{title}</a></div>'
                            )
                        elif item.get("longer_first_duplicate"):
                            cards_js.append(
                                f'<div class="card"><a href="/en/offerings/to-rent/details/{slug}"{new_tab_attr}>{title}</a>'
                                f'<a href="/en/offerings/to-rent/details/{slug}/"{new_tab_attr}>Go</a></div>'
                            )
                        else:
                            cards_js.append(
                                f'<div class="card"><a href="/en/offerings/to-rent/details/{slug}"{new_tab_attr}>{title}</a></div>'
                            )
                    cards_html = "".join(cards_js)
                    empty_html = f'<div class="empty">{empty_text}</div>' if not listings else ""
                    strip_js = "history.replaceState(null, '', '/en/offerings/to-rent');" if strip_filters else ""
                    lazy_js = ""
                    if lazy_item:
                        lazy_card = (
                            f'<div class="card"><a href="/en/offerings/to-rent/details/{lazy_item["slug"]}">'
                            f'{lazy_item["title"]}</a></div>'
                        )
                        lazy_js = f"""
                        let lazyAdded = false;
                        window.addEventListener('wheel', () => {{
                          if (!lazyAdded) {{
                            lazyAdded = true;
                            const d = document.createElement('div');
                            d.innerHTML = {json.dumps(lazy_card)};
                            app.appendChild(d.firstElementChild);
                          }}
                        }});
                        """
                    html = f"""<!doctype html>
                    <html><body>
                    <header>{header}</header>
                    {list_extra_html}
                    <div id="app"></div>
                    <script>
                      {strip_js}
                      const hash = window.location.hash || '';
                      const hasLoc = hash.includes('locatie=');
                      const hasDirect = hash.includes('toekenning=3');
                      const directRequired = {str(outer.require_direct_in_hash).lower()};
                      const app = document.getElementById('app');
                      if (!hasLoc || (directRequired && !hasDirect)) {{
                        app.innerHTML = '<div class="empty">Missing filters</div>';
                      }} else if ({str(use_shadow).lower()}) {{
                        const host = document.createElement('rm-list');
                        const root = host.attachShadow({{mode: 'open'}});
                        root.innerHTML = `{cards_html or empty_html}`;
                        app.appendChild(host);
                      }} else {{
                        app.innerHTML = `{cards_html or empty_html}`;
                      }}
                      {lazy_js}
                    </script>
                    </body></html>"""
                    self._send_html(200, html)
                    return

                if path.startswith("/en/offerings/to-rent/details/"):
                    slug = path.rsplit("/", 1)[-1]
                    with outer.lock:
                        item = next((x for x in outer.listings if x["slug"] == slug), None)
                        outer.opened_slugs.append(slug)
                    authed = self._is_authed()
                    if not item:
                        self._send_html(404, "<h1>Not found</h1>")
                        return
                    state = item.get("state", "can_respond")
                    if not authed and state != "force_missing_while_logged_in":
                        self._send_html(
                            200,
                            '<header><button>Log in</button></header><div>Please log in to respond</div>',
                        )
                        return

                    slug_js = json.dumps(slug)
                    jump_btn_html = (
                        '<div style="position:sticky;top:0;">'
                        '<button id="jump-btn" onclick="jumpOnly()">'
                        '<span data-testid="icon-wrapper-arrow-down-from-line">'
                        '<svg data-icon-name="arrow-down-from-line"></svg>'
                        '</span>Respond</button></div>'
                    )
                    if state == "already_responded":
                        controls = '<button>Delete response</button>'
                    elif state == "missing_button" or state == "force_missing_while_logged_in":
                        controls = '<p>Closed for responses</p>'
                    elif state == "disabled":
                        controls = '<button disabled>Respond</button>'
                    elif state == "two_step_reageer_section":
                        controls = f"""
                        {jump_btn_html}
                        <div style="height:1400px">Details spacer</div>
                        <div id="reageer-section" data-testid="aanbod-reageer-section">
                          <div data-testid="aanbod-reageer-section-title">Respond</div>
                          <div data-zds-name="ZdsButton" data-testid="add-reactie-button">
                            <div><button id="bottom-respond-btn" onclick="doRespond()">Respond</button></div>
                          </div>
                        </div>
                        <div id="popup-host"></div>
                        <script>
                          function jumpOnly() {{
                            fetch('/api/jump', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }});
                            const sec = document.getElementById('reageer-section');
                            if (sec) sec.scrollIntoView({{behavior: 'smooth'}});
                          }}
                          function doRespond() {{
                            fetch('/api/respond', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }}).then(() => {{
                              document.getElementById('bottom-respond-btn').outerHTML = '<button>Delete response</button>';
                              document.getElementById('popup-host').innerHTML =
                                '<div role="dialog" id="reminder-dialog">Reminder <button onclick="deleteResp()">Delete response</button></div>';
                              window.addEventListener('keydown', (e) => {{
                                if (e.key === 'Escape') {{
                                  const d = document.getElementById('reminder-dialog');
                                  if (d) d.remove();
                                }}
                              }});
                            }});
                          }}
                          function deleteResp() {{
                            document.getElementById('popup-host').innerHTML = '<button>Respond</button>';
                          }}
                        </script>
                        """
                    elif state == "reageer_disabled_bottom":
                        controls = f"""
                        {jump_btn_html}
                        <div id="reageer-section" data-testid="aanbod-reageer-section">
                          <div data-testid="aanbod-reageer-section-title">Respond</div>
                          <div data-zds-name="ZdsButton" data-testid="add-reactie-button">
                            <div><button disabled>Respond</button></div>
                          </div>
                        </div>
                        <script>
                          function jumpOnly() {{
                            fetch('/api/jump', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }});
                          }}
                        </script>
                        """
                    elif state == "reageer_closed_with_heading":
                        controls = f"""
                        {jump_btn_html}
                        <div id="reageer-section" data-testid="aanbod-reageer-section">
                          <div data-testid="aanbod-reageer-section-title">Respond</div>
                          <p>It is no longer possible to respond.</p>
                        </div>
                        <script>
                          function jumpOnly() {{
                            fetch('/api/jump', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }});
                          }}
                        </script>
                        """
                    elif state == "delayed_delete_response":
                        controls = f"""
                        {jump_btn_html}
                        <div id="late-host"></div>
                        <script>
                          function jumpOnly() {{
                            fetch('/api/jump', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }});
                          }}
                          setTimeout(() => {{
                            document.getElementById('late-host').innerHTML =
                              '<div id="reageer-section" data-testid="aanbod-reageer-section">' +
                              '<div data-testid="aanbod-reageer-section-title">Respond</div>' +
                              '<button>Delete response</button></div>';
                          }}, 1200);
                        </script>
                        """
                    elif state == "lazy_mount_reageer_remove_response":
                        controls = f"""
                        {jump_btn_html}
                        <div id="lazy-host"></div>
                        <script>
                          function jumpOnly() {{
                            fetch('/api/jump', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }});
                            setTimeout(() => {{
                              document.getElementById('lazy-host').innerHTML =
                                '<div id="reageer-section" data-testid="aanbod-reageer-section">' +
                                '<div data-testid="aanbod-reageer-section-title">Respond</div>' +
                                '<div data-zds-name="ZdsButton" data-testid="add-reactie-button">' +
                                '<div><button id="lazy-bottom-btn" onclick="doRespond()">Respond</button></div></div></div>';
                            }}, 150);
                          }}
                          function doRespond() {{
                            fetch('/api/respond', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }}).then(() => {{
                              document.getElementById('lazy-bottom-btn').outerHTML = '<button>Remove response</button>';
                            }});
                          }}
                        </script>
                        """
                    elif state == "plain_two_buttons_present":
                        controls = f"""
                        <button id="plain-top" onclick="jumpOnly()">Respond</button>
                        <button id="plain-bottom" onclick="doRespond()">Respond</button>
                        <script>
                          function jumpOnly() {{
                            fetch('/api/jump', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }});
                          }}
                          function doRespond() {{
                            fetch('/api/respond', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }}).then(() => {{
                              document.getElementById('plain-bottom').outerHTML = '<button>Delete response</button>';
                            }});
                          }}
                        </script>
                        """
                    elif state == "plain_two_step_reveal":
                        controls = f"""
                        <button id="step1" onclick="showStep2()">Respond</button>
                        <div id="step2-host"></div>
                        <script>
                          function showStep2() {{
                            document.getElementById('step2-host').innerHTML =
                              '<button id="step2" onclick="doRespond()">Respond</button>';
                          }}
                          function doRespond() {{
                            fetch('/api/respond', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }}).then(() => {{
                              document.getElementById('step2').outerHTML = '<button>Reactie verwijderen</button>';
                            }});
                          }}
                        </script>
                        """
                    elif state == "plain_two_step_url_change":
                        controls = f"""
                        <div id="step-host"><button id="step1-url" onclick="goStep2()">Respond</button></div>
                        <script>
                          function goStep2() {{
                            history.pushState(null, '', window.location.pathname + '#confirm');
                            document.getElementById('step-host').innerHTML =
                              '<button id="step2-url" onclick="doRespond()">Respond</button>';
                          }}
                          function doRespond() {{
                            fetch('/api/respond', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }}).then(() => {{
                              document.getElementById('step-host').innerHTML = '<button>Remove response</button>';
                            }});
                          }}
                        </script>
                        """
                    elif state == "slow_background_fetch":
                        controls = f"""
                        <div id="reageer-section" data-testid="aanbod-reageer-section">
                          <div data-testid="aanbod-reageer-section-title">Respond</div>
                          <div data-zds-name="ZdsButton" data-testid="add-reactie-button">
                            <div><button id="slow-bg-respond-btn" onclick="doRespond()">Respond</button></div>
                          </div>
                        </div>
                        <script>
                          fetch('/api/slow-bg').catch(() => {{}});
                          function doRespond() {{
                            fetch('/api/respond', {{
                              method: 'POST',
                              headers: {{'Content-Type': 'application/json'}},
                              body: JSON.stringify({{slug: {slug_js}}})
                            }}).then(() => {{
                              document.getElementById('slow-bg-respond-btn').outerHTML = '<button>Delete response</button>';
                            }});
                          }}
                        </script>
                        """
                    else:
                        controls = """
                        <div class="modal" style="display:none"><button>Close</button></div>
                        <button id="respond-btn" onclick="doRespond()">Respond</button>
                        <div id="popup-host"></div>
                        <script>
                          function doRespond() {
                            fetch('/api/respond', {
                              method: 'POST',
                              headers: {'Content-Type': 'application/json'},
                              body: JSON.stringify({slug: %r})
                            }).then(() => {
                              document.getElementById('respond-btn').outerHTML = '<button>Delete response</button>';
                              document.getElementById('popup-host').innerHTML =
                                '<div role="dialog" id="reminder-dialog">Reminder <button onclick="deleteResp()">Delete response</button></div>';
                              window.addEventListener('keydown', (e) => {
                                if (e.key === 'Escape') {
                                  const d = document.getElementById('reminder-dialog');
                                  if (d) d.remove();
                                }
                              });
                            });
                          }
                          function deleteResp() {
                            document.getElementById('popup-host').innerHTML = '<button>Respond</button>';
                          }
                        </script>
                        """ % slug
                    extra_html = item.get("extra_html", "")
                    self._send_html(
                        200,
                        f'<!doctype html><html><body><header><a href="/logout">Log out</a></header>{extra_html}<h1>{item["title"]}</h1>{controls}</body></html>',
                    )
                    return

                self._send_html(404, "<h1>Not found</h1>")

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0") or "0")
                raw = self.rfile.read(length).decode("utf-8") if length else "{}"
                if self.path == "/api/respond":
                    with outer.lock:
                        outer.respond_posts.append(raw)
                    self._send_html(200, '{"ok": true}')
                    return
                if self.path == "/api/jump":
                    with outer.lock:
                        outer.jump_clicks.append(raw)
                    self._send_html(200, '{"ok": true}')
                    return
                self._send_html(404, '{"ok": false}')

        class ThreadingTCPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True

        self.httpd = ThreadingTCPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def reset(self):
        with self.lock:
            self.requests = []
            self.opened_slugs = []
            self.respond_posts = []
            self.jump_clicks = []
            self.valid_sessions = set()
            self.session_seq = 0
            self.path_status_queue = {}
            self.listings = []
            self.use_shadow_dom = False
            self.show_cookie_banner = False
            self.show_search_input_on_home = False
            self.sso_auto_redirect = False
            self.login_modal_delay_ms = 50
            self.callback_hydrate_delay_ms = 50
            self.require_direct_in_hash = True
            self.strip_filters_on_list = False
            self.empty_text = "0 results"
            self.asset_hits = []
            self.list_extra_html = ""
            self.lazy_item_on_scroll = None

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class RoommatchMonitorIntegrationTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = MockRoommatchServer()

    @classmethod
    def tearDownClass(cls):
        cls.server.close()

    def setUp(self):
        self.server.reset()
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        base_url = f"http://127.0.0.1:{self.server.port}"
        list_url = (
            f"{base_url}/en/offerings/to-rent#?gesorteerd-op=prijs%2B"
            "&locatie=Delft-Regio%2BHaaglanden%252F%2BLeiden&toekenning=3"
        )
        self.patches = [
            mock.patch.object(rm, "START_URL", f"{base_url}/"),
            mock.patch.object(rm, "BASE_LIST_URL", f"{base_url}/en/offerings/to-rent"),
            mock.patch.object(rm, "LIST_URL", list_url),
            mock.patch.object(rm, "DB_PATH", self.tmp_path / "test_seen.sqlite3"),
            mock.patch.object(rm, "DEBUG_DIR", self.tmp_path / "debug"),
            mock.patch.object(rm, "EMAIL", "test@example.com"),
            mock.patch.object(rm, "PASSWORD", "super-secret-pw"),
            mock.patch.object(rm, "DIRECT_ONLY", True),
            mock.patch.object(rm, "AUTO_RESPOND", True),
            mock.patch.object(rm, "HEADLESS", True),
            mock.patch.object(rm, "LOOP_MINUTES", 0.0),
            mock.patch.object(rm, "POLL_SECONDS", 1),
            mock.patch.object(rm, "POLL_JITTER_SECONDS", 0.0),
            mock.patch.object(rm, "OFFPEAK_POLL_SECONDS", 0),
            mock.patch.object(rm, "MIN_PAUSE_SECONDS", 0.5),
            mock.patch.object(rm, "SCAN_MARGIN_SECONDS", 0.0),
            mock.patch.object(rm, "MAX_CONSECUTIVE_FAILURES", 5),
            mock.patch.object(rm, "USE_SESSION", False),
            mock.patch.object(rm, "TELEGRAM_BOT_TOKEN", ""),
            mock.patch.object(rm, "TELEGRAM_CHAT_ID", ""),
            mock.patch.object(rm, "_notified_this_process", set()),
        ]
        for p in self.patches:
            p.start()
        rm.init_db()

    def tearDown(self):
        for p in reversed(self.patches):
            p.stop()
        self.tmp.cleanup()

    async def test_login_cookie_banner_hidden_button_oauth_callback_and_shadow_listings(self):
        self.server.show_cookie_banner = True
        self.server.login_modal_delay_ms = 250
        self.server.callback_hydrate_delay_ms = 500
        self.server.use_shadow_dom = True
        self.server.listings = [
            {
                "slug": "1001-studio-delft",
                "title": "Studio Delft €790",
                "duplicate_short_link": True,
                "state": "can_respond",
            },
            {
                "slug": "1002-room-haag",
                "title": "Room Den Haag €650",
                "longer_first_duplicate": True,
                "state": "already_responded",
            },
        ]

        events = []

        async def fake_notify(msg):
            if "New matching listing" in msg:
                await asyncio.sleep(0.6)
                events.append(("notified_new", msg))
            elif "Responded:" in msg:
                events.append(("notified_responded", msg))
            return True

        with mock.patch.object(rm, "notify", side_effect=fake_notify):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()

        self.assertTrue(ok)
        self.assertEqual(len(self.server.respond_posts), 1)
        self.assertIn("1001-studio-delft", self.server.respond_posts[0])
        self.assertEqual([e[0] for e in events], ["notified_new", "notified_responded"])

        url1 = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details/1001-studio-delft"
        url2 = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details/1002-room-haag"
        key1 = rm.hashlib.sha256(url1.encode()).hexdigest()
        key2 = rm.hashlib.sha256(url2.encode()).hexdigest()
        self.assertEqual(rm.get_offer(key1)["status"], "responded")
        self.assertEqual(rm.get_offer(key1)["notified"], 1)
        self.assertEqual(rm.get_offer(key2)["status"], "already_responded")
        self.assertTrue(rm.has_done_slug("1001-studio-delft"))

        # Second scan skips already-responded items even if title/path variants appear.
        self.server.respond_posts.clear()
        with mock.patch.object(rm, "notify", side_effect=fake_notify):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()
        self.assertTrue(ok)
        self.assertEqual(self.server.respond_posts, [])

    async def test_respond_clicked_before_slow_notify(self):
        self.server.listings = [
            {"slug": "2001-fast-offer", "title": "Fast Offer", "state": "can_respond"}
        ]
        order = []

        async def slow_notify(msg):
            if "New matching listing" in msg:
                await asyncio.sleep(0.5)
                order.append(("notify_new", len(self.server.respond_posts)))
            elif "Responded:" in msg:
                order.append(("notify_done", len(self.server.respond_posts)))
            return True

        with mock.patch.object(rm, "notify", side_effect=slow_notify):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    await rm.run(browser)
                finally:
                    await browser.close()

        # When notify_new ran, POST /api/respond had ALREADY completed!
        self.assertEqual(order[0][0], "notify_new")
        self.assertEqual(order[0][1], 1)
        self.assertEqual(order[1], ("notify_done", 1))

    async def test_sso_auto_redirect_ignores_roommatch_search_input(self):
        self.server.sso_auto_redirect = True
        self.server.show_search_input_on_home = True
        self.server.listings = []

        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                ok = await rm.run(browser)
            finally:
                await browser.close()

        self.assertTrue(ok)
        paths = [p for _, p, _ in self.server.requests]
        self.assertIn("/room-sso", paths)
        self.assertNotIn("/room-email", paths)

    async def test_empty_list_fast_scan_timing(self):
        self.server.use_shadow_dom = True
        self.server.listings = []
        started = rm.time.monotonic()
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                ok = await rm.run(browser)
            finally:
                await browser.close()
        elapsed = rm.time.monotonic() - started
        self.assertTrue(ok)
        self.assertLess(elapsed, 12.0)

    async def test_loop_http_502_recovery_without_already_logged_in_crash(self):
        # Cycle 1 succeeds, cycle 2 returns HTTP 502, cycle 3 recovers.
        self.server.listings = []
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                with (
                    mock.patch.object(rm, "LOOP_MINUTES", 0.28),
                    mock.patch.object(rm, "POLL_SECONDS", 0.2),
                    mock.patch.object(rm, "SCAN_MARGIN_SECONDS", 0.1),
                ):
                    orig_scan = rm.scan_once
                    calls = {"n": 0}

                    async def wrapped_scan(page, context, **kwargs):
                        calls["n"] += 1
                        if calls["n"] == 2:
                            with self.server.lock:
                                self.server.path_status_queue["/en/offerings/to-rent"] = [502]
                        return await orig_scan(page, context, **kwargs)

                    with mock.patch.object(rm, "scan_once", side_effect=wrapped_scan):
                        ok = await rm.run(browser)
            finally:
                await browser.close()

        self.assertTrue(ok)
        self.assertGreaterEqual(calls["n"], 3)
        # Ensure we didn't visit /room-email a second time due to the 502!
        email_reqs = [r for r in self.server.requests if r[1].startswith("/room-email")]
        self.assertEqual(len(email_reqs), 1)

    async def test_session_expiry_mid_loop_triggers_clean_relogin(self):
        self.server.listings = []
        orig_scan = rm.scan_once
        calls = {"n": 0}

        async def expire_and_add(page, context, **kwargs):
            calls["n"] += 1
            if calls["n"] == 2 and not kwargs.get("fresh_login"):
                with self.server.lock:
                    self.server.valid_sessions.clear()
                    self.server.listings = [
                        {"slug": "3001-after-relogin", "title": "After Relogin", "state": "can_respond"}
                    ]
            return await orig_scan(page, context, **kwargs)

        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                with (
                    mock.patch.object(rm, "LOOP_MINUTES", 0.25),
                    mock.patch.object(rm, "POLL_SECONDS", 0.2),
                    mock.patch.object(rm, "SCAN_MARGIN_SECONDS", 0.1),
                    mock.patch.object(rm, "scan_once", side_effect=expire_and_add),
                ):
                    ok = await rm.run(browser)
            finally:
                await browser.close()

        self.assertTrue(ok)
        email_reqs = [r for r in self.server.requests if r[1].startswith("/room-email")]
        self.assertEqual(len(email_reqs), 2)
        self.assertEqual(len(self.server.respond_posts), 1)
        self.assertIn("3001-after-relogin", self.server.respond_posts[0])

    async def test_disabled_missing_logged_out_and_prefix_collision_edge_cases(self):
        # Test exact suffix matching against prefix slug collision (10-room-10 before 10-room-1),
        # disabled button, missing button while logged in, and logged-out detail page.
        self.server.listings = [
            {"slug": "10-room-10", "title": "Room 10", "state": "already_responded"},
            {"slug": "10-room-1", "title": "Room 1", "state": "can_respond"},
            {"slug": "disabled-offer", "title": "Disabled Offer", "state": "disabled"},
            {"slug": "closed-offer", "title": "Closed Offer", "state": "force_missing_while_logged_in"},
        ]

        notifications = []

        async def rec_notify(msg):
            notifications.append(msg)
            return True

        with mock.patch.object(rm, "notify", side_effect=rec_notify):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()

        self.assertTrue(ok)
        # Room 1 (exact slug) must be opened and responded to, not confused with 10-room-10.
        self.assertEqual(len(self.server.respond_posts), 1)
        self.assertIn("10-room-1", self.server.respond_posts[0])
        self.assertIn("10-room-1", self.server.opened_slugs)

        base_detail = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details"
        dis_key = rm.hashlib.sha256(f"{base_detail}/disabled-offer".encode()).hexdigest()
        cls_key = rm.hashlib.sha256(f"{base_detail}/closed-offer".encode()).hexdigest()
        self.assertEqual(rm.get_offer(dis_key)["status"], "failed")
        self.assertEqual(rm.get_offer(dis_key)["attempts"], 1)
        self.assertEqual(rm.get_offer(cls_key)["status"], "failed")
        self.assertEqual(rm.get_offer(cls_key)["attempts"], 1)
        # Only initial login happened; missing Respond while logged in must NOT force re-login.
        email_reqs = [r for r in self.server.requests if r[1].startswith("/room-email")]
        self.assertEqual(len(email_reqs), 1)

    async def test_logged_out_on_detail_page_triggers_relogin_without_marking_failed(self):
        self.server.listings = [
            {"slug": "4001-reauth-offer", "title": "Reauth Offer", "state": "can_respond"}
        ]
        orig_open = rm.open_from_list

        async def open_after_cookie_loss(page, item, list_url):
            # Simulate session expiring between list load and opening detail page.
            with self.server.lock:
                self.server.valid_sessions.clear()
            return await orig_open(page, item, list_url)

        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                # Only expire on first attempt so recovery succeeds.
                called = {"done": False}

                async def once_expire(page, item, list_url):
                    if not called["done"]:
                        called["done"] = True
                        return await open_after_cookie_loss(page, item, list_url)
                    return await orig_open(page, item, list_url)

                with mock.patch.object(rm, "open_from_list", side_effect=once_expire):
                    ok = await rm.run(browser)
            finally:
                await browser.close()

        self.assertTrue(ok)
        self.assertEqual(len(self.server.respond_posts), 1)
        url = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details/4001-reauth-offer"
        key = rm.hashlib.sha256(url.encode()).hexdigest()
        self.assertEqual(rm.get_offer(key)["status"], "responded")
        self.assertEqual(rm.get_offer(key)["attempts"], 0)

    async def test_filter_loss_guard_refuses_unfiltered_scan(self):
        self.server.strip_filters_on_list = True
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                with mock.patch.object(rm, "alert_once", new=mock.AsyncMock()):
                    with self.assertRaises(RuntimeError) as ctx:
                        await rm.run(browser)
            finally:
                await browser.close()
        self.assertIn("Filters not active", str(ctx.exception))

    async def test_save_debug_resilient_when_screenshot_fails(self):
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                ctx = await rm.create_context(browser)
                page = await rm.create_page(ctx)
                await page.set_content("<html><title>ErrPage</title><body>Broken page body</body></html>")
                with mock.patch.object(page, "screenshot", side_effect=RuntimeError("screenshot timeout")):
                    await rm.save_debug(page, reason="unit_test_reason")
                await rm._safe_close_context(ctx)
            finally:
                await browser.close()

        meta_files = list(rm.DEBUG_DIR.glob("*.meta.txt"))
        txt_files = list(rm.DEBUG_DIR.glob("*.txt"))
        html_files = list(rm.DEBUG_DIR.glob("*.html"))
        self.assertTrue(meta_files)
        self.assertGreaterEqual(len(txt_files), 2)  # .meta.txt and .txt
        self.assertTrue(html_files)
        self.assertIn("unit_test_reason", meta_files[0].read_text(encoding="utf-8"))
        self.assertIn("Broken page body", [f for f in txt_files if not f.name.endswith(".meta.txt")][0].read_text(encoding="utf-8"))

    async def test_telegram_redaction_and_alert_once_cooldown(self):
        token = "123456:SECRET_TOKEN_ABC"
        with (
            mock.patch.object(rm, "TELEGRAM_BOT_TOKEN", token),
            mock.patch.object(rm, "TELEGRAM_CHAT_ID", "99999"),
            mock.patch.object(
                rm,
                "_send_telegram_sync",
                side_effect=urllib.error.URLError(f"failed calling https://api.telegram.org/bot{token}/sendMessage"),
            ),
            self.assertLogs(rm.log, level=logging.WARNING) as cm,
        ):
            await rm.alert_once("Something broke")

        joined = "\n".join(cm.output)
        self.assertNotIn(token, joined)
        self.assertIn("***", joined)
        self.assertIsNone(rm.get_meta("last_alert"))

        # Now succeed -> last_alert gets stored.
        with (
            mock.patch.object(rm, "TELEGRAM_BOT_TOKEN", token),
            mock.patch.object(rm, "TELEGRAM_CHAT_ID", "99999"),
            mock.patch.object(rm, "_send_telegram_sync", return_value=None) as send_mock,
        ):
            await rm.alert_once("Something broke again")
            await rm.alert_once("Suppressed during cooldown")
            self.assertEqual(send_mock.call_count, 1)
        self.assertIsNotNone(rm.get_meta("last_alert"))

    async def test_cli_login_only_mode_does_not_touch_db(self):
        db_file = self.tmp_path / "should_not_exist.sqlite3"
        with mock.patch.object(rm, "DB_PATH", db_file):
            rc = await rm.main(["--login-only"])
        self.assertEqual(rc, 0)
        self.assertFalse(db_file.exists())

    async def test_reageer_section_add_reactie_button_clicks_directly_before_slow_notify(self):
        self.server.listings = [
            {
                "slug": "5001-reageer-direct",
                "title": "Reageer Direct €780",
                "state": "two_step_reageer_section",
            }
        ]
        order = []

        async def slow_notify(msg):
            if "New matching listing" in msg:
                await asyncio.sleep(0.5)
                order.append(("notify_new", len(self.server.respond_posts)))
            elif "Responded:" in msg:
                order.append(("notify_done", len(self.server.respond_posts)))
            return True

        with mock.patch.object(rm, "notify", side_effect=slow_notify):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()

        self.assertTrue(ok)
        self.assertEqual(self.server.jump_clicks, [])
        self.assertEqual(order[0], ("notify_new", 1))
        self.assertEqual(order[1], ("notify_done", 1))
        self.assertEqual(len(self.server.respond_posts), 1)
        self.assertIn("5001-reageer-direct", self.server.respond_posts[0])

        url = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details/5001-reageer-direct"
        key = rm.hashlib.sha256(url.encode()).hexdigest()
        self.assertEqual(rm.get_offer(key)["status"], "responded")

    async def test_reageer_section_disabled_closed_heading_and_delayed_delete_response(self):
        self.server.listings = [
            {
                "slug": "5002-reageer-disabled",
                "title": "Disabled Bottom",
                "state": "reageer_disabled_bottom",
            },
            {
                "slug": "5003-reageer-closed",
                "title": "Closed Heading",
                "state": "reageer_closed_with_heading",
            },
            {
                "slug": "5004-delayed-delete",
                "title": "Delayed Delete",
                "state": "delayed_delete_response",
            },
        ]

        with mock.patch.object(rm, "notify", new=mock.AsyncMock(return_value=True)):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()

        self.assertTrue(ok)
        self.assertEqual(self.server.respond_posts, [])
        self.assertEqual(self.server.jump_clicks, [])

        base_detail = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details"
        dis_key = rm.hashlib.sha256(f"{base_detail}/5002-reageer-disabled".encode()).hexdigest()
        cls_key = rm.hashlib.sha256(f"{base_detail}/5003-reageer-closed".encode()).hexdigest()
        del_key = rm.hashlib.sha256(f"{base_detail}/5004-delayed-delete".encode()).hexdigest()
        self.assertEqual(rm.get_offer(dis_key)["status"], "failed")
        self.assertEqual(rm.get_offer(dis_key)["attempts"], 1)
        self.assertEqual(rm.get_offer(cls_key)["status"], "failed")
        self.assertEqual(rm.get_offer(cls_key)["attempts"], 1)
        self.assertEqual(rm.get_offer(del_key)["status"], "already_responded")
        self.assertEqual(rm.get_offer(del_key)["attempts"], 0)

        meta_texts = [p.read_text(encoding="utf-8") for p in rm.DEBUG_DIR.glob("*.meta.txt")]
        self.assertTrue(any("reason=respond_disabled" in txt and "5002-reageer-disabled" in txt for txt in meta_texts))
        self.assertTrue(any("reason=no_respond_button" in txt and "5003-reageer-closed" in txt for txt in meta_texts))

    async def test_lazy_mounted_reageer_section_and_plain_two_button_fallbacks(self):
        self.server.listings = [
            {
                "slug": "5005-lazy-remove",
                "title": "Lazy Remove",
                "state": "lazy_mount_reageer_remove_response",
            },
            {
                "slug": "5006-plain-two",
                "title": "Plain Two",
                "state": "plain_two_buttons_present",
            },
            {
                "slug": "5007-plain-reveal",
                "title": "Plain Reveal",
                "state": "plain_two_step_reveal",
            },
            {
                "slug": "5008-plain-url",
                "title": "Plain URL",
                "state": "plain_two_step_url_change",
            },
        ]

        with mock.patch.object(rm, "notify", new=mock.AsyncMock(return_value=True)):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()

        self.assertTrue(ok)
        self.assertEqual(len(self.server.respond_posts), 4)
        joined_posts = "\n".join(self.server.respond_posts)
        base_detail = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details"
        for slug in (
            "5005-lazy-remove",
            "5006-plain-two",
            "5007-plain-reveal",
            "5008-plain-url",
        ):
            self.assertIn(slug, joined_posts)
            key = rm.hashlib.sha256(f"{base_detail}/{slug}".encode()).hexdigest()
            self.assertEqual(rm.get_offer(key)["status"], "responded")

        joined_jumps = "\n".join(self.server.jump_clicks)
        self.assertIn("5005-lazy-remove", joined_jumps)
        self.assertNotIn("5006-plain-two", joined_jumps)

    async def test_poll_interval_jitter_bounds_and_zero_jitter(self):
        with (
            mock.patch.object(rm, "POLL_SECONDS", 9),
            mock.patch.object(rm, "POLL_JITTER_SECONDS", 0.0),
            mock.patch.object(rm, "OFFPEAK_POLL_SECONDS", 0),
        ):
            self.assertEqual(rm._next_poll_interval(), 9.0)

        with (
            mock.patch.object(rm, "POLL_SECONDS", 9),
            mock.patch.object(rm, "POLL_JITTER_SECONDS", 1.5),
            mock.patch.object(rm, "OFFPEAK_POLL_SECONDS", 0),
        ):
            with mock.patch.object(rm.random, "uniform", return_value=-1.5) as uni_mock:
                self.assertEqual(rm._next_poll_interval(), 7.5)
                uni_mock.assert_called_once_with(-1.5, 1.5)

            with mock.patch.object(rm.random, "uniform", return_value=1.5):
                self.assertEqual(rm._next_poll_interval(), 10.5)

            samples = [rm._next_poll_interval() for _ in range(100)]
            self.assertTrue(all(7.5 <= val <= 10.5 for val in samples))
            self.assertGreater(len(set(samples)), 1)

        # Peak/off-peak schedule in Europe/Amsterdam across winter (CET) and summer (CEST).
        with (
            mock.patch.object(rm, "POLL_SECONDS", 9),
            mock.patch.object(rm, "POLL_JITTER_SECONDS", 1.5),
            mock.patch.object(rm, "OFFPEAK_POLL_SECONDS", 40),
            mock.patch.object(rm, "OFFPEAK_JITTER_SECONDS", 5.0),
            mock.patch.object(rm, "PEAK_TZ", "Europe/Amsterdam"),
            mock.patch.object(rm, "PEAK_START_HOUR", 8),
            mock.patch.object(rm, "PEAK_END_HOUR", 18),
            mock.patch.object(rm, "PEAK_WEEKDAYS_ONLY", True),
        ):
            tue_peak_cet = datetime(2026, 12, 22, 9, 0, tzinfo=timezone.utc)    # Tue 10:00 CET
            tue_peak_cest = datetime(2026, 7, 14, 8, 0, tzinfo=timezone.utc)    # Tue 10:00 CEST
            tue_night_cet = datetime(2026, 12, 22, 2, 0, tzinfo=timezone.utc)   # Tue 03:00 CET
            tue_after_cet = datetime(2026, 12, 22, 17, 0, tzinfo=timezone.utc)  # Tue 18:00 CET
            sat_noon_cet = datetime(2026, 12, 26, 11, 0, tzinfo=timezone.utc)   # Sat 12:00 CET

            self.assertTrue(rm._is_peak_window(tue_peak_cet))
            self.assertTrue(rm._is_peak_window(tue_peak_cest))
            self.assertFalse(rm._is_peak_window(tue_night_cet))
            self.assertFalse(rm._is_peak_window(tue_after_cet))
            self.assertFalse(rm._is_peak_window(sat_noon_cet))

            with mock.patch.object(rm.random, "uniform", return_value=0.0):
                self.assertEqual(rm._next_poll_interval(tue_peak_cet), 9.0)
                self.assertEqual(rm._next_poll_interval(tue_night_cet), 40.0)
                self.assertEqual(rm._next_poll_interval(sat_noon_cet), 40.0)

            offpeak_samples = [rm._next_poll_interval(tue_night_cet) for _ in range(50)]
            self.assertTrue(all(35.0 <= val <= 45.0 for val in offpeak_samples))

    async def test_refresh_only_scan_is_fast_and_still_detects_cookie_banner_and_logout(self):
        self.server.listings = []
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                ctx = await rm.create_context(browser)
                page = await rm.create_page(ctx)
                try:
                    # Initial login & list open.
                    res = await rm.scan_once(page, ctx, fresh_login=True, refresh_only=False)
                    self.assertEqual(res, "ok")

                    # Settled refresh-only scan should avoid fixed multi-second waits (< 2.0s).
                    started = rm.time.monotonic()
                    res = await rm.scan_once(page, ctx, fresh_login=False, refresh_only=True)
                    elapsed = rm.time.monotonic() - started
                    self.assertEqual(res, "ok")
                    self.assertLess(elapsed, 2.0)

                    # Cookie banner appearing during a refresh-only scan is still dismissed.
                    await page.add_init_script(
                        """
                        if (window.sessionStorage.getItem('injectCookieBanner') === '1') {
                            window.sessionStorage.removeItem('injectCookieBanner');
                            window.addEventListener('DOMContentLoaded', () => {
                                const div = document.createElement('div');
                                div.id = 'cookie-consent-banner';
                                div.innerHTML = '<button id="accept-cookies" onclick="this.parentElement.remove()">Accept all</button>';
                                document.body.appendChild(div);
                            });
                        }
                        """
                    )
                    await page.evaluate("window.sessionStorage.setItem('injectCookieBanner', '1')")
                    res = await rm.scan_once(page, ctx, fresh_login=False, refresh_only=True)
                    self.assertEqual(res, "ok")
                    self.assertEqual(await page.locator("#cookie-consent-banner").count(), 0)

                    # Session expiry during refresh-only scan still triggers relogin.
                    with self.server.lock:
                        self.server.valid_sessions.clear()
                    res = await rm.scan_once(page, ctx, fresh_login=False, refresh_only=True)
                    self.assertEqual(res, "relogin")

                    # Direct is_logged_out behavior across states.
                    await page.set_content("<header><a href='/logout'>Log out</a></header>")
                    t0 = rm.time.monotonic()
                    self.assertFalse(await rm.is_logged_out(page, timeout=2500))
                    self.assertLess(rm.time.monotonic() - t0, 1.0)

                    await page.set_content("<header><button>Log in</button></header>")
                    self.assertTrue(await rm.is_logged_out(page, timeout=2500))

                    await page.set_content("<header><span>Loading...</span></header>")
                    self.assertFalse(await rm.is_logged_out(page, timeout=200))
                finally:
                    await rm._safe_close_context(ctx)
            finally:
                await browser.close()

    async def test_asset_blocking_skips_images_fonts_and_trackers(self):
        self.assertTrue(rm._should_block_request("image", "https://www.roommatch.nl/portal/photo.jpg"))
        self.assertTrue(rm._should_block_request("font", "https://www.roommatch.nl/assets/font.woff2"))
        self.assertTrue(rm._should_block_request("media", "https://www.roommatch.nl/video.mp4"))
        self.assertTrue(rm._should_block_request("script", "https://www.googletagmanager.com/gtm.js"))
        self.assertTrue(rm._should_block_request("xhr", "https://google-analytics.com/collect"))
        self.assertTrue(rm._should_block_request("script", "https://maps.googleapis.com/maps/api/js"))
        self.assertFalse(rm._should_block_request("document", "https://www.roommatch.nl/en/offerings/to-rent"))
        self.assertFalse(rm._should_block_request("script", "https://www.roommatch.nl/app.js"))
        self.assertFalse(rm._should_block_request("fetch", "https://www.roommatch.nl/api/listings"))
        self.assertFalse(rm._should_block_request("script", "https://challenges.cloudflare.com/turnstile/v0/api.js"))

        slow_assets_html = (
            '<img src="/portal/uploads/dwelling/pictures/slow.png" alt="slow">'
            '<style>@font-face{font-family:SlowFont;src:url("/fonts/slow.woff2") format("woff2");}'
            'body{font-family:SlowFont,sans-serif;}</style>'
        )
        self.server.list_extra_html = slow_assets_html
        self.server.listings = [
            {
                "slug": "6001-blocked-assets",
                "title": "Blocked Assets Offer",
                "state": "two_step_reageer_section",
                "extra_html": slow_assets_html,
            }
        ]

        started = rm.time.monotonic()
        with mock.patch.object(rm, "BLOCK_ASSETS", True):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()
        elapsed = rm.time.monotonic() - started

        self.assertTrue(ok)
        self.assertEqual(self.server.asset_hits, [])
        self.assertEqual(len(self.server.respond_posts), 1)
        self.assertIn("6001-blocked-assets", self.server.respond_posts[0])
        self.assertLess(elapsed, 10.0)

    async def test_detail_page_does_not_wait_for_networkidle(self):
        self.server.listings = []
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                ctx = await rm.create_context(browser)
                page = await rm.create_page(ctx)
                try:
                    res = await rm.scan_once(page, ctx, fresh_login=True, refresh_only=False)
                    self.assertEqual(res, "ok")

                    with self.server.lock:
                        self.server.listings = [
                            {
                                "slug": "6002-slow-bg",
                                "title": "Slow Background XHR",
                                "state": "slow_background_fetch",
                            }
                        ]

                    started = rm.time.monotonic()
                    res = await rm.scan_once(page, ctx, fresh_login=False, refresh_only=True)
                    elapsed = rm.time.monotonic() - started
                finally:
                    await rm._safe_close_context(ctx)
            finally:
                await browser.close()

        self.assertEqual(res, "ok")
        self.assertEqual(len(self.server.respond_posts), 1)
        self.assertIn("6002-slow-bg", self.server.respond_posts[0])
        # /api/slow-bg takes 8s; proving we never stalled on networkidle.
        self.assertLess(elapsed, 4.0)

    async def test_multi_listing_go_back_and_ordered_telegram(self):
        self.server.listings = [
            {
                "slug": "7001-multi-one",
                "title": "Multi One",
                "state": "two_step_reageer_section",
            },
            {
                "slug": "7002-multi-two",
                "title": "Multi Two",
                "state": "two_step_reageer_section",
            },
        ]
        events = []

        async def slow_notify(msg):
            if "New matching listing" in msg:
                await asyncio.sleep(0.35)
                events.append(("new", msg))
            elif "Responded:" in msg:
                events.append(("done", msg))
            return True

        orig_open_list = rm.open_list
        with (
            mock.patch.object(rm, "notify", side_effect=slow_notify),
            mock.patch.object(rm, "open_list", wraps=orig_open_list) as open_list_spy,
        ):
            async with rm.async_playwright() as pw:
                browser = await rm.launch_browser(pw)
                try:
                    ok = await rm.run(browser)
                finally:
                    await browser.close()

        self.assertTrue(ok)
        self.assertEqual(len(self.server.respond_posts), 2)
        self.assertEqual([e[0] for e in events], ["new", "done", "new", "done"])
        # Only the initial scan open_list call ran; listing 2 reused go_back().
        self.assertEqual(open_list_spy.call_count, 1)

        base_detail = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details"
        for slug in ("7001-multi-one", "7002-multi-two"):
            key = rm.hashlib.sha256(f"{base_detail}/{slug}".encode()).hexdigest()
            row = rm.get_offer(key)
            self.assertEqual(row["status"], "responded")
            self.assertEqual(row["notified"], 1)

    async def test_rate_limit_429_exponential_backoff_keeps_session(self):
        # First verify challenge page body detection raises RateLimitError.
        self.server.listings = []
        self.server.empty_text = "Just a moment..."
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                ctx = await rm.create_context(browser)
                page = await rm.create_page(ctx)
                try:
                    with self.assertRaises(rm.RateLimitError):
                        await rm.scan_once(page, ctx, fresh_login=True, refresh_only=False)
                finally:
                    await rm._safe_close_context(ctx)
            finally:
                await browser.close()

        # Now verify HTTP 429 with Retry-After triggers backoff without re-login and recovers.
        self.server.reset()
        self.server.listings = []
        orig_scan = rm.scan_once
        orig_sleep = asyncio.sleep
        recorded_sleeps = []
        calls = {"n": 0}

        async def inject_429_then_listing(page, context, **kwargs):
            calls["n"] += 1
            if calls["n"] == 2:
                with self.server.lock:
                    self.server.path_status_queue["/en/offerings/to-rent"] = [
                        (429, {"Retry-After": "42"})
                    ]
            elif calls["n"] == 3:
                with self.server.lock:
                    self.server.listings = [
                        {"slug": "8001-after-429", "title": "After 429", "state": "can_respond"}
                    ]
            res = await orig_scan(page, context, **kwargs)
            if calls["n"] >= 3:
                rm.SCAN_MARGIN_SECONDS = 999.0
            return res

        async def fake_sleep(delay):
            if delay >= 1.0:
                recorded_sleeps.append(delay)
                await orig_sleep(0.05)
            else:
                await orig_sleep(delay)

        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                with (
                    mock.patch.object(rm, "LOOP_MINUTES", 2.0),
                    mock.patch.object(rm, "POLL_SECONDS", 1),
                    mock.patch.object(rm, "SCAN_MARGIN_SECONDS", 0.1),
                    mock.patch.object(rm, "scan_once", side_effect=inject_429_then_listing),
                    mock.patch.object(rm.asyncio, "sleep", side_effect=fake_sleep),
                ):
                    ok = await rm.run(browser)
            finally:
                await browser.close()

        self.assertTrue(ok)
        self.assertGreaterEqual(calls["n"], 3)
        self.assertTrue(
            any(42.0 <= s <= 47.0 for s in recorded_sleeps),
            f"Expected 429 backoff sleep in [42, 47]s, got {recorded_sleeps}",
        )
        # Session was preserved across the HTTP 429 (only initial login hit /room-email).
        email_reqs = [r for r in self.server.requests if r[1].startswith("/room-email")]
        self.assertEqual(len(email_reqs), 1)
        self.assertEqual(len(self.server.respond_posts), 1)
        self.assertIn("8001-after-429", self.server.respond_posts[0])

    async def test_collect_listings_skips_scroll_when_actionable_and_scrolls_when_five_done(self):
        # 1) Single actionable listing -> skip lazy-load wheel scrolling.
        self.server.listings = [
            {"slug": "9001-actionable", "title": "Actionable", "state": "can_respond"}
        ]
        async with rm.async_playwright() as pw:
            browser = await rm.launch_browser(pw)
            try:
                ctx = await rm.create_context(browser)
                page = await rm.create_page(ctx)
                try:
                    await rm.login(page)
                    settled = await rm.open_list(page, rm.LIST_URL, refresh_only=False)
                    with mock.patch.object(page.mouse, "wheel", wraps=page.mouse.wheel) as wheel_spy:
                        items = await rm.collect_listings(page, settled=settled)
                    self.assertEqual(wheel_spy.call_count, 0)
                    self.assertEqual(len(items), 1)

                    # 2) Five already-done listings + lazy card -> scroll runs and discovers the 6th.
                    base_detail = f"http://127.0.0.1:{self.server.port}/en/offerings/to-rent/details"
                    done_listings = []
                    for i in range(1, 6):
                        slug = f"901{i}-done"
                        url = f"{base_detail}/{slug}"
                        item = {
                            "key": rm.hashlib.sha256(url.encode()).hexdigest(),
                            "title": f"Done {i}",
                            "url": url,
                        }
                        rm.save_offer(item, status="responded", attempts=0, notified=1)
                        done_listings.append({"slug": slug, "title": f"Done {i}", "state": "already_responded"})

                    with self.server.lock:
                        self.server.listings = done_listings
                        self.server.lazy_item_on_scroll = {
                            "slug": "9099-lazy-new",
                            "title": "Lazy New Offer",
                        }

                    settled = await rm.open_list(page, rm.LIST_URL, refresh_only=True)
                    with mock.patch.object(page.mouse, "wheel", wraps=page.mouse.wheel) as wheel_spy2:
                        items2 = await rm.collect_listings(page, settled=settled)
                    self.assertGreaterEqual(wheel_spy2.call_count, 1)
                    slugs2 = [it["url"].rsplit("/", 1)[-1] for it in items2]
                    self.assertIn("9099-lazy-new", slugs2)
                finally:
                    await rm._safe_close_context(ctx)
            finally:
                await browser.close()


if __name__ == "__main__":
    unittest.main()
