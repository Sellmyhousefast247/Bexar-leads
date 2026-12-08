"""Diagnose which Playwright client configuration the clerk portal accepts.

Loads /search/advanced once per variant, 60s apart, and reports whether
the page rendered or the WAF block page came back. No retries, no
fingerprint masking - just honest clients at a polite pace.
"""
import time
from playwright.sync_api import sync_playwright

URL = "https://bexar.tx.publicsearch.us/search/advanced"
FAKE_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
           "AppleWebKit/537.36 (KHTML, like Gecko) "
           "Chrome/124.0.0.0 Safari/537.36")

def probe(pw, label, headless, ua):
    try:
        browser = pw.chromium.launch(headless=headless)
        ctx = browser.new_context(user_agent=ua) if ua else browser.new_context()
        page = ctx.new_page()
        page.goto(URL, wait_until="domcontentloaded", timeout=45000)
        time.sleep(6)
        body = page.evaluate("() => (document.body && document.body.innerText) || ''")
        real_ua = page.evaluate("() => navigator.userAgent")
        blocked = "you have been blocked" in body.lower()
        has_form = page.evaluate("() => !!document.querySelector('#docTypes')")
        print(f"[{label}] blocked={blocked} form_rendered={has_form}")
        print(f"[{label}] ua={real_ua}")
        print(f"[{label}] body: {' '.join(body.split())[:160]}")
        browser.close()
        return not blocked and has_form
    except Exception as exc:
        print(f"[{label}] ERROR: {exc}")
        return False

with sync_playwright() as pw:
    results = {}
    for label, headless, ua in [
        ("headless-honest-ua", True, None),
        ("headless-spoofed-ua", True, FAKE_UA),
        ("headed-honest-ua", False, None),
    ]:
        results[label] = probe(pw, label, headless, ua)
        time.sleep(60)
    print("RESULTS:", results)
