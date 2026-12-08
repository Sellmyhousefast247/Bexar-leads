#!/usr/bin/env python3
"""
Bexar County (Texas) Motivated Seller Lead Scraper
===================================================
Uses Playwright to render JS-heavy clerk portal pages, scrapes results
tables, enriches with ArcGIS parcel data + BCAD owner-name lookup,
scores leads, exports JSON + GHL CSV.

Clerk Portal : https://bexar.tx.publicsearch.us/
Parcel Data  : https://maps.bexar.org/arcgis/rest/services/Parcels/MapServer/0
Foreclosure  : https://maps.bexar.org/foreclosures/
BCAD lookup  : https://bexar.trueautomation.com/clientdb/   (owner-name fallback)

Run:
    python scraper/fetch.py                # default 7-day lookback
    python scraper/fetch.py --days 14      # custom lookback
    python scraper/fetch.py --skip-parcel
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import json
import logging
import os
import random
import re
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from playwright.sync_api import sync_playwright, TimeoutError as PWTimeout

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
COUNTY = "Bexar"
STATE = "TX"
CLERK_BASE_URL = "https://bexar.tx.publicsearch.us"
CLERK_RESULTS = f"{CLERK_BASE_URL}/results"
PARCEL_API_URL = "https://maps.bexar.org/arcgis/rest/services/Parcels/MapServer/0/query"
BCAD_BASE = "https://bexar.trueautomation.com/clientdb"
BCAD_CID = "110"

LOOKBACK_DAYS = 7
PROBATE_LOOKBACK_DAYS = 60   # probate filings move slow; widen window
PAGE_SIZE = 50
REQUEST_TIMEOUT = 30
PARCEL_BATCH = 25
RETRY_COUNT = 3
RETRY_DELAY = 3
TABLE_WAIT_MS = 20000
BCAD_MAX_AMBIGUOUS = 3       # leave address blank if BCAD returns >N matches
BCAD_MAX_LOOKUPS = 600       # cap per-record BCAD fallback to bound runtime
ARCGIS_MAX_LOOKUPS = 1500    # cap per-record ArcGIS owner/address lookups

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("bexar_scraper")

# ---------------------------------------------------------------------------
# Search terms -> (category code, human label)
# Probate-related terms run with the wider lookback window.
# ---------------------------------------------------------------------------
# Structured advanced-search document types (docTypes codes) -> (cat, label).
# Replaces the prior free-text quickSearch terms: querying the recorder's
# exact document-type codes is more precise and covers instrument classes a
# keyword search misses (affidavits, modifications, powers of attorney,
# memoranda, summary judgments, etc.).
DOC_TYPES = [
    ("LIS PEN", "LP",    "Lis Pendens"),
    ("FC",      "FC",    "Foreclosure"),
    ("JUDG",    "JUD",   "Judgment"),
    ("SJ",      "JUD",   "Summary Judgment"),
    ("MECHLN",  "LIEN",  "Mechanic's Lien"),
    ("HOSP LN", "LIEN",  "Hospital Lien"),
    ("STL",     "LIEN",  "State Tax Lien"),
    ("FTL",     "LIEN",  "Federal Tax Lien"),
    ("CSUP LN", "LIEN",  "Child Support Lien"),
    ("LIEN",    "LIEN",  "Lien"),
    ("LNLD LN", "LIEN",  "Landlord's Lien"),
    ("PROBATE", "PRO",   "Probate"),
    ("WILL",    "PRO",   "Will"),
    ("LETTERS", "PRO",   "Letters Testamentary"),
    ("DECREE",  "PRO",   "Decree"),
]

# Doc-type codes that move slowly and use the wider probate lookback window.
PROBATE_CODES = {"PROBATE", "WILL", "LETTERS", "DECREE"}
PROBATE_CATS = {"PRO"}

# Per-doc-type pagination circuit breaker (50 rows/page).
MAX_PAGES_PER_DOC_TYPE = 80

# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------
GHL_FIELDS = [
    "doc_num","doc_type","cat","cat_label","filed","owner","grantee",
    "amount","prop_address","prop_city","prop_state","prop_zip",
    "mail_address","mail_city","mail_state","mail_zip","legal","clerk_url","score","flags",
    "first_seen","status","auction_date",
]
GHL_HEADERS = {f: f.replace("_", " ").title() for f in GHL_FIELDS}
GHL_HEADERS["first_seen"] = "Date Entered System"
GHL_HEADERS["status"] = "Status"
GHL_HEADERS["auction_date"] = "Auction Date"

@dataclass
class LeadRecord:
    doc_num: str = ""
    doc_type: str = ""
    cat: str = ""
    cat_label: str = ""
    filed: str = ""
    owner: str = ""
    grantee: str = ""
    amount: float = 0.0
    legal: str = ""
    prop_address: str = ""
    prop_city: str = ""
    prop_state: str = STATE
    prop_zip: str = ""
    mail_address: str = ""
    mail_city: str = ""
    mail_state: str = STATE
    mail_zip: str = ""
    clerk_url: str = ""
    flags: list = field(default_factory=list)
    score: int = 0
    status: str = ""
    first_seen: str = ""
    rid: str = ""
    content_hash: str = ""
    auction_date: str = ""
    cancelled_date: str = ""

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def normalize_date(raw: str) -> str:
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%m-%d-%Y"):
        try:
            return datetime.strptime(raw.strip(), fmt).strftime("%Y-%m-%d")
        except ValueError:
            pass
    return raw.strip()


def retry_get(session, url, **kwargs):
    for attempt in range(RETRY_COUNT):
        try:
            r = session.get(url, timeout=REQUEST_TIMEOUT, **kwargs)
            if r.status_code == 200:
                return r
        except Exception as exc:
            log.warning("Request error (attempt %d): %s", attempt + 1, exc)
        if attempt < RETRY_COUNT - 1:
            time.sleep(RETRY_DELAY + random.random())
    return None


def normalize_owner_for_bcad(name: str) -> str:
    """
    BCAD search expects 'LASTNAME FIRSTNAME' format.
    Clerk records often give 'LASTNAME, FIRSTNAME M' or 'FIRSTNAME LASTNAME'.
    We normalize to 'LASTNAME FIRSTNAME' (no comma, no middle initial).
    """
    if not name:
        return ""
    n = re.sub(r"\s+", " ", name).strip().upper()
    # Strip trailing entity markers
    n = re.sub(r"\b(LLC|INC|CORP|TRUST|ESTATE|TR|LP|LLP|LTD)\.?$", "", n).strip()
    # If it has a comma, assume "LAST, FIRST MIDDLE"
    if "," in n:
        last, first = n.split(",", 1)
        first = first.strip().split()
        first_token = first[0] if first else ""
        return f"{last.strip()} {first_token}".strip()
    # Otherwise keep first two tokens (assume "LAST FIRST" or "FIRST LAST")
    parts = n.split()
    if len(parts) >= 2:
        return f"{parts[0]} {parts[1]}"
    return n

# ---------------------------------------------------------------------------
# Clerk portal scraper - Playwright
# ---------------------------------------------------------------------------
class ClerkScraper:
    """
    Uses Playwright (headless Chromium) to load the clerk portal results page
    and waits for the JS-rendered table to appear before scraping.

    Confirmed table column order (from live browser inspection):
        [0]="" [1]="" [2]="" [3]="Grantor" [4]="Grantee" [5]="Doc Type"
        [6]="Recorded Date" [7]="Doc Number" [8]="Book/Volume/Page"
        [9]="Legal Description" [10]="Lot" [11]="Block" [12]="NCB"
        [13]="County Block" [14]="Property Address"
    """
    COL_GRANTOR = 3
    COL_GRANTEE = 4
    COL_DOCTYPE = 5
    COL_DATE = 6
    COL_DOCNUM = 7
    COL_LEGAL = 9
    COL_ADDR = 14

    # The Foreclosures (FC) department holds the actual mortgage/tax sale
    # postings that the ForeclosuresProd GIS feed references by DOC_NUMBER.
    # Postings precede sale dates by weeks, so look back far enough to cover
    # every sale month the GIS feed carries.
    FC_LOOKBACK_DAYS = 120
    FC_MAX_PAGES = 60

    def __init__(self, default_start: datetime, default_end: datetime,
                 probate_start: datetime):
        self.default_start = default_start
        self.default_end = default_end
        self.probate_start = probate_start
        self.fc_index = {"by_docnum": {}, "by_addr": {}}

    def _date_range(self, doc_code: str) -> str:
        if doc_code in PROBATE_CODES:
            return f"{self.probate_start.strftime('%Y%m%d')},{self.default_end.strftime('%Y%m%d')}"
        return f"{self.default_start.strftime('%Y%m%d')},{self.default_end.strftime('%Y%m%d')}"

    def _build_url(self, doc_code: str, offset: int = 0) -> str:
        from urllib.parse import urlencode
        params = {
            "department": "RP",
            "searchType": "advancedSearch",
            "docTypes": doc_code,
            "recordedDateRange": self._date_range(doc_code),
            "limit": PAGE_SIZE,
            "offset": offset,
        }
        return f"{CLERK_RESULTS}?{urlencode(params)}"

    @staticmethod
    def _parse_address(addr_raw: str) -> tuple:
        """Split a "STREET, CITY, STATE, ZIP" cell into (street, city, zip).

        The recorder grid emits a single combined address string. Parse
        from the end (zip, then state, then city) so the state name is
        never mistaken for the city. "N/A" / empty -> all blank.
        """
        if not addr_raw or addr_raw.strip().upper() in ("N/A", "NA"):
            return "", "", ""
        parts = [p.strip() for p in addr_raw.split(",") if p.strip()]
        zip_code = city = ""
        if parts and re.fullmatch(r"\d{5}(?:-\d{4})?", parts[-1]):
            zip_code = parts.pop()
        if parts and parts[-1].upper() in ("TX", "TEXAS"):
            parts.pop()
        if parts:
            city = parts.pop()
        street = ", ".join(parts)
        return (street or addr_raw), city, zip_code

    def _parse_html(self, html: str, cat: str, cat_label: str) -> list:
        soup = BeautifulSoup(html, "lxml")
        table = soup.find("table")
        if not table:
            return []
        records = []
        rows = table.find_all("tr")
        for tr in rows[1:]:
            cells = tr.find_all(["td", "th"])
            if len(cells) <= self.COL_DOCNUM:
                continue
            def cell(idx: int) -> str:
                return cells[idx].get_text(strip=True) if idx < len(cells) else ""
            grantor = cell(self.COL_GRANTOR)
            grantee = cell(self.COL_GRANTEE)
            doc_type = cell(self.COL_DOCTYPE)
            filed = cell(self.COL_DATE)
            doc_num = cell(self.COL_DOCNUM)
            legal = cell(self.COL_LEGAL)
            addr_raw = cell(self.COL_ADDR)
            if not doc_num and not grantor:
                continue
            prop_address, prop_city, prop_zip = self._parse_address(addr_raw)
            # The advanced-search results grid renders no per-row anchor;
            # the document's internal id lives in the row checkbox
            # (id="table-checkbox-<docId>"). Build the deep link from it.
            clerk_url = ""
            cb = tr.find("input", id=re.compile(r"table-checkbox-(\d+)"))
            if cb and cb.get("id"):
                m = re.search(r"table-checkbox-(\d+)", cb["id"])
                if m:
                    clerk_url = f"{CLERK_BASE_URL}/doc/{m.group(1)}"
            if not clerk_url:
                a = tr.find("a", href=re.compile(r"/doc/\d+"))
                if a:
                    m = re.search(r"/doc/(\d+)", a["href"])
                    if m:
                        clerk_url = f"{CLERK_BASE_URL}/doc/{m.group(1)}"
            if not clerk_url and doc_num:
                clerk_url = (f"{CLERK_BASE_URL}/results?department=RP"
                             f"&searchType=quickSearch&searchValue={doc_num}"
                             "&keywordSearch=false&searchOcrText=false")
            rec = LeadRecord(
                doc_num=doc_num, doc_type=doc_type, cat=cat, cat_label=cat_label,
                filed=normalize_date(filed) if filed else "",
                owner=grantor, grantee=grantee, legal=legal,
                prop_address=prop_address, prop_city=prop_city, prop_state=STATE,
                prop_zip=prop_zip, clerk_url=clerk_url,
            )
            records.append(rec)
        return records

    def _count_total_pages(self, html: str) -> int:
        soup = BeautifulSoup(html, "lxml")
        for el in soup.find_all(string=re.compile(r"\d+\s+result", re.I)):
            m = re.search(r"([\d,]+)\s+result", el, re.I)
            if m:
                total = int(m.group(1).replace(",", ""))
                return max(1, -(-total // PAGE_SIZE))
        return 1

    # JS that resolves true once the tbody row count is stable & non-zero for
    # >=600ms, OR the at-rest empty-results template is fully rendered.
    # PublicSearch is a React SPA: networkidle fires before the data XHR
    # completes, and the client-side router briefly re-renders the previous
    # doc-type's rows during a transition. Requiring a stable, non-zero row
    # count rejects those transient ghost rows; the empty-state shortcut
    # requires BOTH unique markers so it cannot fire on a transient.
    _READY_JS = """() => {
        if (!window.__xcWait) { window.__xcWait = { lastCount: -1, since: 0 }; }
        const st = window.__xcWait;
        const now = Date.now();
        const count = document.querySelectorAll('tbody tr').length;
        if (count > 0) {
          if (count === st.lastCount) {
            if (now - st.since >= 600) return true;
          } else { st.lastCount = count; st.since = now; }
          return false;
        }
        const body = (document.body && document.body.innerText) || '';
        if (body.includes('No Results Found') && body.includes('Suggestions:')) return true;
        return false;
    }"""

    _WAIT_TIMEOUT_MS = 45000
    _AMBIGUOUS_RETRIES = 3

    def _await_ready(self, page, doc_code: str, offset: int) -> None:
        """Wait until results settle; retry ambiguous timeouts.

        An ambiguous timeout (no rows AND no empty-results markers) usually
        reflects the portal slowing under sustained load rather than a truly
        empty page, so re-navigate (about:blank reset + fresh goto) and
        re-wait before giving up — avoids silently dropping real data.
        """
        for attempt in range(1, self._AMBIGUOUS_RETRIES + 1):
            try:
                page.evaluate("() => { window.__xcWait = undefined; }")
            except Exception:
                pass
            try:
                page.wait_for_function(self._READY_JS, timeout=self._WAIT_TIMEOUT_MS)
                return
            except PWTimeout:
                body = ""
                try:
                    body = page.evaluate("() => (document.body && document.body.innerText) || ''")
                except Exception:
                    pass
                if "No Results Found" in body and "Suggestions:" in body:
                    return  # genuine empty page
                if "you have been blocked" in body.lower():
                    log.warning("  Cloudflare block [%s offset=%d]; backing off 90s "
                                "(attempt %d/%d)", doc_code, offset, attempt,
                                self._AMBIGUOUS_RETRIES)
                    time.sleep(90)
                    try:
                        page.goto(self._build_url(doc_code, offset),
                                  wait_until="networkidle", timeout=45000)
                    except Exception:
                        pass
                    continue
                if attempt < self._AMBIGUOUS_RETRIES:
                    log.warning("  ambiguous wait [%s offset=%d] attempt %d/%d; re-navigating",
                                doc_code, offset, attempt, self._AMBIGUOUS_RETRIES)
                    try:
                        page.goto(self._build_url(doc_code, offset),
                                  wait_until="networkidle", timeout=45000)
                    except Exception:
                        pass
                    continue
                try:
                    snip = page.evaluate(
                        "() => document.title + ' || ' + "
                        "((document.body && document.body.innerText) || '')"
                        ".replace(/\\s+/g,' ').slice(0, 300)")
                except Exception:
                    snip = "<unavailable>"
                log.info("  no results (timeout) [%s offset=%d] page: %s",
                         doc_code, offset, snip)
                return

    # Raised when the portal serves a Cloudflare block page. Retrying
    # while rate-limited only extends the block window, so the scrape
    # aborts fast and the next scheduled run picks the backlog up
    # (LOOKBACK_DAYS covers the gap).
    class Blocked(Exception):
        pass

    _SET_INPUT_JS = """(pairs) => {
        const set = (sel, v) => {
            const i = document.querySelector(sel);
            if (!i) return;
            const d = Object.getOwnPropertyDescriptor(
                window.HTMLInputElement.prototype, 'value').set;
            d.call(i, v);
            i.dispatchEvent(new Event('input', {bubbles: true}));
            i.dispatchEvent(new Event('change', {bubbles: true}));
        };
        for (const [sel, v] of pairs) set(sel, v);
    }"""

    def _date_parts(self, doc_code: str) -> tuple:
        start = self.probate_start if doc_code in PROBATE_CODES else self.default_start
        return start.strftime("%m/%d/%Y"), self.default_end.strftime("%m/%d/%Y")

    def _to_advanced_form(self, page) -> None:
        """Return to /search/advanced, preferring client-side routes (no
        fresh HTML request hits Cloudflare's edge rules)."""
        if "/search/advanced" in page.url:
            return
        clicked = page.evaluate(
            """() => {
                const a = [...document.querySelectorAll('a,button')]
                    .find(e => /edit search criteria/i.test(e.textContent));
                if (a) { a.click(); return true; }
                return false;
            }""")
        if clicked:
            for _ in range(10):
                time.sleep(1)
                if "/search/advanced" in page.url:
                    return
        page.goto(f"{CLERK_BASE_URL}/search/advanced",
                  wait_until="networkidle", timeout=45000)
        time.sleep(2)

    def _check_blocked(self, page) -> None:
        try:
            body = page.evaluate(
                "() => (document.body && document.body.innerText) || ''")
        except Exception:
            return
        if "you have been blocked" in body.lower():
            raise self.Blocked(page.url)

    def _form_search(self, page, doc_code: str) -> bool:
        """On the advanced-search form: pick doc_code, set the recorded-date
        range, submit. Returns False if the form never accepted the input."""
        self._to_advanced_form(page)
        self._check_blocked(page)
        page.evaluate(
            """() => {
                const lr = [...document.querySelectorAll('button,span,div,label')]
                    .find(e => e.textContent.trim() === 'Land Records'
                               && e.children.length === 0);
                if (lr) lr.click();
                const c = [...document.querySelectorAll('button')]
                    .find(b => b.textContent.trim() === 'Clear');
                if (c) c.click();
            }""")
        time.sleep(1)
        page.evaluate(self._SET_INPUT_JS, [["#docTypes", doc_code]])
        time.sleep(1.5)
        picked = page.evaluate(
            """() => {
                const o = document.querySelector("[id^='docTypes-item']");
                if (!o) return '';
                const t = o.textContent.trim();
                o.click();
                return t;
            }""")
        if not picked:
            log.warning("  docTypes filter matched nothing for '%s'", doc_code)
            return False
        start, end = self._date_parts(doc_code)
        for _ in range(3):
            page.evaluate(self._SET_INPUT_JS,
                          [["#recordedDateRange-start", start],
                           ["#recordedDateRange-end", end]])
            time.sleep(0.6)
            vals = page.evaluate(
                """() => [
                    (document.querySelector('#recordedDateRange-start')||{}).value||'',
                    (document.querySelector('#recordedDateRange-end')||{}).value||'',
                ]""")
            if vals == [start, end]:
                break
        else:
            log.warning("  date range did not stick for '%s' (%s)", doc_code, vals)
        page.evaluate(
            """() => {
                const b = [...document.querySelectorAll('button')]
                    .find(x => x.textContent.trim() === 'Search');
                if (b) b.click();
            }""")
        return True

    def _rp_wait(self, page, prev_first: str, timeout_s: int = 45) -> dict:
        """Wait for a submitted RP search to render. Terminal states: the
        first row's doc number differs from the previous search's (new data),
        or the full empty-results template (both markers, zero rows). The
        loading shell shows 'No Results Found' alone, and the SPA re-renders
        the PREVIOUS search's rows during transitions, so neither rows alone
        nor that text alone is trusted."""
        state = {"rows": 0, "first": ""}
        for _ in range(timeout_s):
            self._check_blocked(page)
            try:
                state = page.evaluate(
                    """() => {
                        const tr = document.querySelector('tbody tr');
                        const body = (document.body && document.body.innerText) || '';
                        return {
                            rows: document.querySelectorAll('tbody tr').length,
                            first: tr ? ((tr.textContent.match(/\\d{9,12}/) || [''])[0]) : '',
                            empty: body.includes('No Results Found')
                                   && body.includes('Suggestions:'),
                        };
                    }""")
            except Exception:
                state = {"rows": 0, "first": "", "empty": False}
            if state["rows"] and state["first"] and state["first"] != prev_first:
                break
            if state.get("empty") and not state["rows"]:
                break
            time.sleep(1)
        time.sleep(1.5)  # let the full page of rows settle
        return state

    def run(self) -> list:
        seen = set()
        all_records = []
        profile_dir = os.getenv("PW_PROFILE_DIR", "").strip()
        with sync_playwright() as pw:
            ua = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36")
            if profile_dir:
                # Persistent profile keeps cookies across runs.
                context = pw.chromium.launch_persistent_context(
                    profile_dir, headless=True, user_agent=ua,
                    viewport={"width": 1280, "height": 800})
                browser = context
            else:
                browser = pw.chromium.launch(headless=True)
                context = browser.new_context(
                    user_agent=ua, viewport={"width": 1280, "height": 800})
            page = context.pages[0] if getattr(context, "pages", None) else context.new_page()
            blocked = False
            try:
                # The ONLY full page load of the session. Every search after
                # this is driven through the SPA's own form + client router,
                # the way a person uses the site.
                page.goto(f"{CLERK_BASE_URL}/search/advanced",
                          wait_until="networkidle", timeout=45000)
                time.sleep(2.5)
                self._check_blocked(page)
                log.info("Advanced-search form loaded (single page session)")

                prev_first = ""
                for doc_code, cat, cat_label in DOC_TYPES:
                    log.info("Searching docType '%s' [%s]", doc_code, cat)
                    doc_count = 0
                    if not self._form_search(page, doc_code):
                        continue
                    state = self._rp_wait(page, prev_first)
                    if "docTypes=" not in page.url:
                        log.warning("  search did not execute for '%s' (url: %s)",
                                    doc_code, page.url[:120])
                        continue
                    pages_done = 0
                    while state["rows"] and pages_done < MAX_PAGES_PER_DOC_TYPE:
                        recs = self._parse_html(page.content(), cat, cat_label)
                        for r in recs:
                            key = r.doc_num or f"{r.owner}|{r.filed}|{r.doc_type}"
                            if key and key not in seen:
                                seen.add(key)
                                all_records.append(r)
                                doc_count += 1
                        if recs:
                            prev_first = recs[0].doc_num or prev_first
                        if len(recs) < PAGE_SIZE:
                            break
                        advanced = page.evaluate(
                            """() => {
                                const n = [...document.querySelectorAll('button,a')]
                                    .find(b => /next page/i.test(
                                        b.getAttribute('aria-label') || ''));
                                if (!n || n.disabled) return false;
                                n.click();
                                return true;
                            }""")
                        if not advanced:
                            break
                        pages_done += 1
                        time.sleep(2.5)
                        state = self._rp_wait(page, prev_first)
                    log.info("  -> %d unique records for '%s'", doc_count, doc_code)
                    # Human-ish pacing between searches.
                    time.sleep(8 + random.random() * 7)

                self.fc_index = self._scrape_fc_postings(page)
            except self.Blocked:
                blocked = True
                log.warning("Cloudflare block hit - aborting clerk scrape early "
                            "(no retries while rate-limited; next scheduled run "
                            "will catch up)")
            except Exception as exc:
                log.warning("Clerk scrape error: %s", exc)
            try:
                browser.close()
            except Exception:
                pass
        if blocked:
            log.warning("Clerk portal: BLOCKED after %d records", len(all_records))
        else:
            log.info("Clerk portal: %d unique records collected", len(all_records))
        return all_records

    # ── Foreclosures (FC) department posting index ──────────────────────────
    # Grid columns (live-verified): [0-2]=controls, [3]=Doc Type,
    # [4]=Recorded Date, [5]=Sale Date, [6]=Doc Number, [7]=Remarks,
    # [8]=Property Address. The row checkbox id table-checkbox-<docId>
    # carries the portal document id -> /doc/<docId> is the viewable filing.
    # NOTE: FC searches only execute when submitted through the SPA's advanced
    # search form. A direct /results?department=FC&... URL renders the "No
    # Results Found" shell without ever running the query (live-verified), so
    # this pass drives the UI: open /search/advanced, click the Foreclosures
    # department, fill the recorded-date range, click Search, then page with
    # the "next page" button.
    def _fc_wait(self, page, prev_first: str = "", timeout_s: int = 60) -> dict:
        """Poll until FC results render (or change page), without the RP
        re-navigation fallback in _await_ready, which would clobber FC state.

        IMPORTANT: the SPA's loading shell contains the literal text
        'No Results Found' while the query is still executing, so that text
        is NEVER treated as a terminal state - only rendered rows are. A
        genuinely empty search just spends the timeout once."""
        state = {"rows": 0, "first": ""}
        for _ in range(timeout_s):
            try:
                state = page.evaluate(
                    """() => {
                        const tr = document.querySelector('tbody tr');
                        return {
                            rows: document.querySelectorAll('tbody tr').length,
                            first: tr ? ((tr.textContent.match(/\\d{9,12}/) || [''])[0]) : '',
                        };
                    }"""
                )
            except Exception:
                state = {"rows": 0, "first": ""}
            if prev_first:
                if state["rows"] and state["first"] and state["first"] != prev_first:
                    break
            elif state["rows"]:
                break
            time.sleep(1)
        time.sleep(1.5)  # let the full page of rows settle
        return state

    def _parse_fc_html(self, html: str) -> list:
        soup = BeautifulSoup(html, "lxml")
        table = soup.find("table")
        if not table:
            return []
        out = []
        for tr in table.find_all("tr")[1:]:
            cells = tr.find_all(["td", "th"])
            if len(cells) < 9:
                continue
            doc_num = cells[6].get_text(" ", strip=True)
            if not re.fullmatch(r"\d{9,12}", doc_num):
                continue
            cb = tr.find("input", id=re.compile(r"table-checkbox-(\d+)"))
            if not (cb and cb.get("id")):
                continue
            m = re.search(r"table-checkbox-(\d+)", cb["id"])
            if not m:
                continue
            out.append({
                "doc_num": doc_num,
                "url": f"{CLERK_BASE_URL}/doc/{m.group(1)}",
                "address": cells[8].get_text(" ", strip=True),
                "sale": normalize_date(cells[5].get_text(" ", strip=True)),
                "recorded": normalize_date(cells[4].get_text(" ", strip=True)),
            })
        return out

    def _scrape_fc_postings(self, page) -> dict:
        """Build doc_num -> /doc/ URL (and address -> URL) maps for FC postings."""
        by_docnum, by_addr = {}, {}
        start = (self.default_end - timedelta(days=self.FC_LOOKBACK_DAYS)).strftime("%m/%d/%Y")
        end = self.default_end.strftime("%m/%d/%Y")
        log.info("Scraping FC posting index %s - %s via advanced-search UI...", start, end)

        self._to_advanced_form(page)
        self._check_blocked(page)
        time.sleep(1.5)
        page.evaluate(
            """() => {
                const c = [...document.querySelectorAll('button')]
                    .find(b => b.textContent.trim() === 'Clear');
                if (c) c.click();
            }""")
        time.sleep(1)
        clicked = page.evaluate(
            """() => {
                const el = [...document.querySelectorAll('span,button,a,div,label')]
                    .find(e => e.textContent.trim() === 'Foreclosures' && e.children.length === 0);
                if (el) { el.click(); return true; }
                return false;
            }"""
        )
        time.sleep(1.5)
        page.evaluate(
            """([s, e]) => {
                const set = (n, v) => {
                    const i = document.querySelector(`input[name='${n}'],input[id='${n}']`);
                    if (!i) return;
                    const d = Object.getOwnPropertyDescriptor(
                        window.HTMLInputElement.prototype, 'value').set;
                    d.call(i, v);
                    i.dispatchEvent(new Event('input', {bubbles: true}));
                    i.dispatchEvent(new Event('change', {bubbles: true}));
                };
                set('recordedDateRange-start', s);
                set('recordedDateRange-end', e);
                const btn = [...document.querySelectorAll('button')]
                    .find(x => x.textContent.trim() === 'Search');
                if (btn) btn.click();
            }""",
            [start, end],
        )
        state = self._fc_wait(page)
        if not state["rows"]:
            try:
                snip = page.evaluate(
                    "() => document.title + ' || ' + "
                    "((document.body && document.body.innerText) || '')"
                    ".replace(/\\s+/g,' ').slice(0, 300)")
            except Exception:
                snip = "<unavailable>"
            log.warning("FC search rendered no rows (dept toggle clicked=%s) page: %s",
                        clicked, snip)
            return {"by_docnum": by_docnum, "by_addr": by_addr}

        pages_done = 0
        while pages_done < self.FC_MAX_PAGES:
            recs = self._parse_fc_html(page.content())
            for r in recs:
                entry = {"url": r["url"], "sale": r.get("sale", ""),
                         "recorded": r.get("recorded", ""),
                         "address": r.get("address", ""),
                         "doc_num": r["doc_num"]}
                by_docnum.setdefault(r["doc_num"], entry)
                street = (r["address"] or "").split(",")[0]
                num, core = _addr_key(street)
                if num and core:
                    by_addr.setdefault(f"{num} {core}", entry)
            if len(recs) < PAGE_SIZE:
                break
            prev_first = recs[0]["doc_num"]
            advanced = page.evaluate(
                """() => {
                    const n = [...document.querySelectorAll('button,a')]
                        .find(b => /next page/i.test(b.getAttribute('aria-label') || ''));
                    if (!n || n.disabled) return false;
                    n.click();
                    return true;
                }"""
            )
            if not advanced:
                break
            pages_done += 1
            state = self._fc_wait(page, prev_first=prev_first)
            if not state["rows"] or state["first"] == prev_first:
                break
        log.info("FC posting index: %d doc numbers, %d addresses (%d pages)",
                 len(by_docnum), len(by_addr), pages_done + 1)
        return {"by_docnum": by_docnum, "by_addr": by_addr}

# ---------------------------------------------------------------------------
# BCAD owner-name lookup (fallback enrichment for probate / no-address records)
# ---------------------------------------------------------------------------
class BCADLookup:
    """
    Searches BCAD's public property database by owner name.
    Returns (street_address, city, zip) only when there is exactly ONE
    unambiguous match (or up to BCAD_MAX_AMBIGUOUS for non-probate; for
    probate we stay strict to avoid attaching wrong address).
    """
    URL_HOME = f"{BCAD_BASE}/?cid={BCAD_CID}"
    URL_RESULTS = f"{BCAD_BASE}/SearchResults.aspx?cid={BCAD_CID}"

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-US,en;q=0.9",
        })
        self._viewstate = None
        self._eventval = None
        self._vsgen = None
        self._cache = {}

    def warm(self) -> bool:
        try:
            r = self.session.get(self.URL_HOME, timeout=REQUEST_TIMEOUT)
            if r.status_code != 200:
                log.warning("BCAD warmup failed: %s", r.status_code)
                return False
            self._extract_state(r.text)
            return True
        except Exception as exc:
            log.warning("BCAD warmup error: %s", exc)
            return False

    def _extract_state(self, html: str) -> None:
        soup = BeautifulSoup(html, "lxml")
        for fname, attr in [
            ("__VIEWSTATE", "_viewstate"),
            ("__EVENTVALIDATION", "_eventval"),
            ("__VIEWSTATEGENERATOR", "_vsgen"),
        ]:
            tag = soup.find("input", {"name": fname})
            if tag and tag.get("value") is not None:
                setattr(self, attr, tag["value"])

    def search_owner(self, owner_name: str, strict: bool = True) -> dict | None:
        """
        Returns dict with prop_address/prop_city/prop_zip/mail_* on a single
        confident match, else None.
        strict=True -> require exactly 1 match.
        strict=False -> allow up to BCAD_MAX_AMBIGUOUS (returns first row).
        """
        norm = normalize_owner_for_bcad(owner_name)
        if not norm or len(norm) < 4:
            return None
        if norm in self._cache:
            return self._cache[norm]
        if not self._viewstate:
            if not self.warm():
                return None
        payload = {
            "__EVENTTARGET": "",
            "__EVENTARGUMENT": "",
            "__VIEWSTATE": self._viewstate or "",
            "__VIEWSTATEGENERATOR": self._vsgen or "",
            "__EVENTVALIDATION": self._eventval or "",
            "propertySearchOptions:searchText": norm,
            "propertySearchOptions:search": "Search",
            "propertySearchOptions:ownerName": "",
            "propertySearchOptions:streetNumber": "",
            "propertySearchOptions:streetName": "",
            "propertySearchOptions:propertyid": "",
            "propertySearchOptions:geoid": "",
            "propertySearchOptions:dba": "",
        }
        try:
            r = self.session.post(
                f"{BCAD_BASE}/propertysearch.aspx?cid={BCAD_CID}",
                data=payload, timeout=REQUEST_TIMEOUT,
                allow_redirects=True,
            )
        except Exception as exc:
            log.debug("BCAD search error for '%s': %s", norm, exc)
            self._cache[norm] = None
            return None
        result = self._parse_results(r.text, strict)
        self._cache[norm] = result
        # refresh state for next request
        self._extract_state(r.text)
        time.sleep(0.5 + random.random() * 0.4)
        return result

    def _parse_results(self, html: str, strict: bool) -> dict | None:
        soup = BeautifulSoup(html, "lxml")
        table = soup.find("table", id="propertySearchResults_resultsTable")
        if not table:
            return None
        rows = [tr for tr in table.find_all("tr") if "tableHeader" not in (tr.get("class") or [])]
        if not rows:
            return None
        if strict and len(rows) > 1:
            # ambiguous: per safety rule, leave blank
            return None
        if not strict and len(rows) > BCAD_MAX_AMBIGUOUS:
            return None
        first = rows[0]
        cells = first.find_all("td")
        if len(cells) < 7:
            return None
        # Column order from live inspection:
        # 0=checkbox 1=PropID 2=GeoID 3=Type 4=Address 5=Legal 6=Owner 7=DBA 8=Value 9=Details 10=Map
        addr_full = cells[4].get_text(" ", strip=True)
        # "127 COLEMAN ST SAN ANTONIO, TX 78208"
        addr, city, zipc = addr_full, "", ""
        m = re.match(r"^(.*?),\s*([A-Z .]+),?\s+TX\s+(\d{5})", addr_full)
        if m:
            addr = m.group(1).strip()
            city = m.group(2).strip()
            zipc = m.group(3).strip()
        else:
            m2 = re.match(r"^(.*?)\s+([A-Z][A-Z .]+?)\s*,?\s*TX\s+(\d{5})", addr_full)
            if m2:
                addr = m2.group(1).strip()
                city = m2.group(2).strip()
                zipc = m2.group(3).strip()
        if not addr:
            return None
        return {
            "prop_address": addr,
            "prop_city": city,
            "prop_zip": zipc,
        }

# ---------------------------------------------------------------------------
# Parcel enrichment (ArcGIS exact-match) + BCAD fallback
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# ArcGIS parcel-layer helpers
# Live layer schema: Owner, Situs, AddrLn1/2/3 (mailing), AddrCity, AddrSt,
# Zip, TotVal, YrBlt. (The previous code referenced OWNER/SITUS_ADD/MAIL_ADD,
# which do not exist on this layer, so ArcGIS enrichment never matched.)
# ---------------------------------------------------------------------------
def _norm_ws(s) -> str:
    return re.sub(r"\s+", " ", str(s or "").strip())


def _arc_val(x) -> str:
    """Normalize an ArcGIS attribute; treat literal 'NULL'/'NONE' as empty."""
    s = _norm_ws(x)
    return "" if s.upper() in ("NULL", "NONE") else s


def _sql_lit(s: str) -> str:
    return s.upper().replace("'", "''")


def _mailing_from_parcel(att: dict) -> tuple:
    """(street, city, state, zip) from a parcel record's mailing fields."""
    street = _arc_val(att.get("AddrLn1")) or _arc_val(att.get("AddrLn2"))
    city = _arc_val(att.get("AddrCity"))
    state = _arc_val(att.get("AddrSt")) or STATE
    zip_code = _arc_val(att.get("Zip"))
    return street, city, state, zip_code


def _addr_key(addr: str) -> tuple:
    """Split a street address into (house_number, street_core) for matching.

    Drops unit/suite markers so "1111 VICKERS AVE #2" still matches the
    parcel's "1111  VICKERS AVE". Returns ("","") if no leading number.
    """
    m = re.match(r"\s*(\d+)\s+(.*)", addr or "")
    if not m:
        return "", ""
    num = m.group(1)
    rest = _norm_ws(m.group(2))
    rest = re.sub(r"\s+(#|APT|UNIT|STE|SUITE|BLDG|LOT)\b.*$", "", rest, flags=re.I).strip()
    return num, rest


_ARC_ERRS = 0


def _arcgis_query(session, where: str, count: int = 5) -> list:
    """Query the parcel layer with retry/backoff.

    Under sustained per-record lookups the service intermittently rejects
    requests (HTTP errors or a 200 carrying an {'error': ...} payload). The
    old code swallowed those as 'no match', which silently zeroed owner
    enrichment for every record late in the queue."""
    global _ARC_ERRS
    params = {
        "where": where,
        "outFields": "Owner,Situs,AddrLn1,AddrLn2,AddrCity,AddrSt,Zip,TotVal,YrBlt",
        "returnGeometry": "false",
        "f": "json",
        "resultRecordCount": count,
    }
    for attempt in range(3):
        try:
            r = session.get(PARCEL_API_URL, params=params, timeout=REQUEST_TIMEOUT)
            data = r.json()
            if isinstance(data, dict) and "error" in data:
                raise RuntimeError(str(data["error"])[:120])
            return data.get("features", []) or []
        except Exception as exc:
            _ARC_ERRS += 1
            if attempt < 2:
                time.sleep(2.0 * (attempt + 1))
            else:
                log.debug("ArcGIS query failed after retries: %s", exc)
    return []


def enrich_parcels(records: list, use_bcad: bool = True) -> None:
    session = requests.Session()
    session.headers["User-Agent"] = "BexarLeadScraper/3.0"

    # PASS 1 — forward by owner: records that have an owner but are missing a
    # property address and/or a mailing address. Fills the property address
    # from Situs (only on a unique parcel match, to avoid guessing when an
    # owner holds several parcels) and always fills mailing when found.
    fwd = [r for r in records if r.owner and (not r.prop_address or not r.mail_address)]
    log.info("ArcGIS owner-lookup for %d records...", len(fwd))
    owner_hits = 0
    for rec in fwd[:ARCGIS_MAX_LOOKUPS]:
        feats = _arcgis_query(session, f"Owner LIKE '{_sql_lit(_norm_ws(rec.owner))}%'")
        if not feats:
            continue
        att = feats[0].get("attributes", {})
        if not rec.prop_address and len(feats) == 1:
            situs = _norm_ws(att.get("Situs"))
            if situs:
                rec.prop_address = situs
        if not rec.mail_address:
            ms, mc, mst, mz = _mailing_from_parcel(att)
            if ms:
                rec.mail_address, rec.mail_city, rec.mail_state, rec.mail_zip = ms, mc, mst, mz
                owner_hits += 1
        time.sleep(0.2)
    log.info("ArcGIS owner-lookup: %d mailing fills", owner_hits)

    # PASS 2 — reverse by address: records that have a property address but no
    # owner (e.g. the foreclosure GIS feed). Accept only a UNIQUE Situs match
    # so a wrong owner is never attached to an address.
    rev = [r for r in records if r.prop_address and not r.owner]
    log.info("ArcGIS address-lookup for %d records...", len(rev))
    addr_hits = 0
    for rec in rev[:ARCGIS_MAX_LOOKUPS]:
        num, core = _addr_key(rec.prop_address)
        if not num or not core:
            continue
        feats = _arcgis_query(session, f"Situs LIKE '{_sql_lit(num)}%{_sql_lit(core)}%'")
        if len(feats) == 1:
            att = feats[0].get("attributes", {})
            owner = _norm_ws(att.get("Owner"))
            if owner:
                rec.owner = owner
                addr_hits += 1
            if not rec.mail_address:
                ms, mc, mst, mz = _mailing_from_parcel(att)
                if ms:
                    rec.mail_address, rec.mail_city, rec.mail_state, rec.mail_zip = ms, mc, mst, mz
        time.sleep(0.2)
    log.info("ArcGIS address-lookup: %d owner fills", addr_hits)
    if _ARC_ERRS:
        log.warning("ArcGIS query errors during enrichment (after retries): %d", _ARC_ERRS)

    # BCAD fallback
    if not use_bcad:
        return
    still_need = [r for r in records if r.owner and not r.prop_address]
    if not still_need:
        log.info("ArcGIS covered all records - skipping BCAD lookup")
        return
    # BCAD lookups are one HTTP round-trip per record (slow). Cap the
    # count so the daily GitHub Action can't blow its runtime budget when
    # the structured doc-type scrape returns many address-less liens.
    if len(still_need) > BCAD_MAX_LOOKUPS:
        log.info("Capping BCAD lookups at %d (of %d unmatched)",
                 BCAD_MAX_LOOKUPS, len(still_need))
        still_need = still_need[:BCAD_MAX_LOOKUPS]
    log.info("Attempting BCAD owner-lookup for %d unmatched records...", len(still_need))
    bcad = BCADLookup()
    if not bcad.warm():
        log.warning("BCAD unavailable - leaving %d records without address", len(still_need))
        return
    hits = 0
    for rec in still_need:
        # For probate records, require strict (exactly 1 match) to avoid wrong addresses
        strict = rec.cat in PROBATE_CATS
        info = bcad.search_owner(rec.owner, strict=strict)
        if info:
            rec.prop_address = info["prop_address"]
            rec.prop_city = info["prop_city"]
            rec.prop_state = STATE
            rec.prop_zip = info["prop_zip"]
            hits += 1
    log.info("BCAD enrichment: %d/%d records matched", hits, len(still_need))

# ---------------------------------------------------------------------------
# Hash / dedupe identity + NEW-CHANGED detection (pipeline stages 3-4)
# ---------------------------------------------------------------------------
def _repo_base() -> Path:
    return Path(__file__).parent.parent


def _record_rid(r) -> str:
    """Stable identity hash: doc number, else owner|filed|type|address."""
    basis = r.doc_num or f"{r.owner}|{r.filed}|{r.doc_type}|{r.prop_address}"
    return hashlib.sha1(f"bexar|{basis}".encode()).hexdigest()[:16]


def _record_chash(r) -> str:
    """Content hash - changes when any meaningful field changes."""
    fields = "|".join(str(x or "") for x in (
        r.doc_num, r.doc_type, r.filed, r.owner, r.grantee, r.legal,
        r.amount, r.prop_address, r.mail_address, r.auction_date))
    return hashlib.sha1(fields.encode()).hexdigest()[:16]


def detect_changes(records: list) -> None:
    """Compare against data/state.json; stamp status + first_seen on each record."""
    state_path = _repo_base() / "data" / "state.json"
    try:
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {}
    except Exception:
        state = {}
    today = datetime.now().strftime("%Y-%m-%d")
    n_new = n_chg = n_exist = 0
    for r in records:
        r.rid = _record_rid(r)
        r.content_hash = _record_chash(r)
        prev = state.get(r.rid)
        if prev is None:
            r.status, r.first_seen = "NEW", today
            n_new += 1
        elif prev.get("content_hash") != r.content_hash:
            r.status = "CHANGED"
            r.first_seen = prev.get("first_seen", today)
            n_chg += 1
        else:
            r.status = "EXISTING"
            r.first_seen = prev.get("first_seen", today)
            n_exist += 1
        state[r.rid] = {"content_hash": r.content_hash,
                        "first_seen": r.first_seen, "last_seen": today}
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, indent=1), encoding="utf-8")
    log.info("NEW/CHANGED: NEW=%d CHANGED=%d EXISTING=%d (state=%d ids)",
             n_new, n_chg, n_exist, len(state))


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------
def score_records(records: list, start: datetime) -> None:
    for r in records:
        s, flags = 30, []
        if r.cat == "LP": s += 10; flags.append("LIS_PENDENS")
        if r.cat == "FC": s += 15; flags.append("FORECLOSURE")
        if r.cat == "TAXFC": s += 18; flags.append("TAX_FORECLOSURE")
        if r.cat == "TAXDEED": s += 10; flags.append("TAX_DEED")
        if r.cat in ("LP","FC","TAXFC"): s += 5
        if r.cat == "JUD": s += 8; flags.append("JUDGMENT")
        if r.cat == "LIEN": s += 7; flags.append("LIEN")
        if r.cat == "PRO": s += 12; flags.append("PROBATE")
        if r.amount > 100000: s += 15; flags.append("HIGH_AMOUNT")
        elif r.amount > 50000: s += 10; flags.append("MID_AMOUNT")
        if r.filed:
            try:
                if datetime.strptime(r.filed, "%Y-%m-%d") >= start:
                    s += 5; flags.append("NEW_THIS_WEEK")
            except ValueError:
                pass
        if r.prop_address:
            s += 5; flags.append("HAS_ADDRESS")
        r.score = min(s, 100)
        r.flags = flags

# ---------------------------------------------------------------------------
# Foreclosure GIS
# ---------------------------------------------------------------------------
def fetch_foreclosure_gis(start, end):
    records = []
    base = "https://maps.bexar.org/arcgis/rest/services/CC/ForeclosuresProd/MapServer"
    params = {
        "where": "1=1",
        "outFields": "ADDRESS,DOC_NUMBER,YEAR,MONTH,TYPE,CITY,ZIP,SCHOOL_DIST",
        "returnGeometry": "false",
        "f": "json",
    }
    try:
        for layer in [0, 1]:
            url = f"{base}/{layer}/query"
            r = requests.get(url, params=params, timeout=REQUEST_TIMEOUT)
            features = r.json().get("features", [])
            log.info("ForeclosuresProd layer %d: %d features", layer, len(features))
            for feat in features:
                att = feat.get("attributes", {}) or {}
                year = att.get("YEAR", 0) or 0
                month = att.get("MONTH", 0) or 0
                if year < start.year or (year == start.year and month < start.month - 1):
                    continue
                filed = f"{int(year):04d}-{int(month):02d}-01" if year and month else ""
                addr_raw = (att.get("ADDRESS") or "").strip()
                city = (att.get("CITY") or "").strip()
                zipcode = str(att.get("ZIP") or "").strip()
                doc_num = (att.get("DOC_NUMBER") or "").strip()
                fc_type = (att.get("TYPE") or "").strip()
                is_tax_fc = "TAX" in fc_type.upper()
                if is_tax_fc:
                    fc_cat, fc_cat_label = "TAXFC", f"Tax Foreclosure ({fc_type.title()})"
                else:
                    fc_cat, fc_cat_label = "FC", f"Foreclosure Notice ({fc_type.title()})"
                rec = LeadRecord(
                    doc_num=doc_num,
                    doc_type=f"FORECLOSURE_{fc_type}",
                    cat=fc_cat,
                    cat_label=fc_cat_label,
                    filed=filed,
                    prop_address=addr_raw,
                    prop_city=city,
                    prop_state=STATE,
                    prop_zip=zipcode,
                    clerk_url=f"https://maps.bexar.org/foreclosures/" if not doc_num else f"https://bexar.tx.publicsearch.us/results?department=RP&searchType=quickSearch&searchValue={doc_num}&keywordSearch=false&searchOcrText=false",
                )
                if year and month:
                    # Texas foreclosure auctions are held the first Tuesday
                    # of the month; exact FC posting sale dates override this.
                    from datetime import date as _date
                    first_tue = 1 + (1 - _date(int(year), int(month), 1).weekday()) % 7
                    rec.auction_date = f"{int(year):04d}-{int(month):02d}-{first_tue:02d}"
                if rec.prop_address:
                    records.append(rec)
        log.info("ForeclosuresProd total: %d records", len(records))
    except Exception as exc:
        log.warning("ForeclosuresProd error: %s", exc)
    return records

# Map internal category codes -> dashboard groups + friendly flag names
DASH_CAT = {
    "LP": "foreclosure", "FC": "foreclosure", "TAXFC": "foreclosure",
    "TAXDEED": "tax_lien", "LIEN": "tax_lien",
    "JUD": "judgment", "PRO": "probate",
}
FLAG_NICE = {
    "LIS_PENDENS": "Lis pendens", "FORECLOSURE": "Pre-foreclosure",
    "TAX_FORECLOSURE": "Tax foreclosure", "TAX_DEED": "Tax deed",
    "JUDGMENT": "Judgment lien", "LIEN": "Tax lien",
    "PROBATE": "Probate / estate", "HIGH_AMOUNT": "Amount > $100k",
    "MID_AMOUNT": "Amount > $50k", "NEW_THIS_WEEK": "New this week",
    "HAS_ADDRESS": "Has address",
}


def write_outputs(records: list, start: datetime, end: datetime) -> None:
    base = Path(__file__).parent.parent
    for d in [base / "dashboard", base / "data"]:
        d.mkdir(parents=True, exist_ok=True)
    week_ago = (end - timedelta(days=7)).strftime("%Y-%m-%d")
    recs_out = []
    for r in records:
        d = asdict(r)
        d["cat_code"] = r.cat
        d["cat"] = DASH_CAT.get(r.cat, "tax_lien")
        d["flags"] = [FLAG_NICE.get(f, f) for f in (r.flags or [])]
        d["absentee"] = bool(
            r.prop_address and r.mail_address
            and r.prop_address.upper() != r.mail_address.upper())
        d["out_of_state"] = bool(r.mail_state and r.mail_state.upper() != STATE)
        recs_out.append(d)
    payload = {
        "fetched_at": datetime.utcnow().isoformat(),
        "county": COUNTY,
        "source": f"{COUNTY} County, {STATE} -- Clerk Portal + Parcel API + BCAD",
        "date_range": {"start": start.strftime("%Y-%m-%d"), "end": end.strftime("%Y-%m-%d")},
        "total": len(records),
        "new_7d": sum(1 for r in records if (r.first_seen or "") >= week_ago),
        "with_address": sum(1 for r in records if r.prop_address),
        "by_cat": {c: sum(1 for r in records if r.cat == c) for c in ("FC","TAXFC","TAXDEED","LP","JUD","LIEN","PRO")},
        "records": recs_out,
    }
    for path in [base / "dashboard" / "records.json", base / "data" / "records.json"]:
        path.write_text(json.dumps(payload, indent=2, default=str))
        log.info("JSON written: %s (%d records)", path, len(records))
    csv_path = base / "data" / "ghl_export.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(GHL_HEADERS.values()))
        writer.writeheader()
        for r in records:
            d = asdict(r)
            writer.writerow({GHL_HEADERS[k]: ("|".join(d[k]) if k=="flags" else d[k]) for k in GHL_FIELDS})
    log.info("GHL CSV written: %s (%d records)", csv_path, len(records))
    skip_path = base / "data" / "skiptrace_export.csv"
    skip_cols = ["First Name", "Last Name", "Mailing Address", "Mailing City",
                 "Mailing State", "Mailing Zip", "Property Address",
                 "Property City", "Property State", "Property Zip"]
    with open(skip_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=skip_cols)
        writer.writeheader()
        for r in records:
            owner = (r.owner or "").strip()
            if "," in owner:
                p = owner.split(",", 1)
                first, last = p[1].strip().title(), p[0].strip().title()
            else:
                p = owner.split()
                first = p[0].title() if p else ""
                last = " ".join(p[1:]).title() if len(p) > 1 else ""
            writer.writerow({
                "First Name": first, "Last Name": last,
                "Mailing Address": r.mail_address, "Mailing City": r.mail_city,
                "Mailing State": r.mail_state, "Mailing Zip": r.mail_zip,
                "Property Address": r.prop_address, "Property City": r.prop_city,
                "Property State": r.prop_state, "Property Zip": r.prop_zip,
            })
    log.info("Skip trace CSV written: %s (%d records)", skip_path, len(records))


def _fc_split_address(raw: str) -> tuple:
    """Split an FC-grid address ('STREET, CITY, TX 78201') into
    (street, city, zip). The grid puts state+zip in one comma segment,
    which ClerkScraper._parse_address mis-handles."""
    raw = (raw or "").strip()
    if not raw or raw.upper() in ("N/A", "NA"):
        return "", "", ""
    m = re.match(r"^(.*?),\s*(.*?),?\s*TX\.?\s*(\d{5})?(?:-\d{4})?\s*$", raw, re.I)
    if m:
        return m.group(1).strip(), m.group(2).strip().rstrip(","), (m.group(3) or "")
    return raw, "", ""


def carry_cancelled(records: list) -> list:
    """Detect cancelled foreclosure sales by disappearance.

    Bexar removes a posting from the GIS/FC feeds when a sale is pulled.
    A foreclosure present in the previous run but missing today, whose
    auction date had NOT yet passed when it vanished, is carried forward
    for 21 days with status CANCELLED. One that vanishes after its auction
    date is presumed sold and dropped."""
    KEEP_DAYS = 21
    prev_path = _repo_base() / "data" / "records.json"
    if not prev_path.exists():
        return records
    try:
        prev = json.loads(prev_path.read_text(encoding="utf-8")).get("records", [])
    except Exception:
        return records
    today = datetime.now().date()
    current = {r.rid for r in records if r.rid}
    carried = []
    for pr in prev:
        rid = pr.get("rid")
        if not rid or rid in current:
            continue
        if not str(pr.get("doc_type", "")).startswith("FORECLOSURE"):
            continue
        try:
            auct = datetime.strptime(str(pr.get("auction_date", ""))[:10], "%Y-%m-%d").date()
        except Exception:
            continue
        try:
            first_missing = datetime.strptime(str(pr.get("cancelled_date", ""))[:10], "%Y-%m-%d").date()
        except Exception:
            first_missing = today
        if (today - first_missing).days > KEEP_DAYS:
            continue
        if auct < first_missing:
            continue  # vanished after sale day -> presumed sold, not cancelled
        rec = LeadRecord(
            doc_num=str(pr.get("doc_num", "")),
            doc_type=str(pr.get("doc_type", "")),
            cat=str(pr.get("cat_code") or pr.get("cat") or ""),
            cat_label=str(pr.get("cat_label", "")),
            filed=str(pr.get("filed", "")),
            owner=str(pr.get("owner", "")),
            grantee=str(pr.get("grantee", "")),
            amount=float(pr.get("amount") or 0),
            legal=str(pr.get("legal", "")),
            prop_address=str(pr.get("prop_address", "")),
            prop_city=str(pr.get("prop_city", "")),
            prop_state=str(pr.get("prop_state", "") or STATE),
            prop_zip=str(pr.get("prop_zip", "")),
            mail_address=str(pr.get("mail_address", "")),
            mail_city=str(pr.get("mail_city", "")),
            mail_state=str(pr.get("mail_state", "") or STATE),
            mail_zip=str(pr.get("mail_zip", "")),
            clerk_url=str(pr.get("clerk_url", "")),
        )
        rec.rid = rid
        rec.content_hash = str(pr.get("content_hash", ""))
        rec.status = "CANCELLED"
        rec.first_seen = str(pr.get("first_seen", ""))
        rec.auction_date = str(pr.get("auction_date", ""))
        rec.cancelled_date = first_missing.isoformat()
        rec.score = int(pr.get("score") or 0)
        flags = [f for f in (pr.get("flags") or []) if f and f != "Sale cancelled"]
        rec.flags = flags + ["Sale cancelled"]
        carried.append(rec)
    if carried:
        log.info("Cancelled foreclosures carried forward: %d", len(carried))
    return records + carried


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="Bexar County lead scraper")
    parser.add_argument("--days", type=int, default=LOOKBACK_DAYS)
    parser.add_argument("--probate-days", type=int, default=PROBATE_LOOKBACK_DAYS)
    parser.add_argument("--skip-parcel", action="store_true")
    parser.add_argument("--skip-bcad", action="store_true")
    args = parser.parse_args()
    end = datetime.now()
    start = end - timedelta(days=args.days)
    probate_start = end - timedelta(days=args.probate_days)
    log.info("=" * 60)
    log.info("Bexar County Motivated Seller Lead Scraper")
    log.info("Lookback default=%dd  probate=%dd", args.days, args.probate_days)
    log.info("=" * 60)
    log.info("Range: default %s->%s | probate %s->%s",
             start.strftime("%m/%d/%Y"), end.strftime("%m/%d/%Y"),
             probate_start.strftime("%m/%d/%Y"), end.strftime("%m/%d/%Y"))
    scraper = ClerkScraper(start, end, probate_start)
    records = scraper.run()
    gis_recs = fetch_foreclosure_gis(start, end)
    # Attach the actual viewable filing (/doc/<id>) to GIS records via the FC
    # posting index: match by posting doc number first, then by street address.
    # Never ship a recorder quickSearch link for these - posting numbers are
    # not RP instruments, so that search returns "No Results Found".
    fc = getattr(scraper, "fc_index", None) or {"by_docnum": {}, "by_addr": {}}
    fc_hits = 0
    for r in gis_recs:
        entry = fc["by_docnum"].get(r.doc_num)
        if not entry and r.prop_address:
            num, core = _addr_key(r.prop_address.split(",")[0])
            if num and core:
                entry = fc["by_addr"].get(f"{num} {core}")
        if entry:
            r.clerk_url = entry["url"]
            if entry.get("sale"):
                r.auction_date = entry["sale"]
            fc_hits += 1
        else:
            r.clerk_url = "https://maps.bexar.org/foreclosures/"
    log.info("FC deep links: %d/%d GIS records matched to viewable filings",
             fc_hits, len(gis_recs))
    # The GIS feed lags the clerk by weeks for next-month sales, so promote
    # FC postings it does not carry yet (future sale date only) to records.
    # Owner + mailing address are filled by the address-reverse parcel pass.
    today_s = datetime.now().strftime("%Y-%m-%d")
    gis_docnums = {r.doc_num for r in gis_recs if r.doc_num}
    fc_new = 0
    for dn, e in fc["by_docnum"].items():
        if dn in gis_docnums:
            continue
        sale = e.get("sale") or ""
        if len(sale) != 10 or sale < today_s:
            continue
        street, fc_city, fc_zip = _fc_split_address(e.get("address") or "")
        rec = LeadRecord(
            doc_num=dn,
            doc_type="FORECLOSURE_POSTING",
            cat="FC",
            cat_label="Foreclosure Notice (Posting)",
            filed=e.get("recorded") or "",
            prop_address=street,
            prop_city=fc_city,
            prop_state=STATE,
            prop_zip=fc_zip,
            clerk_url=e["url"],
        )
        rec.auction_date = sale
        gis_recs.append(rec)
        fc_new += 1
    log.info("FC postings ahead of the GIS feed added as records: %d", fc_new)
    existing = {r.prop_address.upper() for r in records if r.prop_address}
    for r in gis_recs:
        if r.prop_address.upper() not in existing:
            records.append(r)
    if not args.skip_parcel:
        enrich_parcels(records, use_bcad=not args.skip_bcad)
    detect_changes(records)
    score_records(records, start)
    records = carry_cancelled(records)
    records.sort(key=lambda r: (r.status != "NEW", -r.score))
    if not records:
        log.warning("No records found. Writing empty output files.")
    else:
        log.info("Total after dedup + enrichment: %d", len(records))
    write_outputs(records, start, end)
    pro_count = sum(1 for r in records if r.cat == "PRO")
    pro_with_addr = sum(1 for r in records if r.cat == "PRO" and r.prop_address)
    log.info("=" * 60)
    log.info("SUMMARY")
    log.info("  Total records  : %d", len(records))
    log.info("  With address   : %d", sum(1 for r in records if r.prop_address))
    log.info("  Probates       : %d (%d with address)", pro_count, pro_with_addr)
    log.info("  Score >= 70    : %d", sum(1 for r in records if r.score >= 70))
    log.info("  Score >= 50    : %d", sum(1 for r in records if r.score >= 50))


if __name__ == "__main__":
    main()
