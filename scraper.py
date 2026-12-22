#!/usr/bin/env python3
"""
Magnolia Storage - Competitor Price Scraper (v2)
Runs daily via GitHub Actions to update data.json with current competitor pricing.
Uses only Python stdlib (no pip dependencies needed).

v2 fixes (July 2026 audit):
1. CARD SEGMENTATION: prices are matched only within their own unit card
   (text between one dimension and the next), never across card boundaries.
   The old fixed-width regex windows let a size grab its neighbor's price.
2. PARKING FILTER: Public Storage listings for uncovered RV/boat/vehicle
   parking are excluded. Previously a 10x30 uncovered parking space ($52)
   was recorded as an enclosed 10x30 unit.
3. MAPPING FIXES: PS 8x14 now maps to 10x10 equivalent.
4. HONEST FRESHNESS: each competitor now carries scrapeStatus
   ("ok" | "blocked" | "failed") and lastVerified (only updated on a
   successful scrape). A daily run that gets blocked no longer masquerades
   as fresh data. The dashboard reads these fields to show stale badges.
"""

import json
import re
import os
import sys
from datetime import datetime, timezone
from urllib.request import urlopen, Request
from urllib.parse import quote

# Some competitor sites block datacenter/CI IPs at the network level (TCP reset),
# which no header or headless browser can beat. For those hosts only, route the
# request through a residential scraping API when a key is configured. The key is
# read from the SCRAPER_API_KEY env var (a GitHub Actions secret), never hardcoded.
SCRAPER_API_KEY = os.environ.get("SCRAPER_API_KEY", "").strip()
PROXY_HOSTS = ("montgomeryss.com",)

# Set on the frequent intra-day runs so they skip PROXY_HOSTS and cost nothing.
SKIP_PROXY_HOSTS = os.environ.get("SKIP_PROXY_HOSTS", "").strip() not in ("", "0", "false")

# --- Plausibility checks -----------------------------------------------------
# Every scrape used to come back "ok" whether the number was right or not, so a
# 10x15 sat 40% below reality for days behind a green status. These do not block
# or rewrite anything; they attach a flag the dashboard can show, because a wrong
# number that announces itself is worth far more than a silent one.

JUMP_PCT = 0.25       # run-over-run move that deserves a second look
LOW_MULT = 0.55       # below this share of the peer median for the size
HIGH_MULT = 1.80      # above this multiple of the peer median


def _median(vals):
    v = sorted(vals)
    n = len(v)
    if not n:
        return None
    return v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2


def flag_pricing(competitors):
    """
    Attach `flags` per competitor: sizes whose value moved sharply since the last
    run, or that sit far off the median of everyone else selling that size.
    Returns a flat list of human-readable strings for the run log.
    """
    by_size = {s: [] for s in SIZES}
    for c in competitors:
        if c.get("scrapeStatus") == "n/a":
            continue
        for s in SIZES:
            v = (c.get("pricing") or {}).get(s)
            if v is not None:
                by_size[s].append((c["name"], v))

    notes = []
    for c in competitors:
        if c.get("scrapeStatus") == "n/a":
            continue
        flags = {}
        prev = c.get("_prevPricing") or {}
        for s in SIZES:
            v = (c.get("pricing") or {}).get(s)
            if v is None:
                continue
            reasons = []

            p = prev.get(s)
            if p:
                delta = (v - p) / p
                if abs(delta) >= JUMP_PCT:
                    reasons.append(f"moved {delta:+.0%} since last run (was ${p})")

            peers = [x for n, x in by_size[s] if n != c["name"]]
            med = _median(peers)
            if med and len(peers) >= 2:
                if v < med * LOW_MULT:
                    reasons.append(f"{1 - v / med:.0%} below the ${med:.0f} median for {s}")
                elif v > med * HIGH_MULT:
                    reasons.append(f"{v / med - 1:.0%} above the ${med:.0f} median for {s}")

            if reasons:
                flags[s] = reasons
                notes.append(f"  {c['name']} {s} ${v}: " + "; ".join(reasons))

        if flags:
            c["flags"] = flags
        else:
            c.pop("flags", None)
        c.pop("_prevPricing", None)
    return notes


def _via_scraper_api(url, premium=True, render=True):
    """
    Wrap a target URL in a ScraperAPI request. `premium=true` uses residential
    IPs — required for hosts (like Montgomery) that reset connections from
    datacenter IPs, which ScraperAPI's default proxy pool also uses.
    Both flags cost credits, so callers that only need a plain HTML body from a
    blocked host (Public Storage) start with premium=False/render=False.
    """
    return ("https://api.scraperapi.com/?api_key=" + SCRAPER_API_KEY
            + ("&premium=true" if premium else "")
            + "&country_code=us"
            + ("&render=true" if render else "")
            + "&url=" + quote(url, safe=""))

SIZES = ["5x10", "10x10", "10x15", "10x20", "10x30"]

# Text that marks a listing as vehicle parking, not an enclosed unit.
# "Uncovered" marks true parking spaces. Enclosed drive-up units that allow
# vehicle parking inside are legitimate units and must NOT be excluded.
PARKING_RE = re.compile(r"uncovered|parking\s*space\s*only", re.I)

# --- Helpers -----------------------------------------------------------------

def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


# Proxied (credit-costing) hosts are refetched once their data is this old.
PROXY_REFRESH_HOURS = 20


def hours_since(stamp):
    """Hours since a 'YYYY-MM-DD HH:MM UTC' stamp; infinity if missing/bad."""
    try:
        t = datetime.strptime(stamp, "%Y-%m-%d %H:%M UTC").replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - t).total_seconds() / 3600
    except Exception:
        return float("inf")


USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36")


def ensure_playwright():
    """
    Make headless Chromium available in the CI runner without editing the
    workflow: install the playwright package if missing, then fetch the
    Chromium binary. Best-effort — if anything fails, fetch() falls back to a
    plain HTTP GET, so the scraper still runs (just without JS rendering).
    """
    import subprocess
    try:
        import playwright  # noqa: F401
    except Exception:
        print("Bootstrapping Playwright (pip install)...")
        try:
            subprocess.run([sys.executable, "-m", "pip", "install", "playwright"],
                           check=True, capture_output=True)
        except Exception as e:
            print(f"  NOTE: pip install playwright failed: {e}")
            return False
    try:
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium"],
                       check=False, capture_output=True)
    except Exception as e:
        print(f"  NOTE: chromium install skipped: {e}")
    return True


def _fetch_static(url, timeout=30):
    """Plain HTTP GET (no JavaScript). Fallback when Playwright is unavailable."""
    req = Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except Exception as e:
        print(f"  WARNING: static fetch failed for {url}: {e}")
        return None


def _reveal_units(page):
    """
    Some sites (e.g. SmartStop) hide unit pricing behind 'Show ... Units' /
    'View all' toggles that only populate the DOM once clicked. Click any such
    controls so the prices render into the HTML we parse. Best-effort; never
    raises.
    """
    try:
        toggles = page.get_by_text(
            re.compile(r"show\s+.*units|view\s+all\s+units|see\s+prices|show\s+units", re.I)
        )
        for i in range(min(toggles.count(), 12)):
            try:
                toggles.nth(i).click(timeout=2500)
                page.wait_for_timeout(400)
            except Exception:
                pass
    except Exception:
        pass


def fetch(url, timeout=45):
    """
    Fetch fully-rendered HTML using headless Chromium so JavaScript-rendered
    prices (SmartStop, Public Storage, Lockaway, etc.) actually appear.
    Falls back to a plain HTTP GET if Playwright isn't installed.
    """
    # Hosts that block CI IPs: route through the residential scraping API (if a
    # key is set). Their prices are server-rendered, so no JS render is needed.
    if SCRAPER_API_KEY and any(h in url for h in PROXY_HOSTS):
        print("  routing via ScraperAPI (residential IP + JS render)")
        html = _fetch_static(_via_scraper_api(url), timeout=120)
        if html:
            return html
        # ScraperAPI throws occasional 500s. Retry once without JS render
        # (Montgomery's prices are server-rendered), which is also cheaper.
        print("  NOTE: ScraperAPI fetch empty; retrying once without render")
        html = _fetch_static(_via_scraper_api(url, render=False), timeout=120)
        if html:
            return html
        print("  NOTE: ScraperAPI retry empty; falling back to direct")

    try:
        from playwright.sync_api import sync_playwright
    except Exception:
        print("  NOTE: Playwright unavailable, using static fetch")
        return _fetch_static(url, timeout)

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(args=["--no-sandbox", "--disable-dev-shm-usage"])
            page = browser.new_page(user_agent=USER_AGENT)
            try:
                page.goto(url, wait_until="domcontentloaded", timeout=timeout * 1000)
                try:
                    page.wait_for_load_state("networkidle", timeout=15000)
                except Exception:
                    pass  # networkidle can time out on chatty pages; keep going
                _reveal_units(page)
                page.wait_for_timeout(2000)  # let late price widgets settle
                html = page.content()
            finally:
                browser.close()
            return html
    except Exception as e:
        print(f"  WARNING: Playwright fetch failed for {url}: {e}; trying static")
        return _fetch_static(url, timeout)


def fetch_resilient(url, marker, timeout=45):
    """
    Fetch a page that must contain `marker` to be usable, trying progressively
    more expensive routes and stopping at the first one that works:

      1. plain HTTP GET        (free, works when the host isn't blocking us)
      2. headless Chromium     (free, handles JS-rendered markup)
      3. ScraperAPI standard   (1 credit, new IP)
      4. ScraperAPI premium    (residential IP, last resort)

    Public Storage serves its prices in the raw HTML, so step 1 usually wins;
    the later steps only fire when the host starts refusing the CI runner,
    which is what silently stalled both PS listings for eleven days.
    """
    attempts = [("static", lambda: _fetch_static(url, timeout)),
                ("headless Chromium", lambda: fetch(url, timeout))]
    if SCRAPER_API_KEY:
        attempts.append(("ScraperAPI standard",
                         lambda: _fetch_static(_via_scraper_api(url, premium=False, render=False), 90)))
        attempts.append(("ScraperAPI premium",
                         lambda: _fetch_static(_via_scraper_api(url, premium=True, render=False), 120)))

    for label, attempt in attempts:
        try:
            html = attempt()
        except Exception as e:
            print(f"  {label} fetch raised: {e}")
            continue
        if html and marker in html:
            print(f"  fetched via {label} ({len(html)} bytes)")
            return html
        print(f"  {label} fetch unusable (marker '{marker}' missing)")
    return None


def strip_tags(html):
    """Crude HTML-to-text so card segmentation follows what a human sees."""
    text = re.sub(r"<script[\s\S]*?</script>", " ", html, flags=re.I)
    text = re.sub(r"<style[\s\S]*?</style>", " ", text, flags=re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"&nbsp;|&#160;", " ", text)
    text = re.sub(r"&#0?39;|&apos;|&rsquo;", "'", text)
    text = re.sub(r"&amp;", "&", text)
    return re.sub(r"\s+", " ", text)


DIM_RE = re.compile(r"(\d{1,2})\s*'?\s*[xX\u00d7]\s*(\d{1,2})\s*'?")


def segment_cards(html):
    """
    Split page text into per-unit 'cards'. Each card runs from one dimension
    occurrence to the next, so prices can never bleed between cards.
    Returns a list of (norm_size_key, card_text, prefix_text).
    """
    text = strip_tags(html)
    hits = [(m.start(), int(m.group(1)), int(m.group(2))) for m in DIM_RE.finditer(text)]
    cards = []
    for i, (pos, a, b) in enumerate(hits):
        end = hits[i + 1][0] if i + 1 < len(hits) else min(len(text), pos + 400)
        prev_end = hits[i - 1][0] if i > 0 else 0
        prefix = text[max(prev_end, pos - 200):pos]
        lo, hi = sorted((a, b))
        cards.append((f"{lo}x{hi}", text[pos:end], prefix))
    return cards


def card_prices(card_text):
    """All whole-dollar prices in a card, low to high."""
    vals = [round(float(p)) for p in re.findall(r"\$\s*(\d+(?:\.\d{1,2})?)", card_text)]
    return sorted(v for v in vals if v > 1)  # ignore the $1 promo figure


def empty_pricing():
    return {s: None for s in SIZES}


def keep_lowest(size_prices, key, val):
    if key not in size_prices or val < size_prices[key]:
        size_prices[key] = val


# --- Scrapers ----------------------------------------------------------------
# Each scraper returns (pricing_dict, status) where status is "ok"|"blocked"|"failed".

LOCKAWAY_DRIVEUP_RE = re.compile(r"Drive-Up", re.I)
LOCKAWAY_CLIMATE_RE = re.compile(r"Climate\s*Controlled", re.I)
LOCKAWAY_STARTING_RE = re.compile(r"Starting\s*at\s*\$\s*(\d+(?:\.\d{1,2})?)", re.I)
LOCKAWAY_INSTORE_RE = re.compile(r"In[-\s]?Store\s*\$", re.I)
LOCKAWAY_PROMO_RE = re.compile(r"Promo\s*Rate", re.I)

# 12x30 used to stand in for a 10x30 here. It should not: that card is a 360 sq ft
# bay with a 14' tall door and a power outlet, an RV/boat bay rather than a storage
# unit, and quoting it as a 10x30 compared a vehicle bay against our drive-up 10x30.
# As of 2026-11-09 Lockaway also lists a regular drive-up 10x30 (multi-door, no tall
# door, "Starting at $209"), which counts; its climate 10x30 is still dropped. The
# 8-foot-wide sizes are climate too.
LOCKAWAY_MAP = {"5x10": "5x10", "10x10": "10x10", "10x15": "10x15",
                "10x20": "10x20", "10x30": "10x30"}


def scrape_lockaway(url):
    """
    Lockaway: several cards per size. Only DRIVE-UP cards are comparable to our
    units, so climate-controlled interior cards are skipped rather than being
    allowed to win on price (a climate 10x15 promo at $83 was being reported as
    the 10x15 drive-up rate).

    Lockaway lists a cheaper "15 x 10" alongside the "10 x 15". Both are 150
    sq ft drive-up units, so orientation is ignored and either can win.

    Cards are ranked by REGULAR rate, not by the lowest number on the card. Some
    cards carry a "40% off 4 months" teaser and some do not, so ranking by lowest
    advertised figure compared a promo against a full rate and picked the promo:
    a 10x15 read as $70 when both drive-up 10x15 cards settle at $117/mo once the
    teaser lapses. Regular is the rate a tenant actually pays, so it decides the
    winner and it is what `pricing` reports; the teaser is kept in pricingFull.
    """
    html = fetch(url)
    if html is None:
        return None, "failed"
    if "$" not in html:
        return None, "blocked"

    size_prices = {}
    size_full = {}
    for key, card, prefix in segment_cards(html):
        mapped = LOCKAWAY_MAP.get(key)
        if not mapped:
            continue
        if LOCKAWAY_CLIMATE_RE.search(card) or not LOCKAWAY_DRIVEUP_RE.search(card):
            continue
        prices = card_prices(card)
        if not prices:
            continue
        promo, regular = prices[0], prices[-1]
        # Some cards show "In-Store $195 Starting at $146" with no teaser. $146 is
        # Lockaway's standing online rate (no expiry), not a promo; taking the
        # in-store figure made 10x20 flap between $146 and $195 day to day as the
        # site swapped card formats. Report the online rate, matching the note.
        starting = LOCKAWAY_STARTING_RE.search(card)
        if starting and LOCKAWAY_INSTORE_RE.search(card) and not LOCKAWAY_PROMO_RE.search(card):
            regular, promo = round(float(starting.group(1))), None
        # 2026-12-14: on a tie in regular rate, keep the card that has a promo.
        # 10x20 had "In-Store $195 / Starting at $146" (no promo) and a multi-door
        # "Online $146 / Promo Rate $88"; first-seen won, so the $88 promo was lost.
        tie_with_promo = (mapped in size_prices and regular == size_prices[mapped]
                          and promo is not None and size_full[mapped]["promo"] is None)
        if mapped not in size_prices or regular < size_prices[mapped] or tie_with_promo:
            size_prices[mapped] = regular
            size_full[mapped] = {"regular": regular, "promo": promo}

    pricing = empty_pricing()
    pricing.update({s: p for s, p in size_prices.items() if s in pricing})
    return {"pricing": pricing, "pricingFull": size_full}, "ok"


# PS labels some units with half-foot dimensions ("7.5'x14'", "12.5'x25'"). The
# dimension groups must accept a decimal or those listings never match at all --
# FM 1488's 7.5x14 drive-up (105 sq ft, a real 10x10 comparable at $55 online)
# was being dropped silently, leaving that size blank on the dashboard.
PS_UNIT_RE = re.compile(
    r"Unit Size\s*(\d{1,2}(?:\.\d)?)\s*'?\s*x\s*(\d{1,2}(?:\.\d)?)\s*'?\s*Online price\s*\$\s*(\d+(?:\.\d{1,2})?)")
PS_INSTORE_RE = re.compile(r"In[-\s]?Store Rent\s*\$\s*(\d+(?:\.\d{1,2})?)", re.I)
PS_CLIMATE_RE = re.compile(r"climate\s*controlled", re.I)
# Open-air spaces are never units, whatever else the card says.
PS_OPEN_PARKING_RE = re.compile(r"uncovered|parking\s*space\s*only", re.I)
# A vehicle tag alone does NOT disqualify a listing: PS tags enclosed drive-up
# units "RV, Boat, Or Vehicle" too, and the old filter dropped them on that tag
# alone -- hiding FM 2978's enclosed 10x30 at $250 in-store, a real comparable.
# Treat a vehicle tag as parking only when the card is not marked Enclosed.
PS_VEHICLE_RE = re.compile(r"RV,\s*Boat,\s*or\s*Vehicle|Vehicle\s*Parking|Parking\s*\d", re.I)
PS_ENCLOSED_RE = re.compile(r"\bEnclosed\b", re.I)
# "Bay Door" cards are tall-door RV/boat bays (FM 2978's 10x30, FM 1488's 10x42),
# the same product as Lockaway's 14'-door 12x30 that LOCKAWAY_MAP already drops.
# Excluding both keeps the 10x30 comparison consistent: rollup-door units only.
PS_BAY_DOOR_RE = re.compile(r"\bBay\s*Door\b", re.I)

# Public Storage sells odd dimensions (5x9, 7x19, 10x19, 15x14...). Map each to
# the nearest Magnolia size by floor area instead of maintaining an endless
# lookup table that goes stale every time PS relabels a unit. Gaps between the
# bands (e.g. 5x14 = 70 sq ft) are deliberately left unmapped rather than being
# forced into a size they do not really compare to.
PS_AREA_BANDS = [("5x10", 40, 62), ("10x10", 85, 115),
                 ("10x15", 130, 170), ("10x20", 180, 225), ("10x30", 270, 330)]


def ps_size_key(a, b):
    """Nearest tracked size by floor area. Accepts half-foot dimensions."""
    lo, hi = sorted((float(a), float(b)))
    if lo < 5 or lo > 15:
        return None
    area = lo * hi
    for size, low, high in PS_AREA_BANDS:
        if low <= area <= high:
            return size
    return None


def scrape_public_storage(url, facility_name):
    """
    Public Storage: each unit block starts with "Unit Size N'xM' Online price
    $X" and carries its feature list plus the "In-Store Rent $Y" regular rate.
    Prices are server-rendered, so this parses the raw HTML and never depends
    on a JS render.

    Only DRIVE-UP enclosed units are recorded — climate-controlled interior
    units and uncovered RV/boat parking are different products and were
    previously being mixed into the same size buckets (both PS listings had
    climate rates masquerading as drive-up comparisons).
    """
    html = fetch_resilient(url, "Online price")
    if html is None:
        return None, "failed"

    text = strip_tags(html)
    matches = list(PS_UNIT_RE.finditer(text))
    if not matches:
        return None, "blocked"

    size_prices = {}
    size_full = {}
    # Exact-dimension units (a real 10'x15') always beat area-band stand-ins
    # (a 7'x19' at 133 sq ft). Without this a cheaper odd-shaped unit won the
    # size and FM 1488's 10x15 read $92 while its actual 10x15 was $126.
    exact_sizes = set()
    for i, m in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else min(len(text), m.end() + 900)
        block = text[m.start():end]
        if PS_OPEN_PARKING_RE.search(block):
            continue  # open-air space, never a unit
        if PS_VEHICLE_RE.search(block) and not PS_ENCLOSED_RE.search(block):
            continue  # vehicle space that is not an enclosed unit
        if PS_BAY_DOOR_RE.search(block):
            continue  # RV/boat bay, not a storage unit
        if PS_CLIMATE_RE.search(block):
            continue  # interior climate unit, not comparable to our drive-up
        if "Drive up access" not in block:
            continue
        mapped = ps_size_key(m.group(1), m.group(2))
        if not mapped:
            continue
        lo, hi = sorted((float(m.group(1)), float(m.group(2))))
        is_exact = f"{lo:g}x{hi:g}" == mapped
        online = round(float(m.group(3)))
        mi = PS_INSTORE_RE.search(block)
        regular = round(float(mi.group(1))) if mi else online
        # Rank by regular rate, not the promo. PS discounts vary card to card,
        # so the cheapest advertised figure is not the cheapest unit to rent.
        if mapped in exact_sizes and not is_exact:
            continue  # a true-size unit already holds this slot
        if (mapped not in size_prices
                or (is_exact and mapped not in exact_sizes)
                or regular < size_prices[mapped]):
            size_prices[mapped] = regular
            size_full[mapped] = {"regular": regular, "promo": online,
                                 "unit": f"{m.group(1)}x{m.group(2)}"}
            if is_exact:
                exact_sizes.add(mapped)

    pricing = empty_pricing()
    pricing.update({s: p for s, p in size_prices.items() if s in pricing})
    return {"pricing": pricing, "pricingFull": size_full, "verifiedEmpty": not size_prices}, "ok"


def _extract_json_data(html):
    """Pull the `window.JSON_DATA = {...}` object out of SmartStop's HTML via a
    balanced-brace scan (the object is deeply nested, so regex won't do)."""
    m = re.search(r"window\.JSON_DATA\s*=\s*", html)
    if not m:
        return None
    start = html.find("{", m.end())
    if start == -1:
        return None
    depth = 0
    in_str = False
    esc = False
    for i in range(start, len(html)):
        ch = html[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(html[start:i + 1])
                    except Exception:
                        return None
    return None


SMARTSTOP_UNITS_API = ("https://smartstopselfstorage.com/umbraco/rhythm/locationsapi/"
                       "GetUnits?facilityIds={fid}&culture=en-US")
SMARTSTOP_FACILITY_ID = "1100006149"   # 32620 FM 2978, Magnolia (store code 6149)
SMARTSTOP_FID_RE = re.compile(r'"locationIds"\s*:\s*\[\s*(\d+)')
SMARTSTOP_DRIVEUP_RE = re.compile(r"drive-?up", re.I)


def scrape_smartstop(url):
    """
    SmartStop renders an empty units array in the initial HTML and fills it in
    from an Umbraco endpoint after load, which is why scraping the page (with or
    without a JS render) always came back with nothing and the facility looked
    like it had no online inventory.

    This calls that endpoint directly. It needs no browser, returns clean JSON
    with both the web rate and the in-store rate, and flags each unit's features
    so DRIVE-UP units can be separated from climate-controlled interior ones.
    """
    facility_id = SMARTSTOP_FACILITY_ID
    page = _fetch_static(url, 30)
    if page:
        m = SMARTSTOP_FID_RE.search(page)
        if m:
            facility_id = m.group(1)

    raw = _fetch_static(SMARTSTOP_UNITS_API.format(fid=facility_id), 45)
    if not raw:
        return None, "failed"
    try:
        units = json.loads(raw)
    except Exception as e:
        print(f"  WARNING: SmartStop units API did not return JSON: {e}")
        return None, "failed"
    if not isinstance(units, list):
        return None, "failed"

    size_prices, size_full = {}, {}
    for u in units:
        if not isinstance(u, dict):
            continue
        features = " ".join(str(f.get("name", "")) for f in (u.get("features") or [])
                            if isinstance(f, dict))
        if not SMARTSTOP_DRIVEUP_RE.search(features):
            continue  # climate interior / wine storage, not comparable
        w, l = u.get("width"), u.get("length")
        if w is None or l is None:
            continue
        if float(w) != int(float(w)) or float(l) != int(float(l)):
            continue  # half-foot sizes (7.5x10) have no equivalent here
        lo, hi = sorted((int(float(w)), int(float(l))))
        key = f"{lo}x{hi}"
        if key not in SIZES:
            continue
        web = u.get("webRateIncludingDiscount") or u.get("webRate")
        store = u.get("storeRate") or web
        if web is None:
            continue
        web, store = round(float(web)), round(float(store))
        # Rank and report on the in-store (regular) rate. SmartStop's web rate is
        # a ~50% promo that lapses, so it is not what a tenant ends up paying.
        if key not in size_prices or store < size_prices[key]:
            size_prices[key] = store
            size_full[key] = {"regular": store, "promo": web}

    pricing = empty_pricing()
    pricing.update(size_prices)
    # An empty list is a real "call for availability" state, not a failure.
    return {"pricing": pricing, "pricingFull": size_full}, "ok"


HONEA_CLIMATE_RE = re.compile(r"climate", re.I)


def scrape_honea_egypt(url):
    """
    Honea Egypt: '$82.00/month' near dimensions; reversed dims normalized.

    Climate interior cards are skipped, the same rule every other competitor gets.
    Honea is a 3-story all-climate building, so in practice this leaves them with
    no comparable inventory and they read as an honest blank. Before the filter
    their climate rates (a 10x15 at $181.50, a 10x30 at $450) were flowing into a
    drive-up comparison and inflating the market.

    Honea only lists units it currently has available, so a run that finds
    priced units but none in a size we track is a real "sold out of everything
    comparable" state, not a parse failure. Report that as verifiedEmpty so the
    caller records honest nulls; without it, a sold-out facility trips the
    keep-old-data branch and reads "failed" forever while the dashboard keeps
    advertising rates nobody can actually rent.
    """
    html = fetch(url)
    if html is None:
        return None, "failed"
    if "$" not in html:
        return None, "blocked"

    size_prices = {}
    saw_priced_unit = False
    for key, card, prefix in segment_cards(html):
        m = re.search(r"\$\s*(\d+(?:\.\d{1,2})?)\s*/?\s*month", card, re.I)
        if not m:
            continue
        saw_priced_unit = True  # listing rendered; this size just isn't tracked
        if HONEA_CLIMATE_RE.search(card):
            continue  # climate interior, not comparable to our drive-up
        if key not in SIZES:
            continue
        keep_lowest(size_prices, key, round(float(m.group(1))))

    pricing = empty_pricing()
    pricing.update(size_prices)
    return {"pricing": pricing,
            "pricingFull": {s: {"regular": p, "promo": None} for s, p in size_prices.items()},
            "verifiedEmpty": saw_priced_unit and not size_prices}, "ok"


# Montgomery unit prices are formatted "$260.00/mo"; its promo banner uses
# "$165/Month" (no cents, and typographic primes in "10' x 20'" that the
# dimension regex misses, so the promo bled into the last unit's card). Match
# ONLY the "/mo" unit format to exclude the promo ("mo\b" never matches "Month").
# 2026-11-03: the site now renders unit prices without cents ("$ 55 /mo"), so the
# cents-only pattern parsed zero prices and Montgomery read "failed" from Oct 27.
# Cents are now optional.
MONTGOMERY_PRICE_RE = re.compile(r"\$\s*(\d+(?:\.\d{2})?)\s*/\s*mo\b", re.I)
# Climate cards read "Climate Controled" (sic) and "Climate/Temp"; non-climate
# cards read "Non-Climate". Drop climate cards so a sold-out non-climate size
# can't be filled by a climate rate.
MONTGOMERY_CLIMATE_RE = re.compile(r"Climate\s*Control|Climate\s*/\s*Temp", re.I)


def scrape_montgomery(url):
    """Montgomery: climate and non-climate; keep cheapest (non-climate) per size."""
    html = fetch(url)
    if html is None:
        return None, "failed"
    if "$" not in html:
        return None, "blocked"

    size_prices = {}
    for key, card, prefix in segment_cards(html):
        if key not in SIZES:
            continue
        if MONTGOMERY_CLIMATE_RE.search(card):
            continue  # climate interior, not comparable to our drive-up
        prices = sorted(round(float(p)) for p in MONTGOMERY_PRICE_RE.findall(card))
        if prices:
            keep_lowest(size_prices, key, prices[0])

    pricing = empty_pricing()
    pricing.update(size_prices)
    return {"pricing": pricing, "pricingFull": {s: {"regular": p, "promo": None} for s, p in size_prices.items()}}, "ok"


def scrape_woodlands_sao(url):
    """
    Woodlands SAO: each card shows promo and regular prices. Rule: use the
    REGULAR price (highest within the card); across multiple cards of the
    same size, use the cheapest regular.
    """
    html = fetch(url)
    if html is None:
        return None, "failed"
    if "$" not in html:
        return None, "blocked"

    woodlands_map = {
        "10x10": "10x10", "10x12": "10x10",
        "10x20": "10x20",
        "10x30": "10x30", "12x30": "10x30",
    }
    size_prices = {}
    size_full = {}
    for key, card, prefix in segment_cards(html):
        mapped = woodlands_map.get(key)
        if not mapped:
            continue
        prices = card_prices(card)
        if prices:
            regular = prices[-1]  # highest in this card = regular price
            promo = prices[0] if len(prices) > 1 else None
            if mapped not in size_prices or regular < size_prices[mapped]:
                size_prices[mapped] = regular
                size_full[mapped] = {"regular": regular, "promo": promo}

    pricing = empty_pricing()
    pricing.update({s: p for s, p in size_prices.items() if s in pricing})
    return {"pricing": pricing, "pricingFull": size_full}, "ok"


# --- Main --------------------------------------------------------------------

def main():
    print("=" * 60)
    print("Magnolia Storage - Competitor Price Scraper v3 (JS rendering)")
    print(f"Run time: {now_utc()}")
    print("=" * 60)
    ensure_playwright()

    data_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data.json")

    if os.path.exists(data_path):
        with open(data_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    else:
        data = {"lastUpdated": None, "competitors": []}

    scrape_targets = [
        {"name": "Lockaway Storage",
         "url": "https://www.lockaway-storage.com/storage-units/texas/magnolia/lockaway-storage-1488-411002/",
         "scraper": scrape_lockaway,
         "notes": "Drive-up units shown; climate-controlled interior units excluded. Lowest advertised (online) rates shown. 12x30 with 14' tall door is an RV bay, excluded.",
         "promoNote": "Online rate; 40% off first 4 months"},
        {"name": "Public Storage (FM 1488)",
         "url": "https://www.publicstorage.com/self-storage-tx-magnolia/2360.html",
         "scraper": lambda u: scrape_public_storage(u, "Public Storage (FM 1488)"),
         # 2026-11-03: 10x28 was gone and the 10x30 slot was a 12x24 rollup-door unit.
         # 2026-11-29: the 10x28 ($150 in-store) is back and wins the slot, so the note
         # names both candidates instead of only one.
         "notes": "Non-standard sizes; closest drive-up equivalents shown at in-store rent (online price is lower). 10x30 = cheapest rollup-door unit of 270-330 sq ft (10x28 or 12x24, whichever is listed); bay-door bays and uncovered vehicle parking excluded. Admin fee: $29.",
         # PS swaps this facility's web offer every week or two (50% off 4 months in
         # Oct, ~25% off + $1/2nd-month-free on Nov 3, 50% off again Nov 9), so a
         # specific figure here goes stale. Describe the structure; the promo column
         # carries the live online price.
         "promoNote": "Online-only discount for months 1-4 (offer changes often; promo column shows the current online price), then in-store rent; $29 admin fee"},
        {"name": "Public Storage (FM 2978)",
         "url": "https://www.publicstorage.com/self-storage-tx-the-woodlands/5888.html",
         "scraper": lambda u: scrape_public_storage(u, "Public Storage (FM 2978)"),
         # 2026-11-03: a drive-up rollup-door 10x20 was listed and counted.
         # 2026-11-11: it is no longer listed, so this facility reads all-blank again.
         # The labels below are worded to stay true whether or not the 10x20 is
         # listed, so they do not need a rewrite each time it comes and goes.
         # 2026-11-16: a drive-up rollup-door 10x10 ($77 in-store) appeared and the
         # 10x20 ($147) returned, so the note no longer names only the 10x20.
         # 2026-11-30: a drive-up rollup-door 10x15 ($115) appeared too, so the note
         # names no sizes and stays true as units come and go.
         "notes": "Most enclosed units are climate-controlled interior; drive-up rollup-door units are listed at times and count when they are (in-store rent shown). The drive-up 10x25 falls between tracked sizes and the drive-up 10x30 is a bay-door RV/boat bay (both excluded). Admin fee: $29.",
         "promoNote": "Online-only discount (offer changes often), then in-store rent; $29 admin fee"},
        {"name": "SmartStop Self Storage",
         "url": "https://smartstopselfstorage.com/find-storage/tx/magnolia/32620-fm-2978",
         "scraper": scrape_smartstop},
        {"name": "Honea Egypt Self Storage",
         "url": "https://www.honeaegyptselfstorage.com/find-storage.aspx?id=68",
         "scraper": scrape_honea_egypt},
        {"name": "Montgomery Self Storage",
         "url": "https://montgomeryss.com/locations/magnolia-tx/",
         "scraper": scrape_montgomery},
        {"name": "Woodlands Storage & Office",
         "url": "https://www.woodlandssao.com/units",
         "scraper": scrape_woodlands_sao,
         "notes": "Locally owned. 50% off first 3 months promo. Drive-up units with power."},
        {"name": "Storage King USA",
         "url": None,  # RV/boat parking only, no enclosed units
         "scraper": None},
    ]

    existing = {c["name"]: c for c in data.get("competitors", [])}
    changes = []

    for target in scrape_targets:
        name = target["name"]
        entry = existing.setdefault(name, {"name": name, "pricing": empty_pricing()})
        old_pricing = entry.get("pricing", empty_pricing())
        # Display labels are owned here, not hand-edited in data.json, so a stale
        # note ("all units climate-controlled") can't outlive the site it described.
        for k in ("notes", "promoNote"):
            if k in target:
                entry[k] = target[k]

        if target["scraper"] is None:
            print(f"\nSKIP {name} (no enclosed-unit pricing)")
            entry["scrapeStatus"] = "n/a"
            continue

        # Intra-day runs skip the hosts that cost ScraperAPI credits. Montgomery
        # is the only one, it is priced by hand and has not moved in weeks, so
        # refetching it eight times a day buys nothing and burns credits. The
        # 13:00 UTC run is a full scan and picks it up.
        # The skip is gated on data age, not the clock: the workflow used to
        # wait for a 13:00 UTC run that the every-3-hours cron never produces,
        # so Montgomery went unverified from Sep 9 while still reading "ok".
        if (SKIP_PROXY_HOSTS and target["url"]
                and any(h in target["url"] for h in PROXY_HOSTS)
                and hours_since(entry.get("lastVerified")) < PROXY_REFRESH_HOURS):
            print(f"\nSKIP {name} (proxied host, verified {entry.get('lastVerified')})")
            continue

        print(f"\nSCAN {name}...")
        result, status = target["scraper"](target["url"])
        new_pricing = result["pricing"] if result else None
        new_full = result.get("pricingFull", {}) if result else {}

        if status != "ok" or new_pricing is None:
            # Keep old numbers but be HONEST about it: status recorded,
            # lastVerified NOT bumped. The dashboard shows this as stale.
            print(f"  {status.upper()}: keeping previous data, marked as unverified")
            entry["scrapeStatus"] = status
            continue

        all_null = all(v is None for v in new_pricing.values())
        had_data = any(v is not None for v in old_pricing.values())
        if all_null and had_data and not result.get("verifiedEmpty"):
            print("  WARNING: scrape parsed zero prices; keeping old data, marked unverified")
            entry["scrapeStatus"] = "failed"
            continue

        for s in SIZES:
            if old_pricing.get(s) != new_pricing.get(s):
                changes.append(f"  {name} {s}: ${old_pricing.get(s)} -> ${new_pricing.get(s)}")

        entry["_prevPricing"] = dict(old_pricing)
        entry["pricing"] = new_pricing
        entry["pricingFull"] = new_full
        entry["scrapeStatus"] = "ok"
        entry["lastVerified"] = now_utc()
        found = sum(1 for v in new_pricing.values() if v is not None)
        print(f"  OK {name}: {found} prices found")

    data["lastUpdated"] = now_utc()
    data["competitors"] = [existing[t["name"]] for t in scrape_targets if t["name"] in existing]

    flag_notes = flag_pricing(data["competitors"])
    data["flagCount"] = sum(len(c.get("flags", {})) for c in data["competitors"])

    with open(data_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

    # --- Price history: one snapshot per day inside data.json (effective rate per size) ---
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    snapshot = {
        "date": today,
        "my": data.get("myPricing"),
        "facilities": {c["name"]: c.get("pricing") for c in data["competitors"] if c.get("scrapeStatus") != "n/a"},
    }
    snaps = data.setdefault("history", [])
    if snaps and snaps[-1].get("date") == today:
        snaps[-1] = snapshot  # same-day rerun replaces
    else:
        snaps.append(snapshot)
    with open(data_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    print(f"HISTORY: {len(snaps)} snapshot(s), latest {today}")

    print("\n" + "=" * 60)
    if changes:
        print(f"CHANGES: {len(changes)} price change(s) detected:")
        for c in changes:
            print(c)
    else:
        print("NO CHANGES: All prices unchanged")
    if flag_notes:
        print(f"\nFLAGGED: {len(flag_notes)} value(s) worth a look:")
        for n in flag_notes:
            print(n)
    else:
        print("\nFLAGGED: none")
    print(f"SAVED: {data_path}")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
