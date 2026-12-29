#!/usr/bin/env python3
"""Altare bounty worker — always-on read-only scanner.

Scans two public bounty boards every 2 hours and serves the latest
result over HTTP:

  * make.fun public board  — https://make.fun/api/competitions?status=open
    (full board, following next_cursor through every page)
  * Superteam Earn public listings — https://superteam.fun/api/listings

Whitelist rules mirror the existing scanners exactly:
  * make.fun: filters.yaml in ~/workspace/project-100k/makefun_auto_bid/
    (prize >= $20, free entry, deadline > 48h away, posted <= 2h ago,
    automated/objective acceptance, public-repo submission evidence,
    exclusion keywords, < 100 entries when a count is shown)
  * Superteam: superteam.py in ~/workspace/project-100k/bounty-watch/
    (type=bounty, status OPEN, token USDC/USDG, reward >= $250,
    deadline > 72h away, content/video/design work only)

Read-only and honest by design:
  * Never submits, bids, posts, pays, or bypasses a CAPTCHA.
  * Never fabricates results — a failed fetch is logged and reported
    as an error, and the loop retries on the next cycle.
  * No secrets, credentials, or API keys anywhere in this app.
  * Python 3 standard library only — no third-party packages.

Endpoints (binds 0.0.0.0 on $PORT, default 8080):
  GET /health  -> {"status": "ok"}
  GET /status  -> latest scan result as JSON
  GET /        -> small index pointing at /health and /status

State files (under data/ next to this script):
  data/status.json  latest scan result (written atomically)
  data/seen.json    bounty ids already seen (drives the "new" flag)

Usage:
    python3 worker.py            # PORT env var optional, default 8080
"""
import datetime as dt
import http.client
import http.server
import json
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, "data")
STATUS_PATH = os.path.join(DATA_DIR, "status.json")
SEEN_PATH = os.path.join(DATA_DIR, "seen.json")

PORT = int(os.environ.get("PORT", "8080"))
SCAN_INTERVAL_SECONDS = int(os.environ.get("SCAN_INTERVAL_SECONDS", "7200"))
SEEN_RETENTION_DAYS = 30

MAKEFUN_API = "https://make.fun/api/competitions?status=open"
MAKEFUN_UA = "Mozilla/5.0 (makefun-auto-bidder; dry-run scanner)"
SUPERTEAM_API = "https://superteam.fun/api/listings?take=20"
SUPERTEAM_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0 Safari/537.36")
HTTP_TIMEOUT = 30

# --- make.fun whitelist (mirrors filters.yaml) ---------------------------
MF_PRIZE_MIN_USD = 20
MF_ENTRY_FEE_MAX_USD = 0
MF_DEADLINE_MIN_HOURS = 48
MF_POSTED_MAX_HOURS = 2
MF_ENTRY_COUNT_MAX = 100
MF_AUTOMATED_METHODS = ("metric", "automated")
MF_REPO_HARNESS_KINDS = ("program/v1", "desk/v1")
MF_REPO_CATEGORIES = ("Code",)
MF_REPO_TEXT_KEYWORDS = ("repo", "repository", "commit", "pull request")
MF_EXCLUDE = {
    "no_client_comms": ("meeting", "video call", "zoom call", "discord call",
                        "call with the sponsor", "interview",
                        "client feedback", "chat with the sponsor"),
    "no_private_apis": ("api key", "your api", "private api", "your account",
                        "log in to", "login to", "credentials", "oauth",
                        "your own account", "secret key", "password"),
    "no_design_originality": ("logo", "branding", "brand identity",
                              "poster design", "original design",
                              "redesign the brand", "design a logo"),
    "no_data_entry": ("data entry", "labeling", "label data", "transcrib",
                      "manual data", "annotate", "data annotation"),
    "no_video": ("create a video", "video editing", "film a video",
                 "record a video", "shoot a video"),
}

# --- Superteam filter (mirrors superteam.py) ------------------------------
ST_MIN_REWARD = 250
ST_MIN_DEADLINE_HOURS = 72
ST_TOKENS = ("USDC", "USDG")
ST_CODE_WORDS = ("build", "code", "coding", "developer", "dev ", "dapp",
                 "smart contract", "bug", "sdk", " api", "rust", "backend",
                 "frontend", "full-stack", "fullstack", "internship",
                 "hackathon", "program", "engineering", "testnet")
ST_CONTENT_WORDS = ("video", "thread", "content", "design", "tutorial",
                    "article", "write", "create", "social", "marketing",
                    "blog", "creator", "share", "post", "reel", "short",
                    "campaign", "copy", "brand", "story", "workflows",
                    "experience")


def log(msg):
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts}] {msg}", flush=True)


def parse_ts(s):
    if not s:
        return None
    try:
        return dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None


def now_iso():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- fetch

def fetch_json(url, user_agent, timeout=HTTP_TIMEOUT, retries=1):
    """Fetch a JSON document.

    Returns (data, error). urllib first (with retries), then a `curl`
    fallback via subprocess — the make.fun endpoint reliably breaks
    urllib's chunked reader in this environment (IncompleteRead with a
    genuinely truncated body, every header variant, while curl reads
    the same URL fine in <1s). This mirrors the existing production
    scanner (auto_bid.py), which carries the same fallback for the
    same reason. No third-party Python packages are involved: urllib
    and subprocess are both stdlib; curl is only used if the binary
    exists on the host, and its absence is a logged error, not a crash.
    """
    last_err = None
    for _attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": user_agent,
                "Accept": "application/json",
                "Accept-Encoding": "identity",
                "Connection": "close",
            })
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8")), None
        except http.client.IncompleteRead as e:
            try:
                return json.loads(e.partial.decode("utf-8")), None
            except Exception:
                last_err = f"IncompleteRead ({len(e.partial)} bytes, unparseable)"
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError,
                http.client.HTTPException) as e:
            last_err = str(e)
    # curl fallback (same as auto_bid.py): curl reads this endpoint fine.
    try:
        out = subprocess.run(
            ["curl", "-sS", "--max-time", str(timeout), "-A", user_agent, url],
            capture_output=True, text=True, timeout=timeout + 10)
        if out.returncode == 0 and out.stdout.strip():
            return json.loads(out.stdout), None
        last_err = (out.stderr or "curl failed").strip() or last_err
    except FileNotFoundError:
        last_err = (last_err or "") + " (curl not available on this host)"
    except Exception as e:
        last_err = str(e)
    return None, last_err


def fetch_makefun_board():
    """Fetch the FULL make.fun open board, following next_cursor.

    The API returns oldest-first, 50/page. A single-page fetch only
    sees the 50 oldest open bounties, so genuinely new postings (the
    ones the whitelist wants: posted <= 2h ago) sit on the last page.
    Returns (items, error).
    """
    all_items = []
    url = MAKEFUN_API
    seen_cursors = set()
    for _ in range(20):  # safety cap: 20 pages x 50 = 1000 items
        data, err = fetch_json(url, MAKEFUN_UA)
        if data is None:
            return None, err
        all_items.extend(data.get("items", []))
        cursor = data.get("next_cursor")
        if not cursor or cursor in seen_cursors:
            break
        seen_cursors.add(cursor)
        sep = "&" if "?" in MAKEFUN_API else "?"
        url = MAKEFUN_API + sep + "cursor=" + urllib.parse.quote(cursor)
    return all_items, None


def fetch_superteam_listings():
    """Fetch Superteam public listings (base + Content + Design)."""
    items = {}
    for url in (SUPERTEAM_API,
                SUPERTEAM_API + "&category=Content",
                SUPERTEAM_API + "&category=Design"):
        data, err = fetch_json(url, SUPERTEAM_UA)
        if data is None:
            log(f"WARN superteam fetch failed for {url}: {err}")
            continue
        if isinstance(data, list):
            for x in data:
                items.setdefault(x.get("id"), x)
    if not items:
        return None, "all superteam listing fetches failed"
    return list(items.values()), None


# ------------------------------------------------------- whitelist checks

def _has_word(text, word):
    return re.search(r"\b" + re.escape(word) + r"\b", text) is not None


def _keyword_hit(text, keyword):
    """True if `keyword` appears in a non-negated context.

    Phrases like "no meeting required" describe the ABSENCE of the
    excluded thing, so they must not trip the gate.
    """
    for m in re.finditer(re.escape(keyword), text):
        before = text[max(0, m.start() - 16):m.start()]
        if re.search(r"\b(no|without|not|never|don't|no need)\b", before):
            continue
        return True
    return False


def makefun_first_place_usd(item):
    for b in (item.get("prizeBands") or []):
        if b.get("from") == 1:
            try:
                return float(b.get("usd"))
            except (TypeError, ValueError):
                pass
    if item.get("paidPlaces") == 1:
        try:
            return float(item.get("rewardAmount"))
        except (TypeError, ValueError):
            return None
    return None


def makefun_qualifies(item, now):
    """Apply every hard gate from filters.yaml. Returns (ok, [failed])."""
    failed = []
    title = item.get("title") or ""
    desc = item.get("description") or ""
    text = (title + " " + desc).lower()

    try:
        reward = float(item.get("rewardAmount")) \
            if item.get("rewardAmount") is not None else None
    except (TypeError, ValueError):
        reward = None
    if reward is None or reward < MF_PRIZE_MIN_USD:
        failed.append("prize")

    try:
        fee = float(item.get("entryFeeUsd")) \
            if item.get("entryFeeUsd") is not None else 0.0
    except (TypeError, ValueError):
        fee = None
    if fee is None or fee > MF_ENTRY_FEE_MAX_USD:
        failed.append("entry_fee")

    deadline = parse_ts(item.get("deadline"))
    if deadline is None or deadline <= now + dt.timedelta(
            hours=MF_DEADLINE_MIN_HOURS):
        failed.append("deadline")

    published = parse_ts(item.get("publishedAt"))
    if (published is None or published > now
            or (now - published) > dt.timedelta(hours=MF_POSTED_MAX_HOURS)):
        failed.append("posted_fresh")

    method = (item.get("resolution") or {}).get("method")
    if method not in MF_AUTOMATED_METHODS:
        failed.append("automated_acceptance")

    repo_ok = (
        item.get("harnessKind") in MF_REPO_HARNESS_KINDS
        or item.get("category") in MF_REPO_CATEGORIES
        or any(_has_word(text, kw) for kw in MF_REPO_TEXT_KEYWORDS)
    )
    if not repo_ok:
        failed.append("public_repo")

    for gate, keywords in MF_EXCLUDE.items():
        if any(_keyword_hit(text, kw) for kw in keywords):
            failed.append(gate)

    count = item.get("submissionCount")
    if count is not None and count >= MF_ENTRY_COUNT_MAX:
        failed.append("entry_count")

    return not failed, failed


def superteam_is_content(title):
    t = " " + (title or "").lower() + " "
    if any(w in t for w in ST_CODE_WORDS):
        return False
    return any(w in t for w in ST_CONTENT_WORDS)


def superteam_qualifies(x, now):
    if x.get("status") != "OPEN" or x.get("type") != "bounty":
        return False
    if x.get("token") not in ST_TOKENS:
        return False
    reward = x.get("rewardAmount")
    if not isinstance(reward, (int, float)) or reward < ST_MIN_REWARD:
        return False
    deadline = parse_ts(x.get("deadline"))
    if deadline is None or deadline <= now + dt.timedelta(
            hours=ST_MIN_DEADLINE_HOURS):
        return False
    return superteam_is_content(x.get("title", ""))


# ---------------------------------------------------------------- state

def load_seen():
    try:
        with open(SEEN_PATH) as f:
            seen = json.load(f)
        return seen if isinstance(seen, dict) else {}
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {}


def save_seen(seen):
    tmp = SEEN_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(seen, f, indent=2, sort_keys=True)
    os.replace(tmp, SEEN_PATH)


def prune_seen(seen, now):
    cutoff = now - dt.timedelta(days=SEEN_RETENTION_DAYS)
    pruned = {}
    for key, first_seen in seen.items():
        ts = parse_ts(first_seen)
        if ts is None or ts >= cutoff:
            pruned[key] = first_seen
    return pruned


def load_status():
    try:
        with open(STATUS_PATH) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {
            "worker": "altare-bounty-worker",
            "generated_at_utc": None,
            "status": "no scan yet",
            "matching": [],
        }


def save_status(payload):
    tmp = STATUS_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    os.replace(tmp, STATUS_PATH)


# ---------------------------------------------------------------- scan

def do_scan():
    """One scan cycle. Never raises — all errors are logged and recorded."""
    started = dt.datetime.now(dt.timezone.utc)
    now = started
    now_s = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    seen = load_seen()
    first_run = not os.path.exists(SEEN_PATH)
    matching = []
    sources = {}
    errors = []

    # --- make.fun ---
    try:
        items, err = fetch_makefun_board()
        if items is None:
            sources["make_fun"] = {"ok": False, "fetched": 0, "new": 0,
                                   "matching": 0, "error": err}
            errors.append(f"make.fun fetch failed: {err}")
            log(f"SCAN make.fun FETCH FAILED: {err}")
        else:
            new_count = 0
            match_count = 0
            for item in items:
                key = "makefun:" + str(item.get("id"))
                is_new = key not in seen
                if is_new:
                    new_count += 1
                    seen[key] = now_s
                ok, _failed = makefun_qualifies(item, now)
                if not ok:
                    continue
                match_count += 1
                matching.append({
                    "source": "make.fun",
                    "id": item.get("id"),
                    "title": item.get("title"),
                    "prize_usd": item.get("rewardAmount"),
                    "first_place_usd": makefun_first_place_usd(item),
                    "deadline_utc": item.get("deadline"),
                    "published_at_utc": item.get("publishedAt"),
                    "entries": item.get("submissionCount"),
                    "url": "https://make.fun" + str(item.get("url", "")),
                    "is_new": bool(is_new or first_run),
                })
            sources["make_fun"] = {"ok": True, "fetched": len(items),
                                   "new": new_count, "matching": match_count,
                                   "error": None}
            log(f"SCAN make.fun: {len(items)} fetched, {new_count} new, "
                f"{match_count} matching")
    except Exception as e:  # never crash the loop
        sources["make_fun"] = {"ok": False, "fetched": 0, "new": 0,
                               "matching": 0, "error": str(e)}
        errors.append(f"make.fun scan error: {e}")
        log(f"SCAN make.fun ERROR: {e}")

    # --- Superteam ---
    try:
        items, err = fetch_superteam_listings()
        if items is None:
            sources["superteam"] = {"ok": False, "fetched": 0, "new": 0,
                                    "matching": 0, "error": err}
            errors.append(f"superteam fetch failed: {err}")
            log(f"SCAN superteam FETCH FAILED: {err}")
        else:
            new_count = 0
            match_count = 0
            for x in items:
                key = "superteam:" + str(x.get("id"))
                is_new = key not in seen
                if is_new:
                    new_count += 1
                    seen[key] = now_s
                if not superteam_qualifies(x, now):
                    continue
                match_count += 1
                matching.append({
                    "source": "superteam",
                    "id": x.get("id"),
                    "title": x.get("title"),
                    "prize_usd": x.get("rewardAmount"),
                    "token": x.get("token"),
                    "deadline_utc": x.get("deadline"),
                    "entries": (x.get("_count") or {}).get("Submission"),
                    "sponsor": (x.get("sponsor") or {}).get("name"),
                    "url": "https://earn.superteam.fun/listing/" + str(x.get("slug")),
                    "is_new": bool(is_new or first_run),
                })
            sources["superteam"] = {"ok": True, "fetched": len(items),
                                    "new": new_count, "matching": match_count,
                                    "error": None}
            log(f"SCAN superteam: {len(items)} fetched, {new_count} new, "
                f"{match_count} matching")
    except Exception as e:
        sources["superteam"] = {"ok": False, "fetched": 0, "new": 0,
                                "matching": 0, "error": str(e)}
        errors.append(f"superteam scan error: {e}")
        log(f"SCAN superteam ERROR: {e}")

    try:
        seen = prune_seen(seen, now)
        save_seen(seen)
    except OSError as e:
        errors.append(f"seen store write failed: {e}")
        log(f"WARN seen store write failed: {e}")

    payload = {
        "worker": "altare-bounty-worker",
        "generated_at_utc": now_s,
        "scan_ok": not errors,
        "sources": sources,
        "matching": matching,
        "errors": errors,
        "note": "Read-only scan. Never submits, bids, posts, or pays. "
                "Matching = passed the whitelist in this scan.",
    }
    try:
        save_status(payload)
    except OSError as e:
        log(f"WARN status write failed: {e}")
    log(f"SCAN done: {len(matching)} matching bounties, "
        f"{len(errors)} errors")
    return payload


def scan_loop(stop_event):
    """Background loop: scan immediately, then every SCAN_INTERVAL_SECONDS."""
    while not stop_event.is_set():
        try:
            do_scan()
        except Exception as e:  # belt and braces: the loop must not die
            log(f"SCAN loop unexpected error (will retry next cycle): {e}")
        stop_event.wait(SCAN_INTERVAL_SECONDS)


# ---------------------------------------------------------------- http

class Handler(http.server.BaseHTTPRequestHandler):
    def _send_json(self, code, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/health":
            self._send_json(200, {"status": "ok"})
        elif path == "/status":
            self._send_json(200, load_status())
        elif path == "/":
            self._send_json(200, {
                "worker": "altare-bounty-worker",
                "endpoints": ["/health", "/status"],
                "note": "Read-only bounty scanner (make.fun + Superteam).",
            })
        else:
            self._send_json(404, {"error": "not found"})

    def log_message(self, fmt, *args):  # keep stdout for scan logs only
        pass


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    stop_event = threading.Event()
    thread = threading.Thread(target=scan_loop, args=(stop_event,),
                              name="scanner", daemon=True)
    thread.start()
    server = http.server.ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    log(f"worker listening on 0.0.0.0:{PORT} "
        f"(scan every {SCAN_INTERVAL_SECONDS}s)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_event.set()
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
