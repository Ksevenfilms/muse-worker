# Altare Bounty Worker

A minimal always-on worker for the free Altare cloud host. It scans two
public bounty boards every 2 hours and serves the latest result over HTTP.
Read-only: it never submits, bids, posts, pays, or bypasses a CAPTCHA, and
it never fabricates results — a failed fetch is logged and reported as an
error, and the loop retries on the next cycle.

## What it scans

| Source | Endpoint | Filter (whitelist) |
|---|---|---|
| make.fun | `https://make.fun/api/competitions?status=open` (full board, follows `next_cursor` through every page) | prize ≥ $20, free entry, deadline > 48h away, posted ≤ 2h ago, automated/objective acceptance (`resolution.method` in `metric`/`automated`), public-repo submission evidence, exclusion keywords, < 100 entries when a count is shown |
| Superteam Earn | `https://superteam.fun/api/listings?take=20` (+ `&category=Content`, `&category=Design`) | type=bounty, status OPEN, token USDC/USDG, reward ≥ $250, deadline > 72h away, content/video/design work only |

The filter rules mirror the existing scanners exactly:
- make.fun: `~/workspace/project-100k/makefun_auto_bid/filters.yaml` + `auto_bid.py`
- Superteam: `~/workspace/project-100k/bounty-watch/superteam.py`

"New" means the bounty id was not seen in a previous scan (tracked in
`data/seen.json`). The first run seeds the seen-list and reports currently
qualifying bounties as new (one-time catch-up).

## How Altare runs it

- **Runtime:** Python 3, standard library only — no `pip install` needed.
- **Start command:** `python3 worker.py`
- **Port:** Altare sets `$PORT`; the worker binds `0.0.0.0:$PORT`
  (defaults to `8080` when `$PORT` is unset).
- **Working directory:** the app root (the folder containing `worker.py`).
- **State:** `data/status.json` (latest scan result) and `data/seen.json`
  (seen bounty ids) are written under the app folder. No secrets,
  credentials, or API keys anywhere.

## Endpoints

- `GET /health` → `{"status": "ok"}` (use this as the Altare health check)
- `GET /status` → latest scan result as JSON:
  `generated_at_utc`, per-source `fetched`/`new`/`matching` counts,
  `matching` bounties (source, id, title, prize, deadline, url, `is_new`),
  and `errors` (empty when the last scan fully succeeded)
- `GET /` → small index pointing at `/health` and `/status`

## Local test

```bash
python3 -m py_compile worker.py
PORT=18099 python3 worker.py &
curl http://127.0.0.1:18099/health
curl http://127.0.0.1:18099/status
```

The first scan runs immediately at startup (takes ~10–60s for the full
make.fun board), then repeats every 2 hours (`SCAN_INTERVAL_SECONDS`
env var overrides the interval).

## Notes / assumptions

- The make.fun board API is public and needs no login; the worker uses
  the same endpoint, pagination (`next_cursor`), and User-Agent string
  as the existing `auto_bid.py` scanner.
- The existing scanner falls back to `curl` because urllib's chunked
  reader fails on the make.fun endpoint. Verified 2026-12-29: urllib
  fails on this endpoint in every header variant (IncompleteRead with
  a genuinely truncated body, 65–420 KB of a ~950 KB page), while curl
  reads the same URL fine in <1 s. This worker carries the same
  urllib-then-curl fallback (both stdlib `urllib`/`subprocess`; curl is
  only used if the binary exists on the host). If a fetch still fails,
  the error is logged and reported in `/status` — the loop never crashes.
  Note: if the Altare container has no `curl` binary, make.fun scans
  will fail this way until `curl` is available; Superteam scans are
  unaffected (urllib reads them fine).
- The worker does NOT replace the existing 2-hourly cron scans on the
  main VM; it is an independent always-on copy that keeps reporting
  even when the main machine is off.
