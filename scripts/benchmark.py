#!/usr/bin/env python3
import sys
sys.stdout.reconfigure(encoding="utf-8")

import csv
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

load_dotenv(Path(__file__).parent.parent / ".env", override=True)

ZENROWS_API_KEY    = (os.getenv("ZENROWS_API_KEY") or "").strip()
ZENROWS_API_URL    = "https://api.zenrows.com/v1/"
SCRAPERAPI_KEY     = (os.getenv("SCRAPERAPI_KEY") or "").strip()
SCRAPERAPI_API_URL = "http://api.scraperapi.com/"

# Stable public page for auth/plan checks — avoid protected targets (Amazon, etc.)
PREFLIGHT_URL = "https://docs.python.org/3/tutorial/index.html"

TARGETS = [
    "https://www.amazon.com/Amazon-vibrant-helpful-routines-Charcoal/dp/B09B8V1LZ3",
    "https://www.glassdoor.com/Overview/Working-at-Google-EI_IE9079.htm",
    "https://www.idealista.com/en/venta-viviendas/madrid/barrio-de-salamanca/",
    "https://www.linkedin.com/company/google/",
    "https://www.google.com/search?q=web+scraping+api",
    "https://www.footlocker.com/category/mens/shoes.html",
    "https://news.ycombinator.com/",
    "https://docs.python.org/3/tutorial/index.html",
]

N_REQUESTS      = 200
REQUEST_TIMEOUT = 180   # seconds; kept high so the client doesn't cancel before the proxy responds

# ---------------------------------------------------------------------------
# Run overrides — restrict a single run without touching TARGETS/BENCHMARK_CONFIGS
# Leave a set empty to skip that filter (i.e. run everything for that dimension).
# ONLY_RATES filters by req/s: 2 = low concurrency, 10 = high concurrency.
# ---------------------------------------------------------------------------
ONLY_PLATFORMS: set[str] = set()
ONLY_TARGETS:   set[str] = set()
ONLY_RATES:     set[int] = set()

RESULTS_DIR = Path(__file__).parent.parent / "results"

# Four benchmarks run in this order
BENCHMARK_CONFIGS = [
    {
        "platform":    "zenrows",
        "label":       "Zenrows — Low Concurrency",
        "rate":        2,           # req/s submission rate
        "max_workers": 2,           # concurrent in-flight requests
        "csv_path":    RESULTS_DIR / "zenrows"    / "low_concurrency.csv",
    },
    {
        "platform":    "zenrows",
        "label":       "Zenrows — High Concurrency",
        "rate":        10,
        "max_workers": 10,
        "csv_path":    RESULTS_DIR / "zenrows"    / "high_concurrency.csv",
    },
    {
        "platform":    "scraperapi",
        "label":       "ScraperAPI — Low Concurrency",
        "rate":        2,
        "max_workers": 2,
        "csv_path":    RESULTS_DIR / "scraperapi" / "low_concurrency.csv",
    },
    {
        "platform":    "scraperapi",
        "label":       "ScraperAPI — High Concurrency",
        "rate":        10,
        "max_workers": 10,
        "csv_path":    RESULTS_DIR / "scraperapi" / "high_concurrency.csv",
    },
]

CSV_FIELDS = [
    "target_url",
    "platform",
    "status_code",
    "response_time_ms",
    "has_title",
    "error_type",
    "error_msg",
    "timestamp",
]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_TITLE_RE   = re.compile(r"<title[^>]*>\s*(.+?)\s*</title>", re.I | re.S)
_print_lock = threading.Lock()


def has_page_title(html: str) -> bool:
    m = _TITLE_RE.search(html)
    return bool(m and m.group(1).strip())


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _truncate(url: str, width: int = 48) -> str:
    return url if len(url) <= width else url[: width - 1] + "…"


def _zenrows_params(url: str) -> dict:
    return {"apikey": ZENROWS_API_KEY, "url": url, "mode": "auto"}


def _scraperapi_params(url: str) -> dict:
    return {"api_key": SCRAPERAPI_KEY, "url": url}


def _parse_api_error(resp: requests.Response) -> tuple[str, str]:
    try:
        payload = resp.json()
    except ValueError:
        return "", (resp.text or "")[:500]
    code   = payload.get("code") or ""
    detail = (
        payload.get("detail")
        or payload.get("title")
        or payload.get("message")
        or ""
    )
    return str(code), str(detail)


def _is_zenrows_api_error(resp: requests.Response) -> bool:
    """True when Zenrows rejected the request (JSON error body), not target page HTML."""
    err_code, _ = _parse_api_error(resp)
    return bool(err_code)


def read_target_counts(csv_path: Path) -> dict[str, int]:
    """Return {target_url: row_count} for every URL found in the CSV.

    Uses utf-8-sig so a UTF-8 BOM (written by PowerShell Export-Csv) is
    stripped automatically — without this the first field name is read as
    '\\ufefftarget_url' and every lookup returns 0.
    """
    counts: dict[str, int] = {}
    if not csv_path.exists():
        return counts
    try:
        with open(csv_path, newline="", encoding="utf-8-sig") as fh:
            for row in csv.DictReader(fh):
                url = row.get("target_url", "").strip()
                if url:
                    counts[url] = counts.get(url, 0) + 1
    except Exception as exc:
        print(f"  [WARN] Could not read {csv_path.name}: {exc}")
    return counts


# ---------------------------------------------------------------------------
# Preflight checks
# ---------------------------------------------------------------------------

def _zenrows_preflight() -> None:
    try:
        resp = requests.get(
            ZENROWS_API_URL,
            params=_zenrows_params(PREFLIGHT_URL),
            timeout=60,
        )
    except requests.RequestException as exc:
        print(f"[ERROR] Zenrows preflight request failed: {exc}")
        sys.exit(1)

    if 200 <= resp.status_code < 300:
        return

    err_code, err_detail = _parse_api_error(resp)

    if not _is_zenrows_api_error(resp):
        snippet = (resp.text or "")[:120].replace("\n", " ")
        print(f"[ERROR] Zenrows preflight returned HTTP {resp.status_code} (target page response)")
        print(f"        probe:  {PREFLIGHT_URL}")
        print(f"        body:   {snippet}…")
        print(
            "        This is usually the scraped site's status/HTML, not a broken API key. "
            "If you expected 200, retry later or pick a different PREFLIGHT_URL."
        )
        sys.exit(1)

    print(f"[ERROR] Zenrows preflight returned HTTP {resp.status_code}")
    if err_code:
        print(f"        code:   {err_code}")
    if err_detail:
        print(f"        detail: {err_detail}")
    if err_code == "AUTH005":
        print(
            "        The API key is valid but the subscription period has ended. "
            "Renew at https://app.zenrows.com/billing and retry."
        )
    elif err_code == "AUTH006":
        print(
            "        Concurrency limit reached. Reduce MAX_WORKERS or RATE and retry."
        )
    elif err_code in ("AUTH004", "AUTH010", "AUTH011", "AUTH012"):
        print("        See https://docs.zenrows.com/api-error-codes for this error code.")
    sys.exit(1)


def _scraperapi_preflight() -> None:
    try:
        resp = requests.get(
            SCRAPERAPI_API_URL,
            params=_scraperapi_params(PREFLIGHT_URL),
            timeout=60,
        )
    except requests.RequestException as exc:
        print(f"[ERROR] ScraperAPI preflight request failed: {exc}")
        sys.exit(1)

    if 200 <= resp.status_code < 300:
        return

    print(f"[ERROR] ScraperAPI preflight returned HTTP {resp.status_code}")
    _, err_detail = _parse_api_error(resp)
    if err_detail:
        print(f"        detail: {err_detail}")
    sys.exit(1)


# ---------------------------------------------------------------------------
# Fetch functions
# ---------------------------------------------------------------------------

def zenrows_fetch(
    session: requests.Session,
    url: str,
    request_slots: threading.Semaphore,
) -> dict:
    ts = utc_now()
    t0 = time.monotonic()
    try:
        with request_slots:
            resp = session.get(
                ZENROWS_API_URL,
                params=_zenrows_params(url),
                timeout=REQUEST_TIMEOUT,
            )
        err_code, err_detail = ("", "")
        if not (200 <= resp.status_code < 300):
            err_code, err_detail = _parse_api_error(resp)
        return {
            "target_url":       url,
            "platform":         "zenrows",
            "status_code":      resp.status_code,
            "response_time_ms": round((time.monotonic() - t0) * 1000, 2),
            "has_title":        has_page_title(resp.text),
            "error_type":       err_code,
            "error_msg":        err_detail,
            "timestamp":        ts,
        }
    except Exception as exc:
        return {
            "target_url":       url,
            "platform":         "zenrows",
            "status_code":      0,
            "response_time_ms": round((time.monotonic() - t0) * 1000, 2),
            "has_title":        False,
            "error_type":       type(exc).__name__,
            "error_msg":        str(exc),
            "timestamp":        ts,
            "_error":           f"{type(exc).__name__}: {exc}",
        }


def scraperapi_fetch(
    session: requests.Session,
    url: str,
    request_slots: threading.Semaphore,
) -> dict:
    ts = utc_now()
    t0 = time.monotonic()
    try:
        with request_slots:
            resp = session.get(
                SCRAPERAPI_API_URL,
                params=_scraperapi_params(url),
                timeout=REQUEST_TIMEOUT,
            )
        err_code, err_detail = ("", "")
        if not (200 <= resp.status_code < 300):
            err_code, err_detail = _parse_api_error(resp)
            if not err_code:
                err_code = str(resp.status_code)
        return {
            "target_url":       url,
            "platform":         "scraperapi",
            "status_code":      resp.status_code,
            "response_time_ms": round((time.monotonic() - t0) * 1000, 2),
            "has_title":        has_page_title(resp.text),
            "error_type":       err_code,
            "error_msg":        err_detail,
            "timestamp":        ts,
        }
    except Exception as exc:
        return {
            "target_url":       url,
            "platform":         "scraperapi",
            "status_code":      0,
            "response_time_ms": round((time.monotonic() - t0) * 1000, 2),
            "has_title":        False,
            "error_type":       type(exc).__name__,
            "error_msg":        str(exc),
            "timestamp":        ts,
            "_error":           f"{type(exc).__name__}: {exc}",
        }


# ---------------------------------------------------------------------------
# Single benchmark runner
# ---------------------------------------------------------------------------

def run_one_benchmark(cfg: dict, targets_to_run: list[str]) -> None:
    platform    = cfg["platform"]
    label       = cfg["label"]
    rate        = cfg["rate"]
    max_workers = cfg["max_workers"]
    csv_path    = cfg["csv_path"]

    if not targets_to_run:
        return

    total         = N_REQUESTS * len(targets_to_run)
    done          = 0
    interval      = 1.0 / rate
    request_slots = threading.Semaphore(max_workers)
    fetch_fn      = zenrows_fetch if platform == "zenrows" else scraperapi_fetch

    print()
    print("=" * 72)
    print(f"  {label}")
    print(f"  {len(targets_to_run)} URLs · {N_REQUESTS} req/URL · {total} total · {rate} req/s · {max_workers} workers")
    print(f"  Output: {csv_path}")
    print("=" * 72)

    csv_path.parent.mkdir(parents=True, exist_ok=True)
    file_exists = csv_path.exists()
    t_start     = time.monotonic()

    with open(csv_path, "a" if file_exists else "w", newline="", encoding="utf-8") as fh:
        writer     = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
        write_lock = threading.Lock()
        if not file_exists:
            writer.writeheader()
        fh.flush()

        def write_row(row: dict) -> None:
            with write_lock:
                writer.writerow({k: row[k] for k in CSV_FIELDS})
                fh.flush()

        session = requests.Session()

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            for url_idx, url in enumerate(targets_to_run, start=1):
                print(f"\n  ── URL {url_idx}/{len(targets_to_run)}: {url}")
                url_futures = []

                for i in range(N_REQUESTS):
                    fut = executor.submit(fetch_fn, session, url, request_slots)
                    url_futures.append(fut)
                    if i < N_REQUESTS - 1:
                        time.sleep(interval)

                for fut in as_completed(url_futures):
                    row      = fut.result()
                    done    += 1
                    write_row(row)

                    pct        = done / total * 100
                    status_tag = "OK " if 200 <= row["status_code"] < 300 else str(row["status_code"])
                    title_tag  = "T+" if row["has_title"] else "T-"
                    api_err    = ""
                    if row.get("error_type"):
                        api_err = f"  {row['error_type']}: {row.get('error_msg', '')}"
                    error_note = f"  ERROR  {row['_error']}" if "_error" in row else api_err

                    with _print_lock:
                        print(
                            f"  {done:>5}/{total}"
                            f" ({pct:5.1f}%)"
                            f"  [{status_tag:>3}]"
                            f"  {row['response_time_ms']:>8.0f} ms"
                            f"  {title_tag}"
                            f"  url-{url_idx}  {_truncate(url)}"
                        )
                        if error_note:
                            print(f"    {error_note}")

    elapsed = time.monotonic() - t_start
    print(f"\n{'=' * 72}")
    print(f"  Done in {elapsed:.1f}s  →  {csv_path.name}  ({total:,} rows added)")
    print("=" * 72)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    # Validate API keys up front
    if not ZENROWS_API_KEY:
        print("[ERROR] ZENROWS_API_KEY is not set — aborting")
        sys.exit(1)
    if not SCRAPERAPI_KEY:
        print("[ERROR] SCRAPERAPI_KEY is not set — aborting")
        sys.exit(1)

    # Apply overrides: restrict platforms, rates, and targets if overrides are set
    active_configs = [
        cfg for cfg in BENCHMARK_CONFIGS
        if (not ONLY_PLATFORMS or cfg["platform"] in ONLY_PLATFORMS)
        and (not ONLY_RATES    or cfg["rate"]     in ONLY_RATES)
    ]
    active_targets = [
        url for url in TARGETS
        if not ONLY_TARGETS or url in ONLY_TARGETS
    ]

    if ONLY_PLATFORMS or ONLY_RATES or ONLY_TARGETS:
        print("Overrides active")
        print("=" * 72)
        if ONLY_PLATFORMS:
            print(f"  Platforms : {', '.join(sorted(ONLY_PLATFORMS))}")
        if ONLY_RATES:
            labels = {2: "low (2 req/s)", 10: "high (10 req/s)"}
            print(f"  Rates     : {', '.join(labels.get(r, str(r)) for r in sorted(ONLY_RATES))}")
        if ONLY_TARGETS:
            for url in ONLY_TARGETS:
                print(f"  Target    : {url}")
        print()

    # Diagnostic: show raw counts read from each CSV before building the plan
    print("Existing CSV counts")
    print("=" * 72)
    for cfg in active_configs:
        counts     = read_target_counts(cfg["csv_path"])
        total_rows = sum(counts.values())
        print(f"\n  {cfg['label']}  →  {cfg['csv_path'].name}  ({total_rows} rows on disk)")
        if counts:
            for url, n in counts.items():
                print(f"    {n:>3}  {url}")
        else:
            print("    (none)")
    print()

    # Build run plan: read existing CSVs, decide which targets need work
    run_plan: list[tuple[dict, list[str]]] = []

    print("Run plan")
    print("=" * 72)
    for cfg in active_configs:
        counts        = read_target_counts(cfg["csv_path"])
        targets_skip  = [url for url in active_targets if counts.get(url, 0) >= N_REQUESTS]
        targets_run   = [url for url in active_targets if counts.get(url, 0) <  N_REQUESTS]
        run_plan.append((cfg, targets_run))

        print(f"\n  {cfg['label']}  →  {cfg['csv_path'].name}")
        for url in targets_skip:
            print(f"    SKIP  [{counts[url]:>3}/{N_REQUESTS}]  {url}")
        for url in targets_run:
            existing = counts.get(url, 0)
            needed   = N_REQUESTS - existing
            note     = f"({existing} existing, {needed} to fetch)" if existing else f"(0 existing, {needed} to fetch)"
            print(f"    RUN   [{existing:>3}/{N_REQUESTS}]  {url}  {note}")
        if not targets_run:
            print("    → fully complete")

    print()

    # Only run preflight checks for platforms that have pending work
    zenrows_work    = any(tgts for cfg, tgts in run_plan if cfg["platform"] == "zenrows")
    scraperapi_work = any(tgts for cfg, tgts in run_plan if cfg["platform"] == "scraperapi")

    if not zenrows_work and not scraperapi_work:
        print("All benchmarks are fully complete. Nothing to run.")
        return

    print("Preflight checks")
    print("=" * 72)
    if zenrows_work:
        print("  Zenrows   … ", end="", flush=True)
        _zenrows_preflight()
        print("OK")
    if scraperapi_work:
        print("  ScraperAPI … ", end="", flush=True)
        _scraperapi_preflight()
        print("OK")

    # Run each benchmark with only the targets that need work
    for cfg, targets_to_run in run_plan:
        run_one_benchmark(cfg, targets_to_run)

    print("\nAll benchmarks complete.")
    print("Results written to:")
    for cfg in active_configs:
        print(f"  {cfg['csv_path']}")


if __name__ == "__main__":
    main()
