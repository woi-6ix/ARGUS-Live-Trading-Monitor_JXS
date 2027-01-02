"""ARGUS read-only data access.

All SQLite connections use mode=ro + PRAGMA query_only; all HTTP calls use GET
to fixed loopback endpoints. Never import or invoke the broker execution worker.
No raw secrets, account IDs, webhook messages, notes, or full logs are returned.
"""
from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# Resolve the data directory relative to this module, independent of the launch directory.
ROOT = Path(__file__).resolve().parent
WORKER_DB = "aion_alpaca_paper_algo.sqlite3"
SIGNAL_DB = "aion_kairos_v5_signals.sqlite3"
JOURNAL_DB = "aion_execution_journal.sqlite3"
SUPERVISOR_FILE = ".aion_paper_supervisor_status.json"
KILL_FILE = "AION_PAPER_KILL_SWITCH.txt"
# These caps bound returned SQL rows, HTTP payload size and acceptable status age independently.
MAX_ROWS = 50
MAX_HTTP_BYTES = 180_000
FRESHNESS_SECONDS = 45
# Require an initial uppercase letter and allow digits, dots, carets and hyphens in the remaining characters.
ALLOWED_SYMBOL = re.compile(r"^[A-Z][A-Z0-9.^-]{0,9}$")


# Use a timezone-aware UTC clock to keep diagnostic timestamps comparable across services.
def utc_now():
    return datetime.now(timezone.utc)


# Serialize the UTC clock with its explicit offset for consumers of the status payload.
def iso_now():
    return utc_now().isoformat()


def age_seconds(timestamp):
    # An absent timestamp represents unknown freshness, not a zero-second age.
    if not timestamp:
        return None
    try:
        # Accept ISO timestamps with a trailing Z by converting it to an explicit UTC offset.
        value = datetime.fromisoformat(str(timestamp).replace("Z", "+00:00"))
        # Reject ambiguous naive timestamps rather than assuming a local timezone.
        if value.tzinfo is None:
            return None
        # Clamp negative ages to zero for timestamps slightly ahead of the local clock.
        return max(0, round((utc_now() - value.astimezone(timezone.utc)).total_seconds(), 1))
    # Treat invalid or out-of-range timestamps as unknown freshness.
    except (TypeError, ValueError, OverflowError):
        return None


def read_rows(filename, sql, params=(), limit=MAX_ROWS):
    """Only constant file names and constant SELECT queries from this module."""
    # Restrict the accepted query shape before opening the read-only database.
    if not sql.lstrip().upper().startswith("SELECT ") or ";" in sql:
        raise ValueError("Read-only SELECT queries only")
    path = ROOT / filename
    # Check file existence first so a missing database is reported without attempting to open it.
    if not path.is_file():
        return {"available": False, "rows": [], "reason": "Local database is absent"}
    try:
        # The file URI enforces read-only mode independently of the SQL guard.
        uri = path.resolve().as_uri() + "?mode=ro"
        # Close the connection on exit even if the bounded read raises an exception.
        # The SQLite connect timeout bounds lock waiting during diagnostic reads.
        with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
            # Named columns allow the returned records to remain self-describing.
            db.row_factory = sqlite3.Row
            # SQLite also enforces query-only mode on the connection itself.
            db.execute("PRAGMA query_only=ON")
            # Clamp the bound LIMIT parameter even when the caller requests more rows.
            # The caller's SQL reserves its final placeholder for the bounded row limit.
            rows = db.execute(sql, (*params, max(1, min(int(limit), MAX_ROWS)))).fetchall()
        # A successful empty query is available but has no matching records.
        return {"available": True, "rows": [dict(x) for x in rows]}
    # Database errors are reported as unavailable rather than returned as empty successful reads.
    except (sqlite3.Error, OSError, ValueError):
        return {"available": False, "rows": [], "reason": "Database unavailable or schema mismatch"}


def read_local_json(filename):
    path = ROOT / filename
    try:
        # Reject oversized status files before decoding their contents.
        if not path.is_file() or path.stat().st_size > 16_384:
            return {}
        value = json.loads(path.read_text(encoding="utf-8"))
        # Status consumers expect an object; other JSON root types are treated as absent.
        return value if isinstance(value, dict) else {}
    # Unreadable or malformed status files produce the same empty mapping as missing files.
    except (OSError, UnicodeError, ValueError):
        return {}


def check_get(port, path, expected=(200,)):
    """GET only, loopback only, finite response and timeout; no caller URLs."""
    # Each wrapper supplies a local service port and a predefined endpoint path.
    # Construct the request with JSON accept headers and an explicit read-only client identity.
    req = Request(
        f"http://127.0.0.1:{port}{path}",
        headers={"Accept": "application/json", "User-Agent": "ARGUS-ReadOnly-MCP/1.0"},
        method="GET",
    )
    try:
        # Use a bounded network timeout for each loopback health request.
        with urlopen(req, timeout=3) as response:
            # Read one byte beyond the cap to distinguish an oversized body from an exact fit.
            raw = response.read(MAX_HTTP_BYTES + 1)
            if len(raw) > MAX_HTTP_BYTES:
                return {"ok": False, "reason": "Response too large"}
            return {"ok": response.status in expected, "http_status": response.status,
                    "raw": raw}
    # Expected HTTP error statuses can still establish endpoint reachability.
    except HTTPError as exc:
        # An HTTP error response supplies a status code but no response body to downstream JSON readers.
        return {"ok": exc.code in expected, "http_status": exc.code}
    # Transport failures return a generic diagnostic reason without exposing exception details.
    except (URLError, TimeoutError, OSError, ValueError):
        return {"ok": False, "reason": "Local endpoint unavailable"}


def get_json(port, path):
    status = check_get(port, path)
    # Translate an unsuccessful HTTP check into an unavailable JSON result before decoding.
    if not status["ok"]:
        return {"available": False, "reason": status.get("reason", f"HTTP {status.get('http_status')}")}
    try:
        # Reachability is not sufficient: consumers also require a decodable JSON response.
        value = json.loads(status.get("raw", b"").decode("utf-8"))
        # A successful JSON read may contain any JSON type; endpoint wrappers validate their own shapes.
        return {"available": True, "value": value}
    except (ValueError, UnicodeError):
        return {"available": False, "reason": "Unexpected local response"}


def health():
    """Summarize local ARGUS services and actual worker heartbeat; never arm the bot."""
    row = read_rows(WORKER_DB,
                    "SELECT name, value FROM cfg WHERE name IN "
                    "('armed','armed_at','paper_account_id','last_heartbeat') LIMIT ?",
                    limit=8)
    # An unavailable configuration read leaves the mapping empty and health cannot pass.
    cfg = {x["name"]: x["value"] for x in row["rows"]}
    # Kill-switch detection relies on file presence, without reading its contents.
    kill = (ROOT / KILL_FILE).is_file()
    supervisor = read_local_json(SUPERVISOR_FILE)
    # Derive ages from each producer's own timestamp rather than the diagnostic request time.
    supervisor_age = age_seconds(supervisor.get("updated_at"))
    heartbeat_age = age_seconds(cfg.get("last_heartbeat"))
    # Supervisor and worker heartbeat freshness are evaluated separately.
    # A missing timestamp fails the freshness gate even when the service endpoint responds.
    sup_fresh = supervisor_age is not None and supervisor_age <= FRESHNESS_SECONDS
    hb_fresh = heartbeat_age is not None and heartbeat_age <= FRESHNESS_SECONDS
    # The local kill switch overrides the stored armed flag in the health summary.
    effective_armed = cfg.get("armed") == "true" and not kill
    # The mode string defaults to UNKNOWN if the status file omits the field.
    sup_mode = str(supervisor.get("mode", "UNKNOWN"))
    # Do not report a worker PID from stale status or a non-running supervisor.
    worker_pid = supervisor.get("worker_pid") if sup_fresh and sup_mode == "RUNNING" else None
    # A GET returning 405 at the webhook route confirms the gateway responds without submitting an alert.
    api = {
        "signal_receiver_8001": check_get(8001, "/health")["ok"],
        "tradingview_gateway_8002": check_get(8002, "/tv-webhook", expected=(405,))["ok"],
        "argus_dashboard_8501": check_get(8501, "/health")["ok"],
    }
    # Overall health is conjunctive: any missing required service or worker condition prevents HEALTHY.
    return {
        "checked_at_utc": iso_now(),
        "status": "HEALTHY" if (all(api.values()) and effective_armed and
                               cfg.get("paper_account_id") and hb_fresh and sup_fresh and worker_pid)
                  else "REVIEW_REQUIRED",
        "local_http": api,
        "paper": {
            "configured_armed": cfg.get("armed") == "true",
            "effective_armed": effective_armed,
            "kill_switch": kill,
            # Expose binding presence only; do not return the account identifier.
            "account_bound": bool(cfg.get("paper_account_id")),
            "worker_heartbeat_utc": cfg.get("last_heartbeat"),
            "worker_heartbeat_age_seconds": heartbeat_age,
            "worker_heartbeat_fresh": hb_fresh,
            "supervisor_mode": sup_mode if sup_fresh else "OFFLINE_OR_STALE",
            "supervisor_status_age_seconds": supervisor_age,
            "supervisor_status_fresh": sup_fresh,
            "worker_pid_reported": worker_pid,
        },
        "notes": [
            "Read-only local observations; a fresh heartbeat does not prove an order filled.",
            "No live broker credentials or direct broker requests are used.",
            "Supervisor PID is reported by supervisor, not independently OS-verified.",
        ],
    }


def signal_log(limit: int = 15):
    """Received signal actions and outcomes (no raw payloads or webhook secrets)."""
    # This history reflects received events, which need not correspond to executed orders.
    # Read the most recent received events first with a parameterized row limit.
    res = read_rows(SIGNAL_DB,
                    "SELECT received_at, strategy, symbol, signal, result, intent_state "
                    "FROM events ORDER BY received_at DESC LIMIT ?",
                    limit=limit)
    # The check timestamp denotes retrieval time, not the time of the newest received event.
    return {"checked_at_utc": iso_now(), "available": res["available"],
            "events": res["rows"], "reason": res.get("reason")}


def worker_decisions(limit: int = 15):
    """Recorded worker outcomes without notes, broker IDs or secret-bearing details."""
    res = read_rows(WORKER_DB,
                    "SELECT received_at, action, outcome FROM signals "
                    "ORDER BY received_at DESC LIMIT ?",
                    limit=limit)
    for event in res["rows"]:
        # Outcomes are normally fixed machine strings, but bound their size as defense-in-depth.
        event["outcome"] = str(event["outcome"])[:160]
    return {"checked_at_utc": iso_now(), "available": res["available"],
            "decisions": res["rows"], "reason": res.get("reason")}


def paper_orders(limit: int = 15):
    """Existing local broker-order audit data; never send or modify orders."""
    # Order records are ordered by submission time; fill time is a separate field.
    # The order projection retains requested and filled quantities separately for reconciliation.
    res = read_rows(WORKER_DB,
                    "SELECT submitted_at, action, option_symbol, qty, state, "
                    "filled_qty, fill_price, filled_at FROM paper_orders "
                    "ORDER BY submitted_at DESC LIMIT ?",
                    limit=limit)
    return {"checked_at_utc": iso_now(), "available": res["available"],
            "orders": res["rows"], "reason": res.get("reason"),
            "note": "Local journal state; verify pending or unknown submissions at Alpaca PAPER."}


def fills(limit: int = 25):
    """Broker-confirmed local fill journal, newest first; no account/order identifiers."""
    # Read fills from the separate execution journal rather than the worker's order table.
    res = read_rows(JOURNAL_DB,
                    "SELECT filled_at, option_symbol, mode, action, contracts, "
                    "fill_price, fees_usd FROM option_fills "
                    "ORDER BY filled_at DESC LIMIT ?",
                    limit=limit)
    rows = res["rows"]
    return {"checked_at_utc": iso_now(), "available": res["available"],
            "fills": rows, "reason": res.get("reason"),
            "note": "List limited; do not infer lifetime P&L from a truncated journal."}


def backtests(limit: int = 10):
    """A bounded view of stored backtest metadata; never run simulations."""
    response = get_json(8501, "/lab/api/backtests")
    if not response["available"]:
        return {"available": False, "reason": response["reason"], "runs": []}
    data = response["value"]
    # A successful HTTP response is not sufficient; the backtest endpoint must return a list.
    if not isinstance(data, list):
        return {"available": False, "reason": "Unexpected run-list format", "runs": []}
    result = []
    # This cap applies to inspected list entries before malformed rows are skipped.
    for item in data[:max(1, min(int(limit), 20))]:
        # Skip non-object records before extracting backtest metadata fields.
        if not isinstance(item, dict):
            continue
        # Return only allowlisted scalar metadata, excluding nested backtest payloads.
        keys = ("id", "label", "algorithm", "symbol", "timeframe",
                "source", "created_at", "trades", "total_pnl", "win_rate")
        result.append({key: item[key] for key in keys if key in item and
                       isinstance(item[key], (str, int, float, bool, type(None)))})
    # Availability describes successful retrieval and list validation even when no records survive filtering.
    return {"available": True, "runs": result, "checked_at_utc": iso_now()}


def research(symbol: str = "SPY"):
    """Current read-only watchlist metrics and headline sentiment; no trade signals."""
    # Canonicalize the ticker before validation and insertion into the fixed query paths.
    symbol = symbol.strip().upper()
    if not ALLOWED_SYMBOL.fullmatch(symbol):
        return {"available": False, "reason": "Invalid ticker symbol"}
    # Avoid arbitrary URL/query injection: symbols are tightly validated.
    s = get_json(8501, f"/api/research/screener?tickers={symbol}")
    n = get_json(8501, f"/api/research/sentiment?symbol={symbol}")
    screener = None
    # Leave the screener unset unless the response has the expected mapping structure.
    if s["available"] and isinstance(s["value"], dict):
        vals = s["value"].get("rows", [])
        # The screener is a single-symbol view of the first returned row, not a watchlist aggregate.
        if isinstance(vals, list) and vals and isinstance(vals[0], dict):
            # Project the first returned screener row onto a fixed set of display fields.
            permitted = ("symbol", "last", "date", "change_pct", "rsi_14", "ema20",
                         "ema50", "rvol", "realized_vol_20d_pct", "trend")
            screener = {k: vals[0][k] for k in permitted if k in vals[0]}
    # Sentiment can be available independently of the screener response.
    sentiment = None
    if n["available"] and isinstance(n["value"], dict):
        v = n["value"]
        # Use get for each sentiment field so omitted metrics remain null rather than failing the projection.
        sentiment = {k: v.get(k) for k in ("average_compound", "label", "headline_count", "method")}
        # Headline strings are external data; bound their count and length for display.
        sentiment["headline_titles_untrusted"] = [
            str(x.get("title", ""))[:170] for x in v.get("headlines", [])[:5]
            if isinstance(x, dict)
        ]
    # Report endpoint transport or decode failures alongside independently available research fields.
    return {"checked_at_utc": iso_now(), "symbol": symbol,
            "screener": screener, "sentiment": sentiment,
            "source": "ARGUS read-only Yahoo daily data / VADER news research; not FinBERT or execution data",
            "errors": [key for key, val in (("screener", s), ("sentiment", n)) if not val["available"]]}


def diagnostics():
    """Return all small core checks with no credentials, PII or raw log text."""
    # Gather independent bounded snapshots; this is not an atomic observation across services.
    return {"health": health(), "signals": signal_log(6),
            "worker_decisions": worker_decisions(6), "paper_orders": paper_orders(6),
            "fills": fills(8)}
