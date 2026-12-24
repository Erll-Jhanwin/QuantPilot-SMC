from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
from urllib.parse import urlparse

import psycopg
from psycopg.rows import dict_row

from .config import settings

TRADE_KEYS = [
    "id",
    "symbol",
    "side",
    "entry",
    "exit",
    "quantity",
    "stop_loss",
    "take_profit",
    "opened_at",
    "closed_at",
    "gross_pnl",
    "entry_fee",
    "exit_fee",
    "net_pnl",
    "reason",
    "risk_amount",
    "expected_profit",
    "expected_loss",
    "duration_seconds",
    "entry_signal",
    "exit_price",
]

DATABASE_URL = settings.database_url
_INITIAL_DB_PATH = (
    DATABASE_URL.removeprefix("sqlite:///")
    if DATABASE_URL.startswith("sqlite:///")
    else None
)
DB_PATH = _INITIAL_DB_PATH

_pg_lock = threading.RLock()
_pg_conn: psycopg.Connection | None = None
_pg_dsn: str | None = None


def _normalize_pg_url(url: str) -> str:
    if url.startswith("postgres://"):
        return "postgresql://" + url.removeprefix("postgres://")
    return url


def _resolve_backend() -> tuple[str, str]:
    """Return ('sqlite', path) or ('postgres', dsn).

    Tests monkeypatch storage.DB_PATH to an isolated temporary SQLite file;
    honoring that override keeps unit tests offline while runtime uses DATABASE_URL.
    """
    if DB_PATH != _INITIAL_DB_PATH and DB_PATH is not None:
        return "sqlite", str(DB_PATH)
    url = (DATABASE_URL or "").strip()
    if url.startswith("sqlite:///"):
        return "sqlite", url.removeprefix("sqlite:///")
    normalized = _normalize_pg_url(url)
    if normalized.startswith("postgresql://"):
        return "postgres", normalized
    raise ValueError(f"Unsupported DATABASE_URL scheme: {url.split('://', 1)[0] if '://' in url else url}")


def _sqlite_conn(db_path: str) -> sqlite3.Connection:
    parent = Path(db_path).parent
    if str(parent) not in ("", "."):
        parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(db_path)
    c.row_factory = sqlite3.Row
    return c


def _run_sqlite(target: str, fn):
    c = _sqlite_conn(target)
    try:
        with c:
            return fn(c)
    finally:
        c.close()


def _pg_connect_kwargs(dsn: str) -> dict:
    parsed = urlparse(dsn)
    kwargs: dict = {
        "row_factory": dict_row,
        "prepare_threshold": None,
        "connect_timeout": 15,
    }
    query_lower = (parsed.query or "").lower()
    host = (parsed.hostname or "").lower()
    if "sslmode=" not in query_lower and host not in ("localhost", "127.0.0.1", "::1", ""):
        kwargs["sslmode"] = "require"
    return kwargs


def _get_pg_conn(dsn: str) -> psycopg.Connection:
    global _pg_conn, _pg_dsn
    if _pg_conn is not None and not _pg_conn.closed and not _pg_conn.broken and _pg_dsn == dsn:
        return _pg_conn
    if _pg_conn is not None and not _pg_conn.closed:
        try:
            _pg_conn.close()
        except Exception:
            pass
    _pg_conn = psycopg.connect(dsn, **_pg_connect_kwargs(dsn))
    _pg_dsn = dsn
    return _pg_conn


def close_db() -> None:
    """Close any cached PostgreSQL connection cleanly."""
    global _pg_conn, _pg_dsn
    with _pg_lock:
        if _pg_conn is not None and not _pg_conn.closed:
            try:
                _pg_conn.close()
            except Exception:
                pass
        _pg_conn = None
        _pg_dsn = None


def _run_pg(fn):
    """Execute fn(cur) inside a PostgreSQL transaction, reconnecting once if dropped."""
    _, dsn = _resolve_backend()
    with _pg_lock:
        for attempt in range(2):
            conn_obj = _get_pg_conn(dsn)
            try:
                with conn_obj.transaction():
                    with conn_obj.cursor() as cur:
                        return fn(cur)
            except (psycopg.OperationalError, psycopg.InterfaceError):
                close_db()
                if attempt == 1:
                    raise


@contextmanager
def conn():
    """Return a SQLite connection when using SQLite (preserved for compatibility)."""
    backend, target = _resolve_backend()
    if backend != "sqlite":
        raise RuntimeError("Direct conn() is only supported for SQLite backends")
    c = _sqlite_conn(target)
    try:
        with c:
            yield c
    finally:
        c.close()


def init_db() -> None:
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _init(cur):
            cur.execute(
                """CREATE TABLE IF NOT EXISTS trades (
                    id INTEGER PRIMARY KEY,
                    symbol TEXT,
                    side TEXT,
                    entry DOUBLE PRECISION,
                    exit DOUBLE PRECISION,
                    quantity DOUBLE PRECISION,
                    stop_loss DOUBLE PRECISION,
                    take_profit DOUBLE PRECISION,
                    opened_at TEXT,
                    closed_at TEXT,
                    gross_pnl DOUBLE PRECISION,
                    entry_fee DOUBLE PRECISION,
                    exit_fee DOUBLE PRECISION,
                    net_pnl DOUBLE PRECISION,
                    reason TEXT,
                    risk_amount DOUBLE PRECISION,
                    expected_profit DOUBLE PRECISION,
                    expected_loss DOUBLE PRECISION,
                    duration_seconds DOUBLE PRECISION,
                    entry_signal TEXT,
                    exit_price DOUBLE PRECISION
                )"""
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_trades_closed_at ON trades (closed_at DESC)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_trades_closed_at_id ON trades (closed_at DESC, id DESC)")
            cur.execute(
                """CREATE TABLE IF NOT EXISTS equity_snapshots (
                    id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                    created_at TEXT,
                    balance DOUBLE PRECISION,
                    equity DOUBLE PRECISION,
                    unrealized_pnl DOUBLE PRECISION
                )"""
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_equity_snapshots_id_desc ON equity_snapshots (id DESC)")
            cur.execute("""CREATE TABLE IF NOT EXISTS bot_events (
                id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                created_at TEXT NOT NULL, environment TEXT NOT NULL, category TEXT NOT NULL,
                symbol TEXT, message TEXT NOT NULL, details TEXT NOT NULL DEFAULT '{}'
            )""")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_bot_events_id_desc ON bot_events (id DESC)")
            cur.execute("""CREATE TABLE IF NOT EXISTS learning_records (
                trade_id BIGINT PRIMARY KEY, environment TEXT NOT NULL, symbol TEXT NOT NULL,
                side TEXT NOT NULL, outcome TEXT NOT NULL, net_pnl DOUBLE PRECISION NOT NULL,
                regime TEXT NOT NULL, pattern_key TEXT NOT NULL, entry_context TEXT NOT NULL,
                exit_context TEXT NOT NULL, analysis TEXT NOT NULL, created_at TEXT NOT NULL
            )""")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_learning_records_created ON learning_records (created_at DESC)")
            cur.execute("""CREATE TABLE IF NOT EXISTS intelligence_decisions (
                symbol TEXT NOT NULL, candle_time BIGINT NOT NULL, decision_ms BIGINT NOT NULL,
                payload TEXT NOT NULL, PRIMARY KEY(symbol,candle_time))""")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_intelligence_decision_time ON intelligence_decisions (decision_ms)")
            cur.execute(
                """CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )"""
            )
            cur.execute(
                """CREATE TABLE IF NOT EXISTS open_positions (
                    id INTEGER PRIMARY KEY,
                    payload TEXT NOT NULL
                )"""
            )
            cur.execute("""CREATE TABLE IF NOT EXISTS strategy_entry_claims (
                environment TEXT NOT NULL, symbol TEXT NOT NULL, candle_key TEXT NOT NULL,
                created_at DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (environment, symbol, candle_key))""")
            cur.execute("""CREATE TABLE IF NOT EXISTS exchange_order_claims (
                environment TEXT NOT NULL, client_order_id TEXT NOT NULL,
                created_at DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (environment, client_order_id))""")
        _run_pg(_init)
        return

    def _init_sqlite(c):
        c.execute(
            """CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY, symbol TEXT, side TEXT, entry REAL, exit REAL, quantity REAL, stop_loss REAL, take_profit REAL, opened_at TEXT, closed_at TEXT, gross_pnl REAL, entry_fee REAL, exit_fee REAL, net_pnl REAL, reason TEXT, risk_amount REAL, expected_profit REAL, expected_loss REAL, duration_seconds REAL, entry_signal TEXT, exit_price REAL)"""
        )
        c.execute(
            """CREATE TABLE IF NOT EXISTS equity_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT, balance REAL, equity REAL, unrealized_pnl REAL)"""
        )
        c.execute("""CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)""")
        c.execute("""CREATE TABLE IF NOT EXISTS open_positions (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)""")
        c.execute("""CREATE TABLE IF NOT EXISTS strategy_entry_claims (
            environment TEXT NOT NULL, symbol TEXT NOT NULL, candle_key TEXT NOT NULL,
            created_at REAL NOT NULL, PRIMARY KEY (environment, symbol, candle_key))""")
        c.execute("""CREATE TABLE IF NOT EXISTS exchange_order_claims (
            environment TEXT NOT NULL, client_order_id TEXT NOT NULL,
            created_at REAL NOT NULL, PRIMARY KEY (environment, client_order_id))""")
        c.execute("CREATE INDEX IF NOT EXISTS idx_trades_closed_at_id ON trades (closed_at DESC, id DESC)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_equity_snapshots_id_desc ON equity_snapshots (id DESC)")
        c.execute("""CREATE TABLE IF NOT EXISTS bot_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT NOT NULL,
            environment TEXT NOT NULL, category TEXT NOT NULL, symbol TEXT,
            message TEXT NOT NULL, details TEXT NOT NULL DEFAULT '{}')""")
        c.execute("CREATE INDEX IF NOT EXISTS idx_bot_events_id_desc ON bot_events (id DESC)")
        c.execute("""CREATE TABLE IF NOT EXISTS learning_records (
            trade_id INTEGER PRIMARY KEY, environment TEXT NOT NULL, symbol TEXT NOT NULL,
            side TEXT NOT NULL, outcome TEXT NOT NULL, net_pnl REAL NOT NULL,
            regime TEXT NOT NULL, pattern_key TEXT NOT NULL, entry_context TEXT NOT NULL,
            exit_context TEXT NOT NULL, analysis TEXT NOT NULL, created_at TEXT NOT NULL)""")
        c.execute("CREATE INDEX IF NOT EXISTS idx_learning_records_created ON learning_records (created_at DESC)")
        c.execute("""CREATE TABLE IF NOT EXISTS intelligence_decisions (
            symbol TEXT NOT NULL, candle_time INTEGER NOT NULL, decision_ms INTEGER NOT NULL,
            payload TEXT NOT NULL, PRIMARY KEY(symbol,candle_time))""")
        c.execute("CREATE INDEX IF NOT EXISTS idx_intelligence_decision_time ON intelligence_decisions (decision_ms)")
    _run_sqlite(target, _init_sqlite)


def save_trade(t: dict) -> None:
    values = [t.get(k) for k in TRADE_KEYS]
    backend, target = _resolve_backend()
    if backend == "postgres":
        cols = ",".join(TRADE_KEYS)
        placeholders = ",".join("%s" for _ in TRADE_KEYS)
        updates = ",".join(f"{k}=EXCLUDED.{k}" for k in TRADE_KEYS if k != "id")
        sql = f"INSERT INTO trades ({cols}) VALUES ({placeholders}) ON CONFLICT (id) DO UPDATE SET {updates}"
        _run_pg(lambda cur: cur.execute(sql, values))
        return

    cols = ",".join(TRADE_KEYS)
    placeholders = ",".join("?" for _ in TRADE_KEYS)
    _run_sqlite(target, lambda c: c.execute(f"INSERT OR REPLACE INTO trades ({cols}) VALUES ({placeholders})", values))


def record_learning_trade(trade: dict, entry_context: dict, exit_context: dict, analysis: dict) -> bool:
    """Persist a completed Paper trade and its learning record atomically and idempotently."""
    now = trade.get("closed_at") or datetime.now(timezone.utc).isoformat()
    context = entry_context or {}
    regime = str(context.get("regime") or "UNKNOWN")
    score = context.get("score", "NA")
    setup = context.get("setup", "UNKNOWN")
    pattern_key = f"PAPER|{trade.get('side', 'UNKNOWN')}|{regime}|{setup}|{score}"
    values = [trade.get(k) for k in TRADE_KEYS]
    backend, target = _resolve_backend()
    encoded = (json.dumps(entry_context or {}, separators=(",", ":"), default=str),
               json.dumps(exit_context or {}, separators=(",", ":"), default=str),
               json.dumps(analysis or {}, separators=(",", ":"), default=str))
    sample = (int(trade["id"]), "PAPER", str(trade.get("symbol", "")), str(trade.get("side", "UNKNOWN")),
              "WIN" if float(trade.get("net_pnl", 0)) > 0 else "LOSS", float(trade.get("net_pnl", 0)),
              regime, pattern_key, *encoded, now)
    if backend == "postgres":
        cols = ",".join(TRADE_KEYS)
        marks = ",".join("%s" for _ in TRADE_KEYS)
        trade_sql = f"INSERT INTO trades ({cols}) VALUES ({marks}) ON CONFLICT (id) DO NOTHING"
        def _write(cur):
            cur.execute(trade_sql, values)
            cur.execute("""INSERT INTO learning_records
                (trade_id,environment,symbol,side,outcome,net_pnl,regime,pattern_key,entry_context,exit_context,analysis,created_at)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(trade_id) DO NOTHING""", sample)
            return cur.rowcount == 1
        return _run_pg(_write)
    cols = ",".join(TRADE_KEYS)
    marks = ",".join("?" for _ in TRADE_KEYS)
    def _write_sqlite(c):
        c.execute(f"INSERT OR IGNORE INTO trades ({cols}) VALUES ({marks})", values)
        cur = c.execute("""INSERT OR IGNORE INTO learning_records
            (trade_id,environment,symbol,side,outcome,net_pnl,regime,pattern_key,entry_context,exit_context,analysis,created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""", sample)
        return cur.rowcount == 1
    return _run_sqlite(target, _write_sqlite)


def get_learning_records(limit: int = 1000) -> list[dict]:
    bounded = max(1, min(int(limit), 5000))
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute("SELECT * FROM learning_records ORDER BY created_at DESC, trade_id DESC LIMIT %s", (bounded,))
            rows = list(cur.fetchall())
            for row in rows:
                for key in ("entry_context", "exit_context", "analysis"):
                    if isinstance(row.get(key), str):
                        try: row[key] = json.loads(row[key])
                        except json.JSONDecodeError: row[key] = {}
            return rows
        return _run_pg(_query)
    def _query_sqlite(c):
        rows = [dict(row) for row in c.execute("SELECT * FROM learning_records ORDER BY created_at DESC, trade_id DESC LIMIT ?", (bounded,)).fetchall()]
        for row in rows:
            for key in ("entry_context", "exit_context", "analysis"):
                try: row[key] = json.loads(row[key] or "{}")
                except (json.JSONDecodeError, TypeError): row[key] = {}
        return rows
    return _run_sqlite(target, _query_sqlite)


def record_exchange_learning_trade(trade_id: int, trade: dict, entry_context: dict, exit_context: dict, analysis: dict) -> bool:
    """Persist one verified exchange round trip; exchange fills themselves never become labels."""
    now = trade.get("closed_at") or datetime.now(timezone.utc).isoformat()
    context = entry_context or {}
    regime = str(context.get("regime") or "UNKNOWN")
    score = context.get("score", "NA")
    setup = context.get("setup", "UNKNOWN")
    pattern_key = f"{trade.get('environment', 'UNKNOWN')}|{trade.get('side', 'UNKNOWN')}|{regime}|{setup}|{score}"
    values = (int(trade_id), str(trade.get("environment", "UNKNOWN")), str(trade.get("symbol", "")),
        str(trade.get("side", "UNKNOWN")), "WIN" if float(trade.get("net_pnl", 0)) > 0 else "LOSS",
        float(trade.get("net_pnl", 0)), regime, pattern_key,
        json.dumps(entry_context or {}, separators=(",", ":"), default=str),
        json.dumps(exit_context or {}, separators=(",", ":"), default=str),
        json.dumps(analysis or {}, separators=(",", ":"), default=str), now)
    backend, target = _resolve_backend()
    sql = """INSERT INTO learning_records
        (trade_id,environment,symbol,side,outcome,net_pnl,regime,pattern_key,entry_context,exit_context,analysis,created_at)
        VALUES({}) ON CONFLICT(trade_id) DO NOTHING"""
    if backend == "postgres":
        return _run_pg(lambda cur: (cur.execute(sql.format(",".join("%s" for _ in values)), values), cur.rowcount == 1)[1])
    return _run_sqlite(target, lambda c: c.execute(sql.format(",".join("?" for _ in values)), values).rowcount == 1)


def get_trades(limit: int = 500) -> list[dict]:
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute(
                "SELECT * FROM trades ORDER BY closed_at DESC NULLS LAST, id DESC LIMIT %s",
                (limit,),
            )
            return list(cur.fetchall())
        return _run_pg(_query)

    return _run_sqlite(
        target,
        lambda c: [dict(r) for r in c.execute("SELECT * FROM trades ORDER BY closed_at DESC, id DESC LIMIT ?", (limit,)).fetchall()],
    )


def save_equity(balance: float, equity: float, unrealized: float) -> None:
    now = datetime.now(timezone.utc).isoformat()
    backend, target = _resolve_backend()
    if backend == "postgres":
        _run_pg(
            lambda cur: cur.execute(
                "INSERT INTO equity_snapshots(created_at,balance,equity,unrealized_pnl) VALUES(%s,%s,%s,%s)",
                (now, balance, equity, unrealized),
            )
        )
        return

    _run_sqlite(
        target,
        lambda c: c.execute(
            "INSERT INTO equity_snapshots(created_at,balance,equity,unrealized_pnl) VALUES(?,?,?,?)",
            (now, balance, equity, unrealized),
        ),
    )


def get_equity(limit: int = 500) -> list[dict]:
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute("SELECT * FROM equity_snapshots ORDER BY id DESC LIMIT %s", (limit,))
            return list(cur.fetchall())[::-1]
        return _run_pg(_query)

    return _run_sqlite(
        target,
        lambda c: [
            dict(r)
            for r in c.execute("SELECT * FROM equity_snapshots ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        ][::-1],
    )


def get_setting(key: str, default):
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute("SELECT value FROM settings WHERE key=%s", (key,))
            r = cur.fetchone()
            return json.loads(r["value"]) if r else default
        return _run_pg(_query)

    def _query_sqlite(c):
        r = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return json.loads(r["value"]) if r else default

    return _run_sqlite(target, _query_sqlite)


def set_setting(key: str, value) -> None:
    encoded = json.dumps(value)
    backend, target = _resolve_backend()
    if backend == "postgres":
        _run_pg(
            lambda cur: cur.execute(
                "INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
                (key, encoded),
            )
        )
        return

    _run_sqlite(target, lambda c: c.execute("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (key, encoded)))


def log_bot_event(environment: str, category: str, message: str, symbol: str | None = None, details: dict | None = None) -> None:
    """Persist a concise, credential-free automation audit event."""
    created_at = datetime.now(timezone.utc).isoformat()
    encoded = json.dumps(details or {}, separators=(",", ":"), default=str)
    backend, target = _resolve_backend()
    values = (created_at, environment, category, symbol, message[:500], encoded)
    if backend == "postgres":
        def _write(cur):
            cur.execute("INSERT INTO bot_events(created_at,environment,category,symbol,message,details) VALUES(%s,%s,%s,%s,%s,%s)", values)
            cur.execute("DELETE FROM bot_events WHERE id < (SELECT COALESCE(MAX(id),0)-4999 FROM bot_events)")
        _run_pg(_write)
        return
    def _write_sqlite(c):
        c.execute("INSERT INTO bot_events(created_at,environment,category,symbol,message,details) VALUES(?,?,?,?,?,?)", values)
        c.execute("DELETE FROM bot_events WHERE id < (SELECT COALESCE(MAX(id),0)-4999 FROM bot_events)")
    _run_sqlite(target, _write_sqlite)


def get_bot_events(limit: int = 250) -> list[dict]:
    bounded = max(1, min(int(limit), 1000))
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute("SELECT * FROM bot_events ORDER BY id DESC LIMIT %s", (bounded,))
            rows = list(cur.fetchall())
            for row in rows:
                if isinstance(row.get("details"), str):
                    try: row["details"] = json.loads(row["details"])
                    except json.JSONDecodeError: row["details"] = {}
            return rows
        return _run_pg(_query)
    def _query_sqlite(c):
        rows = [dict(row) for row in c.execute("SELECT * FROM bot_events ORDER BY id DESC LIMIT ?", (bounded,)).fetchall()]
        for row in rows:
            try: row["details"] = json.loads(row.get("details") or "{}")
            except json.JSONDecodeError: row["details"] = {}
        return rows
    return _run_sqlite(target, _query_sqlite)


def record_intelligence_decision(record: dict) -> bool:
    """Persist one immutable closed-candle snapshot for point-in-time replay."""
    symbol, candle_time = record.get("symbol"), record.get("candle_time")
    if not symbol or candle_time is None:
        return False
    payload = json.dumps(record, separators=(",", ":"), default=str)
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _insert(cur):
            cur.execute("INSERT INTO intelligence_decisions(symbol,candle_time,decision_ms,payload) VALUES(%s,%s,%s,%s) ON CONFLICT(symbol,candle_time) DO NOTHING RETURNING symbol", (symbol, int(candle_time), int(record.get("decision_ms", 0)), payload))
            return cur.fetchone() is not None
        return _run_pg(_insert)
    def _insert_sqlite(c):
        cur = c.execute("INSERT OR IGNORE INTO intelligence_decisions(symbol,candle_time,decision_ms,payload) VALUES(?,?,?,?)", (symbol, int(candle_time), int(record.get("decision_ms", 0)), payload))
        return cur.rowcount == 1
    return _run_sqlite(target, _insert_sqlite)


def get_intelligence_decisions(limit: int = 200000) -> list[dict]:
    bounded = max(1, min(int(limit), 500000))
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute("SELECT payload FROM intelligence_decisions ORDER BY decision_ms ASC LIMIT %s", (bounded,))
            return [json.loads(row["payload"]) for row in cur.fetchall()]
        return _run_pg(_query)
    def _query_sqlite(c):
        rows = c.execute("SELECT payload FROM intelligence_decisions ORDER BY decision_ms ASC LIMIT ?", (bounded,)).fetchall()
        return [json.loads(row[0]) for row in rows]
    return _run_sqlite(target, _query_sqlite)


def count_intelligence_decisions() -> int:
    backend, target = _resolve_backend()
    if backend == "postgres":
        return _run_pg(lambda cur: (cur.execute("SELECT COUNT(*) AS total FROM intelligence_decisions"), cur.fetchone()["total"])[1])
    return _run_sqlite(target, lambda c: int(c.execute("SELECT COUNT(*) FROM intelligence_decisions").fetchone()[0]))


def reserve_strategy_entry(environment: str, symbol: str, candle_key: str) -> bool:
    """Atomically reserve one strategy entry per environment, symbol, and candle."""
    import time

    backend, target = _resolve_backend()
    values = (environment, symbol, candle_key, time.time())
    if backend == "postgres":
        def _reserve(cur):
            cur.execute(
                """INSERT INTO strategy_entry_claims(environment,symbol,candle_key,created_at)
                   VALUES(%s,%s,%s,%s) ON CONFLICT(environment,symbol,candle_key) DO NOTHING
                   RETURNING environment""",
                values,
            )
            return cur.fetchone() is not None
        return _run_pg(_reserve)

    def _reserve_sqlite(c):
        cursor = c.execute(
            """INSERT OR IGNORE INTO strategy_entry_claims(environment,symbol,candle_key,created_at)
               VALUES(?,?,?,?)""",
            values,
        )
        return cursor.rowcount == 1
    return _run_sqlite(target, _reserve_sqlite)


def reserve_exchange_order(environment: str, client_order_id: str) -> bool:
    """Atomically prevent re-submitting an exchange client order ID."""
    import time

    backend, target = _resolve_backend()
    values = (environment, client_order_id, time.time())
    if backend == "postgres":
        def _reserve(cur):
            cur.execute(
                """INSERT INTO exchange_order_claims(environment,client_order_id,created_at)
                   VALUES(%s,%s,%s) ON CONFLICT(environment,client_order_id) DO NOTHING
                   RETURNING client_order_id""",
                values,
            )
            return cur.fetchone() is not None
        return _run_pg(_reserve)

    def _reserve_sqlite(c):
        cursor = c.execute(
            """INSERT OR IGNORE INTO exchange_order_claims(environment,client_order_id,created_at)
               VALUES(?,?,?)""",
            values,
        )
        return cursor.rowcount == 1
    return _run_sqlite(target, _reserve_sqlite)


def save_account(balance: float, realized_today: float, day) -> None:
    set_setting("account_state", {"balance": balance, "realized_today": realized_today, "day": day.isoformat()})


def load_account(default_balance: float) -> dict:
    return get_setting("account_state", {"balance": default_balance, "realized_today": 0.0, "day": None})


def save_positions(positions: list[dict]) -> None:
    rows = [(p["id"], json.dumps(p)) for p in positions]
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _write(cur):
            cur.execute("DELETE FROM open_positions")
            if rows:
                cur.executemany("INSERT INTO open_positions(id,payload) VALUES(%s,%s)", rows)
        _run_pg(_write)
        return

    def _write_sqlite(c):
        c.execute("DELETE FROM open_positions")
        if rows:
            c.executemany("INSERT INTO open_positions(id,payload) VALUES(?,?)", rows)

    _run_sqlite(target, _write_sqlite)


def load_positions() -> list[dict]:
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute("SELECT payload FROM open_positions ORDER BY id")
            return [json.loads(r["payload"]) for r in cur.fetchall()]
        return _run_pg(_query)

    return _run_sqlite(
        target,
        lambda c: [json.loads(r["payload"]) for r in c.execute("SELECT payload FROM open_positions ORDER BY id").fetchall()],
    )


def max_trade_id() -> int:
    backend, target = _resolve_backend()
    if backend == "postgres":
        def _query(cur):
            cur.execute("SELECT COALESCE(MAX(id),0) AS max_id FROM trades")
            row = cur.fetchone()
            return int((row["max_id"] if row else 0) or 0)
        return _run_pg(_query)

    def _query_sqlite(c):
        row = c.execute("SELECT COALESCE(MAX(id),0) AS max_id FROM trades").fetchone()
        return int(row["max_id"] or 0)

    return _run_sqlite(target, _query_sqlite)
