"""Idempotent migration and verification script: SQLite -> Supabase PostgreSQL."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3

import psycopg
from psycopg.rows import dict_row

from app import storage


DEFAULT_SQLITE_PATH = Path(__file__).resolve().parent / "quantpilot.db"


def _sqlite_read_all(sqlite_path: Path) -> dict[str, list[dict]]:
    if not sqlite_path.exists():
        raise FileNotFoundError(f"SQLite database not found: {sqlite_path}")
    uri = f"file:{sqlite_path.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return {
            "trades": [dict(r) for r in conn.execute("SELECT * FROM trades ORDER BY id ASC").fetchall()],
            "equity_snapshots": [
                dict(r) for r in conn.execute("SELECT * FROM equity_snapshots ORDER BY id ASC").fetchall()
            ],
            "settings": [dict(r) for r in conn.execute("SELECT * FROM settings ORDER BY key ASC").fetchall()],
            "open_positions": [
                dict(r) for r in conn.execute("SELECT * FROM open_positions ORDER BY id ASC").fetchall()
            ],
        }
    finally:
        conn.close()


def migrate(sqlite_path: Path) -> dict[str, int]:
    backend, dsn = storage._resolve_backend()
    if backend != "postgres":
        raise RuntimeError(
            "DATABASE_URL is not configured for PostgreSQL. Check backend/.env before running migration."
        )

    data = _sqlite_read_all(sqlite_path)
    storage.init_db()

    with psycopg.connect(dsn, **storage._pg_connect_kwargs(dsn)) as pg:
        with pg.transaction():
            with pg.cursor() as cur:
                # 1. trades
                if data["trades"]:
                    cols = ",".join(storage.TRADE_KEYS)
                    placeholders = ",".join("%s" for _ in storage.TRADE_KEYS)
                    updates = ",".join(f"{k}=EXCLUDED.{k}" for k in storage.TRADE_KEYS if k != "id")
                    sql = (
                        f"INSERT INTO trades ({cols}) VALUES ({placeholders}) "
                        f"ON CONFLICT (id) DO UPDATE SET {updates}"
                    )
                    cur.executemany(sql, [[r.get(k) for k in storage.TRADE_KEYS] for r in data["trades"]])

                # 2. equity_snapshots (preserve original IDs, then reset identity sequence)
                if data["equity_snapshots"]:
                    cur.executemany(
                        """
                        INSERT INTO equity_snapshots (id, created_at, balance, equity, unrealized_pnl)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO UPDATE SET
                            created_at = EXCLUDED.created_at,
                            balance = EXCLUDED.balance,
                            equity = EXCLUDED.equity,
                            unrealized_pnl = EXCLUDED.unrealized_pnl
                        """,
                        [
                            (r["id"], r["created_at"], r["balance"], r["equity"], r["unrealized_pnl"])
                            for r in data["equity_snapshots"]
                        ],
                    )
                cur.execute(
                    """
                    SELECT setval(
                        pg_get_serial_sequence('equity_snapshots', 'id'),
                        COALESCE((SELECT MAX(id) FROM equity_snapshots), 1),
                        (SELECT COUNT(*) > 0 FROM equity_snapshots)
                    )
                    """
                )

                # 3. settings
                if data["settings"]:
                    cur.executemany(
                        """
                        INSERT INTO settings (key, value)
                        VALUES (%s, %s)
                        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                        """,
                        [(r["key"], r["value"]) for r in data["settings"]],
                    )

                # 4. open_positions
                if data["open_positions"]:
                    cur.executemany(
                        """
                        INSERT INTO open_positions (id, payload)
                        VALUES (%s, %s)
                        ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload
                        """,
                        [(r["id"], r["payload"]) for r in data["open_positions"]],
                    )

    return {table: len(rows) for table, rows in data.items()}


def verify(sqlite_path: Path) -> None:
    backend, dsn = storage._resolve_backend()
    if backend != "postgres":
        raise RuntimeError("DATABASE_URL is not configured for PostgreSQL.")

    src = _sqlite_read_all(sqlite_path)

    with psycopg.connect(dsn, **storage._pg_connect_kwargs(dsn)) as pg:
        with pg.cursor(row_factory=dict_row) as cur:
            # Verify tables exist
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public'
                ORDER BY table_name
                """
            )
            tables = {r["table_name"] for r in cur.fetchall()}
            expected_tables = {"trades", "equity_snapshots", "settings", "open_positions"}
            missing = expected_tables - tables
            if missing:
                raise AssertionError(f"Missing tables in PostgreSQL: {sorted(missing)}")

            # Verify indexes & primary keys
            cur.execute(
                """
                SELECT tablename, indexname
                FROM pg_indexes
                WHERE schemaname = 'public'
                ORDER BY tablename, indexname
                """
            )
            indexes = cur.fetchall()
            print("PG_INDEXES:", [(r["tablename"], r["indexname"]) for r in indexes])

            # Verify trades
            cur.execute("SELECT * FROM trades ORDER BY id ASC")
            pg_trades = cur.fetchall()
            assert len(pg_trades) == len(src["trades"]), f"trades count mismatch: {len(pg_trades)} != {len(src['trades'])}"
            for s_row, p_row in zip(src["trades"], pg_trades):
                for k in storage.TRADE_KEYS:
                    sv, pv = s_row[k], p_row[k]
                    if isinstance(sv, float) and isinstance(pv, float):
                        assert abs(sv - pv) <= 1e-12, f"trades.{k} mismatch for id={s_row['id']}"
                    else:
                        assert sv == pv, f"trades.{k} mismatch for id={s_row['id']}: {sv!r} != {pv!r}"

            # Verify equity_snapshots
            cur.execute("SELECT * FROM equity_snapshots ORDER BY id ASC")
            pg_eq = cur.fetchall()
            assert len(pg_eq) == len(src["equity_snapshots"]), (
                f"equity_snapshots count mismatch: {len(pg_eq)} != {len(src['equity_snapshots'])}"
            )
            for s_row, p_row in zip(src["equity_snapshots"], pg_eq):
                assert s_row["id"] == p_row["id"]
                assert s_row["created_at"] == p_row["created_at"]
                for col in ("balance", "equity", "unrealized_pnl"):
                    assert abs(float(s_row[col]) - float(p_row[col])) <= 1e-12, f"equity_snapshots.{col} mismatch at id={s_row['id']}"

            # Verify identity sequence is aligned >= MAX(id)
            cur.execute("SELECT pg_get_serial_sequence('equity_snapshots', 'id') AS seq_name")
            seq_name = cur.fetchone()["seq_name"]
            cur.execute(f"SELECT last_value, is_called FROM {seq_name}")
            seq_state = cur.fetchone()
            max_eq_id = max((r["id"] for r in src["equity_snapshots"]), default=0)
            if max_eq_id > 0:
                assert seq_state["last_value"] >= max_eq_id and seq_state["is_called"] is True, (
                    f"Sequence misaligned: {seq_state} vs max_id={max_eq_id}"
                )
            print("PG_EQUITY_SEQUENCE:", seq_name, seq_state)

            # Verify settings
            cur.execute("SELECT key, value FROM settings ORDER BY key ASC")
            pg_settings = cur.fetchall()
            assert len(pg_settings) == len(src["settings"]), (
                f"settings count mismatch: {len(pg_settings)} != {len(src['settings'])}"
            )
            for s_row, p_row in zip(src["settings"], pg_settings):
                assert s_row["key"] == p_row["key"]
                assert json.loads(s_row["value"]) == json.loads(p_row["value"])

            # Verify open_positions
            cur.execute("SELECT id, payload FROM open_positions ORDER BY id ASC")
            pg_pos = cur.fetchall()
            assert len(pg_pos) == len(src["open_positions"]), (
                f"open_positions count mismatch: {len(pg_pos)} != {len(src['open_positions'])}"
            )
            for s_row, p_row in zip(src["open_positions"], pg_pos):
                assert s_row["id"] == p_row["id"]
                assert json.loads(s_row["payload"]) == json.loads(p_row["payload"])

    print(
        "VERIFICATION_PASSED:",
        {table: len(rows) for table, rows in src.items()},
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Migrate QuantPilot SQLite DB to Supabase PostgreSQL")
    parser.add_argument("--sqlite-path", type=Path, default=DEFAULT_SQLITE_PATH)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()

    if not args.verify_only:
        counts = migrate(args.sqlite_path)
        print("MIGRATED_COUNTS:", counts)
    verify(args.sqlite_path)


if __name__ == "__main__":
    main()
