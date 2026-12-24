import pytest
from app import storage
from app.config import Settings


def test_resolve_backend_prefers_monkeypatched_db_path(tmp_path, monkeypatch):
    target = str(tmp_path / "override.db")
    monkeypatch.setattr(storage, "DB_PATH", target)
    monkeypatch.setattr(storage, "DATABASE_URL", "postgresql://user:pass@db.example.com:5432/postgres")
    backend, resolved = storage._resolve_backend()
    assert backend == "sqlite"
    assert resolved == target


def test_persistent_order_claims_are_atomic_and_environment_scoped(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", str(tmp_path / "claims.db"))
    storage.init_db()

    assert storage.reserve_strategy_entry("DEMO", "BTC-USDT", "candle-1") is True
    assert storage.reserve_strategy_entry("DEMO", "BTC-USDT", "candle-1") is False
    assert storage.reserve_strategy_entry("LIVE", "BTC-USDT", "candle-1") is True
    assert storage.reserve_strategy_entry("DEMO", "ETH-USDT", "candle-1") is True

    assert storage.reserve_exchange_order("DEMO", "same-order-id") is True
    assert storage.reserve_exchange_order("DEMO", "same-order-id") is False
    assert storage.reserve_exchange_order("LIVE", "same-order-id") is True


def test_intelligence_archive_is_deduplicated_and_persistent(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", str(tmp_path / "intelligence.db"))
    storage.init_db()
    record = {"symbol": "BTC-USDT", "candle_time": 123, "decision_ms": 456, "point_in_time_valid": True}
    assert storage.record_intelligence_decision(record) is True
    assert storage.record_intelligence_decision({**record, "decision_ms": 789}) is False
    assert storage.count_intelligence_decisions() == 1
    assert storage.get_intelligence_decisions() == [record]


def test_resolve_backend_normalizes_postgres_schemes(monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", storage._INITIAL_DB_PATH)
    monkeypatch.setattr(storage, "DATABASE_URL", "postgres://user:pass@aws-1-ap-southeast-1.pooler.supabase.com:5432/postgres")
    backend, resolved = storage._resolve_backend()
    assert backend == "postgres"
    assert resolved.startswith("postgresql://")


def test_resolve_backend_rejects_unsupported_scheme(monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", storage._INITIAL_DB_PATH)
    monkeypatch.setattr(storage, "DATABASE_URL", "mysql://user:pass@localhost/db")
    with pytest.raises(ValueError, match="Unsupported DATABASE_URL scheme"):
        storage._resolve_backend()


def test_pg_connect_kwargs_applies_ssl_for_remote_hosts():
    remote_kwargs = storage._pg_connect_kwargs(
        "postgresql://user:pass@aws-1-ap-southeast-1.pooler.supabase.com:5432/postgres"
    )
    assert remote_kwargs["sslmode"] == "require"
    assert remote_kwargs["prepare_threshold"] is None

    explicit_kwargs = storage._pg_connect_kwargs(
        "postgresql://user:pass@aws-1-ap-southeast-1.pooler.supabase.com:5432/postgres?sslmode=verify-full"
    )
    assert "sslmode" not in explicit_kwargs

    local_kwargs = storage._pg_connect_kwargs("postgresql://user:pass@127.0.0.1:5432/postgres")
    assert "sslmode" not in local_kwargs


def test_parsed_cors_origins_strips_whitespace_and_trailing_slashes():
    cfg = Settings(_env_file=None, cors_origins=" https://app.onrender.com/ , http://localhost:5173 ")
    assert cfg.parsed_cors_origins == ["https://app.onrender.com", "http://localhost:5173"]
    empty_cfg = Settings(_env_file=None, cors_origins="   ")
    assert empty_cfg.parsed_cors_origins == ["http://localhost:5173", "http://127.0.0.1:5173"]
