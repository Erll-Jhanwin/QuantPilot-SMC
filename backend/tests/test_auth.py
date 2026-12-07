from fastapi.testclient import TestClient
from pydantic import SecretStr

from app import main


def test_dashboard_api_rejects_requests_without_a_session():
    client = TestClient(main.app)

    response = client.get("/api/health")

    assert response.status_code == 401
    assert response.json() == {"detail": "Authentication required"}


def test_login_grants_and_logout_revokes_session(monkeypatch):
    monkeypatch.setattr(main.settings, "admin_username", SecretStr("private-user"))
    monkeypatch.setattr(main.settings, "admin_password", SecretStr("private-password"))
    saved_settings = {}
    monkeypatch.setattr(main.storage, "get_setting", lambda key, default: saved_settings.get(key, default))
    monkeypatch.setattr(main.storage, "set_setting", lambda key, value: saved_settings.__setitem__(key, value))
    client = TestClient(main.app)

    login = client.post("/api/auth/login", json={"username": "private-user", "password": "private-password"})

    assert login.status_code == 200
    assert login.json() == {"authenticated": True}
    assert "private-password" not in login.text
    assert "httponly" in login.headers["set-cookie"].lower()
    assert client.get("/api/health").status_code == 200
    assert saved_settings["auth_sessions"]

    second_worker_client = TestClient(main.app)
    second_worker_client.cookies.set("quantpilot_session", client.cookies.get("quantpilot_session"))
    assert second_worker_client.get("/api/health").status_code == 200

    logout = client.post("/api/auth/logout")

    assert logout.status_code == 200
    assert logout.json() == {"authenticated": False}
    assert client.get("/api/health").status_code == 401
    assert second_worker_client.get("/api/health").status_code == 401
    assert saved_settings["auth_sessions"] == []


def test_invalid_credentials_do_not_create_a_session(monkeypatch):
    monkeypatch.setattr(main.settings, "admin_username", SecretStr("private-user"))
    monkeypatch.setattr(main.settings, "admin_password", SecretStr("private-password"))
    saved_settings = {}
    monkeypatch.setattr(main.storage, "get_setting", lambda key, default: saved_settings.get(key, default))
    monkeypatch.setattr(main.storage, "set_setting", lambda key, value: saved_settings.__setitem__(key, value))
    client = TestClient(main.app)

    response = client.post("/api/auth/login", json={"username": "private-user", "password": "wrong"})

    assert response.status_code == 401
    assert saved_settings == {}


def test_session_store_outage_is_not_reported_as_logout(monkeypatch):
    def unavailable(key, default):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(main.storage, "get_setting", unavailable)
    client = TestClient(main.app)
    client.cookies.set("quantpilot_session", "opaque-session")

    response = client.get("/api/health")

    assert response.status_code == 503
    assert response.json() == {"detail": "Authentication service temporarily unavailable"}


def test_https_proxy_uses_secure_cross_site_session_cookie(monkeypatch):
    monkeypatch.setattr(main.settings, "admin_username", SecretStr("private-user"))
    monkeypatch.setattr(main.settings, "admin_password", SecretStr("private-password"))
    saved_settings = {}
    monkeypatch.setattr(main.storage, "get_setting", lambda key, default: saved_settings.get(key, default))
    monkeypatch.setattr(main.storage, "set_setting", lambda key, value: saved_settings.__setitem__(key, value))
    client = TestClient(main.app, base_url="https://api.test")

    response = client.post(
        "/api/auth/login",
        json={"username": "private-user", "password": "private-password"},
        headers={"x-forwarded-proto": "https"},
    )

    cookie = response.headers["set-cookie"].lower()
    assert response.status_code == 200
    assert "secure" in cookie
    assert "samesite=none" in cookie
    assert "httponly" in cookie
    assert client.get("/api/auth/session").json()["authenticated"]
    logout = client.post("/api/auth/logout")
    assert logout.status_code == 200
    assert "secure" in logout.headers["set-cookie"].lower()
    assert client.get("/api/auth/session").json()["authenticated"] is False
