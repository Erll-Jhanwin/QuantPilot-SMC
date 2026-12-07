from fastapi.testclient import TestClient
from pydantic import SecretStr

from app import main


def test_dashboard_api_rejects_requests_without_a_session():
    main.sessions.clear()
    client = TestClient(main.app)

    response = client.get("/api/health")

    assert response.status_code == 401
    assert response.json() == {"detail": "Authentication required"}


def test_login_grants_and_logout_revokes_session(monkeypatch):
    main.sessions.clear()
    monkeypatch.setattr(main.settings, "admin_username", SecretStr("private-user"))
    monkeypatch.setattr(main.settings, "admin_password", SecretStr("private-password"))
    saved_settings = {}
    monkeypatch.setattr(main.storage, "set_setting", lambda key, value: saved_settings.__setitem__(key, value))
    client = TestClient(main.app)

    login = client.post("/api/auth/login", json={"username": "private-user", "password": "private-password"})

    assert login.status_code == 200
    assert login.json() == {"authenticated": True}
    assert "private-password" not in login.text
    assert "httponly" in login.headers["set-cookie"].lower()
    assert client.get("/api/health").status_code == 200
    assert saved_settings["auth_sessions"]

    logout = client.post("/api/auth/logout")

    assert logout.status_code == 200
    assert logout.json() == {"authenticated": False}
    assert client.get("/api/health").status_code == 401
    assert saved_settings["auth_sessions"] == []
    main.sessions.clear()


def test_invalid_credentials_do_not_create_a_session(monkeypatch):
    main.sessions.clear()
    monkeypatch.setattr(main.settings, "admin_username", SecretStr("private-user"))
    monkeypatch.setattr(main.settings, "admin_password", SecretStr("private-password"))
    client = TestClient(main.app)

    response = client.post("/api/auth/login", json={"username": "private-user", "password": "wrong"})

    assert response.status_code == 401
    assert main.sessions == set()
