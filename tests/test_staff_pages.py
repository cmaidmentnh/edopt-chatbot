"""What visitors wrote to the chatbot, and their quiz answers, open only with the staff password."""
import pytest
from fastapi.testclient import TestClient

import app as chatbot

PAGES = ["/conversations", "/api/conversations", "/self-test-results", "/api/self-test-results/all"]


@pytest.fixture
def client(db, monkeypatch):
    monkeypatch.setenv("STAFF_PASSWORD", "open-sesame")
    return TestClient(chatbot.app)           # not entered: the startup step loads the real search data


@pytest.mark.parametrize("page", PAGES)
def test_staff_pages_need_the_password(client, monkeypatch, page):
    for auth in (None, ("edopt", "wrong"), ("edopt", "")):
        r = client.get(page, auth=auth)
        assert r.status_code == 401 and "Basic" in r.headers["www-authenticate"]
    r = client.get(page, auth=("anyone", "open-sesame"))
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
    monkeypatch.setenv("STAFF_PASSWORD", "")
    assert client.get(page, auth=("edopt", "")).status_code == 401


def test_the_public_pages_stay_open(client):
    assert client.get("/self-test").status_code == 200
    assert client.get("/widget.js").status_code == 200
