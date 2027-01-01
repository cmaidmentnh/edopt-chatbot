"""Long messages and heavy use are refused with a sentence the chat shows; a chat's id stays out of addresses."""
import pytest
from fastapi.testclient import TestClient

import app as chatbot
from models import ChatMessage, ChatSession


@pytest.fixture
def client(db, monkeypatch):
    async def answer(sid, message, ip_address=None):
        return "ok"
    monkeypatch.setattr(chatbot, "process_chat", answer)
    chatbot.limiter.reset()
    yield TestClient(chatbot.app)
    chatbot.limiter.reset()


def test_long_messages_are_refused(client):
    assert client.post("/chat", json={"message": "a" * 4000}).status_code == 200
    r = client.post("/chat", json={"message": "a" * 4001})
    assert r.status_code == 413 and "4,000 characters" in r.json()["detail"]


def test_an_address_has_a_minute_and_a_daily_limit(client, monkeypatch):
    clock = [1_800_000_000.0]
    monkeypatch.setattr("time.time", lambda: clock[0])

    def send(address):
        return client.post("/chat", json={"message": "hi"}, headers={"X-Real-IP": address})

    for _ in range(15):
        assert send("192.0.2.1").status_code == 200
    r = send("192.0.2.1")
    assert r.status_code == 429 and "wait a minute" in r.json()["detail"]

    for _ in range(100):
        clock[0] += 61
        assert send("192.0.2.3").status_code == 200
    clock[0] += 61
    r = send("192.0.2.3")
    assert r.status_code == 429 and "tomorrow" in r.json()["detail"]
    assert send("192.0.2.2").status_code == 200
    clock[0] += 86400
    assert send("192.0.2.3").status_code == 200


def test_a_chat_is_fetched_without_its_id_in_the_address(client, db):
    db.add(ChatSession(id="abc"))
    db.add(ChatMessage(session_id="abc", role="user", content="hello"))
    db.commit()
    r = client.post("/api/session", json={"session_id": "abc"})
    assert r.json()["messages"] == [{"role": "user", "content": "hello"}]
    assert client.get("/api/session/abc").status_code == 404
    assert client.post("/api/session", json={"session_id": "nope"}).status_code == 404
    assert "?session_id=" not in client.get("/widget.js").text
