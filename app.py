#!/usr/bin/env python3
"""
EdOpt Chatbot — FastAPI Application
"""
import logging
import os
import secrets
import uuid

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, FileResponse, JSONResponse, RedirectResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

from config import CORS_ORIGINS, MAX_MESSAGE_CHARS, PORT, RATE_LIMIT
from models import init_db, SessionLocal, ChatSession, ChatMessage, SelfTestResult
from chat import process_chat, get_greeting
from embeddings import load_embeddings_into_memory
from email_export import send_conversation_email

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# FastAPI app
app = FastAPI(
    title="EdOpt Chatbot API",
    version="1.0.0",
    description="Chatbot for EdOpt.org — NH education options",
)

# CORS
origins = CORS_ORIGINS + ["http://localhost:5012", "http://127.0.0.1:5012"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

# Rate limiting
def real_client_ip(request):
    """The caller's address, not nginx's.

    slowapi's get_remote_address reads request.client.host, which behind a proxy
    is always 127.0.0.1 — every per-IP limit then shares one counter. nginx sets
    X-Real-IP from the connection it actually sees, so it cannot be forged; the
    left-most X-Forwarded-For entry can be and is not used.

    CF-Connecting-IP is deliberately ignored: chatbot.edopt.org is not proxied
    through Cloudflare and nginx passes that header through from the client, so
    trusting it would let anyone pick their own rate-limit key.
    """
    try:
        return request.headers.get("x-real-ip") or get_remote_address(request)
    except Exception:
        return get_remote_address(request)


limiter = Limiter(key_func=real_client_ip)
app.state.limiter = limiter


def too_many_messages(request: Request, exc: RateLimitExceeded):
    """For the chat, "detail" is a sentence the chat window shows the visitor."""
    if request.url.path != "/chat":
        return _rate_limit_exceeded_handler(request, exc)
    if exc.limit.limit.get_expiry() > 3600:
        detail = "That's all the questions I can take from your connection today. Please come back tomorrow."
    else:
        detail = "You're sending messages faster than I can answer. Please wait a minute and try again."
    return JSONResponse({"detail": detail}, status_code=429)


app.add_exception_handler(RateLimitExceeded, too_many_messages)

# Static files
app.mount("/static", StaticFiles(directory="static"), name="static")


# Pydantic models
class ChatRequest(BaseModel):
    message: str
    session_id: str | None = None


class ChatResponse(BaseModel):
    answer: str
    session_id: str


class EmailExportRequest(BaseModel):
    session_id: str
    email: str


# Startup
@app.on_event("startup")
async def startup():
    logger.info("Initializing database...")
    init_db()
    logger.info("Loading embeddings into memory...")
    load_embeddings_into_memory()
    logger.info("EdOpt Chatbot ready on port %s", PORT)


# Endpoints
@app.get("/health")
async def health():
    return {"status": "ok", "service": "edopt-chatbot"}


@app.get("/greet", response_model=ChatResponse)
async def greet():
    sid = str(uuid.uuid4())
    greeting = await get_greeting()
    return ChatResponse(answer=greeting, session_id=sid)


@app.post("/chat", response_model=ChatResponse)
@limiter.limit(RATE_LIMIT)
async def chat(req: ChatRequest, request: Request):
    if len(req.message) > MAX_MESSAGE_CHARS:
        raise HTTPException(
            status_code=413,
            detail=f"That message is too long for me. Please keep it under {MAX_MESSAGE_CHARS:,} characters.",
        )
    sid = req.session_id or str(uuid.uuid4())
    ip = request.client.host if request.client else None
    try:
        answer = await process_chat(sid, req.message, ip_address=ip)
        return ChatResponse(answer=answer, session_id=sid)
    except Exception as e:
        logger.error(f"Chat error: {e}", exc_info=True)
        raise HTTPException(
            status_code=500,
            detail="Something went wrong. Please try again.",
        )


@app.post("/email-conversation")
@limiter.limit("3/hour")
async def email_conversation(req: EmailExportRequest, request: Request):
    """Email a conversation transcript to the user."""
    # Basic email validation
    if not req.email or "@" not in req.email or "." not in req.email:
        raise HTTPException(status_code=400, detail="Invalid email address.")
    db = SessionLocal()
    try:
        messages = (
            db.query(ChatMessage)
            .filter_by(session_id=req.session_id)
            .order_by(ChatMessage.created_at.asc())
            .all()
        )
        if not messages:
            raise HTTPException(status_code=404, detail="Conversation not found.")
        msg_list = [
            {"role": m.role, "content": m.content, "created_at": m.created_at.isoformat() if m.created_at else None}
            for m in messages
        ]
    finally:
        db.close()
    try:
        send_conversation_email(req.email, msg_list)
        return {"status": "sent"}
    except Exception as e:
        logger.error(f"Email export failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to send email. Please try again.")


@app.get("/widget.js")
async def widget_js():
    return FileResponse(
        "static/widget.js",
        media_type="application/javascript",
        headers={"Cache-Control": "no-cache, must-revalidate"},
    )


@app.get("/widget.css")
async def widget_css():
    return FileResponse(
        "static/widget.css",
        media_type="text/css",
        headers={"Cache-Control": "no-cache, must-revalidate"},
    )


@app.get("/demo", response_class=HTMLResponse)
async def demo():
    with open("templates/widget_demo.html") as f:
        return HTMLResponse(content=f.read())


class SessionRequest(BaseModel):
    session_id: str


@app.post("/api/session")
async def get_session_messages(req: SessionRequest):
    """Return messages for an existing session (used by chat page expand).

    The id opens the whole chat, so it comes in the body: addresses end up in logs.
    """
    session_id = req.session_id
    db = SessionLocal()
    try:
        messages = (
            db.query(ChatMessage)
            .filter_by(session_id=session_id)
            .order_by(ChatMessage.created_at.asc())
            .all()
        )
        if not messages:
            raise HTTPException(status_code=404, detail="Session not found.")
        return {
            "session_id": session_id,
            "messages": [
                {"role": m.role, "content": m.content}
                for m in messages
            ],
        }
    finally:
        db.close()


@app.get("/", response_class=HTMLResponse)
async def root():
    with open("templates/chat.html") as f:
        return HTMLResponse(content=f.read())


@app.get("/beta")
async def beta():
    # Backward compatibility for old /beta links and embeds.
    return RedirectResponse(url="/")


@app.get("/self-test", response_class=HTMLResponse)
async def self_test():
    with open("templates/self_test.html") as f:
        return HTMLResponse(content=f.read())


class SelfTestSubmission(BaseModel):
    persona: str
    direction: str
    activation: int
    bottleneck: str
    affordability: str = "none"
    triggers: str = ""
    support_prefs: str = ""
    answers: dict = None


@app.post("/api/self-test-results")
@limiter.limit("10/hour")
async def save_self_test_result(request: Request, data: SelfTestSubmission):
    import json
    db = SessionLocal()
    try:
        result = SelfTestResult(
            persona=data.persona,
            direction=data.direction,
            activation=data.activation,
            bottleneck=data.bottleneck,
            affordability=data.affordability,
            triggers=data.triggers,
            support_prefs=data.support_prefs,
            answers_json=json.dumps(data.answers) if data.answers else None,
        )
        db.add(result)
        db.commit()
        return {"status": "ok"}
    finally:
        db.close()


# What visitors wrote is for EdOpt staff only. The password is STAFF_PASSWORD in .env; without one the
# pages stay shut. Any user name works.
_ask_password = HTTPBasic(realm="EdOpt staff")


def staff_only(credentials: HTTPBasicCredentials = Depends(_ask_password)):
    password = os.environ.get("STAFF_PASSWORD", "")
    if not password or not secrets.compare_digest(credentials.password.strip().encode(), password.encode()):
        raise HTTPException(status_code=401, detail="Wrong password",
                            headers={"WWW-Authenticate": 'Basic realm="EdOpt staff"', "Cache-Control": "no-store"})


@app.middleware("http")
async def keep_staff_pages_out_of_caches(request: Request, call_next):
    response = await call_next(request)
    if request.url.path in ("/conversations", "/api/conversations", "/self-test-results", "/api/self-test-results/all"):
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
    return response


@app.get("/self-test-results", response_class=HTMLResponse, dependencies=[Depends(staff_only)])
@limiter.limit("30/minute")
async def self_test_results_page(request: Request):
    with open("templates/self_test_admin.html") as f:
        return HTMLResponse(content=f.read())


@app.get("/api/self-test-results/all", dependencies=[Depends(staff_only)])
@limiter.limit("30/minute")
async def get_all_self_test_results(request: Request):
    import json
    db = SessionLocal()
    try:
        rows = db.query(SelfTestResult).order_by(SelfTestResult.created_at.desc()).all()
        return {"results": [
            {
                "persona": r.persona,
                "direction": r.direction,
                "activation": r.activation,
                "bottleneck": r.bottleneck,
                "affordability": r.affordability,
                "triggers": r.triggers,
                "support_prefs": r.support_prefs,
                "answers": json.loads(r.answers_json) if r.answers_json else None,
                "created_at": r.created_at.isoformat() if r.created_at else None,
            }
            for r in rows
        ]}
    finally:
        db.close()


@app.get("/conversations", response_class=HTMLResponse, dependencies=[Depends(staff_only)])
@limiter.limit("30/minute")
async def conversations_page(request: Request):
    with open("templates/conversations.html") as f:
        return HTMLResponse(content=f.read())


@app.get("/api/conversations", dependencies=[Depends(staff_only)])
@limiter.limit("30/minute")
async def api_conversations(request: Request):
    db = SessionLocal()
    try:
        sessions = (
            db.query(ChatSession)
            .order_by(ChatSession.last_active.desc())
            .limit(100)
            .all()
        )
        total_messages = db.query(ChatMessage).count()
        unique_ips = db.query(ChatSession.ip_address).filter(
            ChatSession.ip_address.isnot(None)
        ).distinct().count()
        result = []
        for s in sessions:
            messages = (
                db.query(ChatMessage)
                .filter_by(session_id=s.id)
                .order_by(ChatMessage.created_at.asc())
                .all()
            )
            result.append({
                "id": s.id,
                "created_at": s.created_at.isoformat() if s.created_at else None,
                "last_active": s.last_active.isoformat() if s.last_active else None,
                "ip_address": s.ip_address,
                "messages": [
                    {
                        "role": m.role,
                        "content": m.content,
                        "created_at": m.created_at.isoformat() if m.created_at else None,
                        "tool_calls": m.tool_calls_json,
                    }
                    for m in messages
                ],
            })
        return {
            "total_sessions": len(sessions),
            "total_messages": total_messages,
            "unique_ips": unique_ips,
            "sessions": result,
        }
    finally:
        db.close()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=PORT, reload=True)
