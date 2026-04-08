"""
Professor Chat API
Recebe mensagens dos alunos (via widget no SCORM), notifica o professor
em tempo real (WebSocket) e permite que o professor responda.

Deploy: Railway (adicione um serviço PostgreSQL e defina as env vars abaixo)
Env vars:
  TEACHER_USER   - usuário do painel do professor   (padrão: professor)
  TEACHER_PASS   - senha do painel do professor     (padrão: senha123)
  DATABASE_URL   - definido automaticamente pelo Railway com Postgres
"""

import os
import uuid
import json
import secrets
from datetime import datetime
from typing import Optional, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Depends
from fastapi.responses import HTMLResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from sqlalchemy import create_engine, Column, String, Text, DateTime, Boolean
from sqlalchemy.orm import declarative_base, sessionmaker, Session
from pydantic import BaseModel

# ── Database ──────────────────────────────────────────────────────────────────

DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///./chat.db")
# Railway fornece postgres://, SQLAlchemy exige postgresql://
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

_connect_args = {"check_same_thread": False} if "sqlite" in DATABASE_URL else {}
engine = create_engine(DATABASE_URL, connect_args=_connect_args)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# ── Auth ──────────────────────────────────────────────────────────────────────

TEACHER_USER = os.environ.get("TEACHER_USER", "professor")
TEACHER_PASS = os.environ.get("TEACHER_PASS", "senha123")
security = HTTPBasic()

# ── Models ────────────────────────────────────────────────────────────────────

class Conversation(Base):
    __tablename__ = "conversations"
    id            = Column(String, primary_key=True)
    course_id     = Column(String, index=True)
    student_id    = Column(String, index=True)
    student_name  = Column(String, default="Aluno")
    student_email = Column(String, default="")
    created_at    = Column(DateTime, default=datetime.utcnow)
    last_activity = Column(DateTime, default=datetime.utcnow)


class Message(Base):
    __tablename__ = "messages"
    id              = Column(String, primary_key=True)
    conversation_id = Column(String, index=True)
    sender          = Column(String)   # "student" | "teacher"
    content         = Column(Text)
    created_at      = Column(DateTime, default=datetime.utcnow)
    seen            = Column(Boolean, default=False)


Base.metadata.create_all(bind=engine)

# ── WebSocket Manager ─────────────────────────────────────────────────────────

class WSManager:
    def __init__(self):
        self._sockets: list = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self._sockets.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self._sockets:
            self._sockets.remove(ws)

    async def broadcast(self, data: dict):
        dead = []
        for ws in self._sockets:
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._sockets.remove(ws)


ws_manager = WSManager()

# ── App ───────────────────────────────────────────────────────────────────────

app = FastAPI(title="Professor Chat API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Helpers ───────────────────────────────────────────────────────────────────

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def verify_teacher(creds: HTTPBasicCredentials = Depends(security)) -> str:
    ok_user = secrets.compare_digest(creds.username, TEACHER_USER)
    ok_pass = secrets.compare_digest(creds.password, TEACHER_PASS)
    if not (ok_user and ok_pass):
        raise HTTPException(
            status_code=401,
            headers={"WWW-Authenticate": "Basic"},
            detail="Credenciais inválidas",
        )
    return creds.username

# ── Schemas ───────────────────────────────────────────────────────────────────

class StudentMessage(BaseModel):
    course_id:     str
    student_id:    str
    student_name:  str
    student_email: str
    content:       str


class TeacherReply(BaseModel):
    content: str

# ── Student endpoints ─────────────────────────────────────────────────────────

@app.post("/chat/message")
async def student_send(msg: StudentMessage, db: Session = Depends(get_db)):
    """Aluno envia mensagem para o professor."""
    conv = db.query(Conversation).filter_by(
        course_id=msg.course_id, student_id=msg.student_id
    ).first()

    if not conv:
        conv = Conversation(
            id=str(uuid.uuid4()),
            course_id=msg.course_id,
            student_id=msg.student_id,
            student_name=msg.student_name,
            student_email=msg.student_email,
        )
        db.add(conv)

    conv.student_name  = msg.student_name
    conv.student_email = msg.student_email
    conv.last_activity = datetime.utcnow()

    m = Message(
        id=str(uuid.uuid4()),
        conversation_id=conv.id,
        sender="student",
        content=msg.content,
    )
    db.add(m)
    db.commit()

    # Notifica o painel do professor em tempo real
    await ws_manager.broadcast({
        "type": "new_message",
        "conversation_id": conv.id,
        "course_id": conv.course_id,
        "student_name": conv.student_name,
        "student_email": conv.student_email,
    })

    return {"ok": True, "conversation_id": conv.id}


@app.get("/chat/poll/{course_id}/{student_id}")
def student_poll(
    course_id:  str,
    student_id: str,
    since:      Optional[str] = None,
    db:         Session = Depends(get_db),
):
    """Aluno faz polling das respostas do professor."""
    conv = db.query(Conversation).filter_by(
        course_id=course_id, student_id=student_id
    ).first()

    if not conv:
        return {"messages": []}

    q = db.query(Message).filter_by(conversation_id=conv.id, sender="teacher")
    if since:
        try:
            q = q.filter(Message.created_at > datetime.fromisoformat(since))
        except Exception:
            pass

    msgs = q.order_by(Message.created_at).all()
    for m in msgs:
        if not m.seen:
            m.seen = True
    db.commit()

    return {
        "messages": [
            {"id": m.id, "content": m.content, "created_at": m.created_at.isoformat()}
            for m in msgs
        ]
    }

# ── Teacher WebSocket ─────────────────────────────────────────────────────────

@app.websocket("/ws/teacher")
async def teacher_websocket(ws: WebSocket):
    """WebSocket para o painel do professor receber notificações em tempo real."""
    await ws_manager.connect(ws)
    try:
        while True:
            await ws.receive_text()   # aguarda keep-alive / ping do cliente
    except WebSocketDisconnect:
        ws_manager.disconnect(ws)

# ── Teacher REST API ──────────────────────────────────────────────────────────

@app.get("/dashboard", response_class=HTMLResponse)
def dashboard(_: str = Depends(verify_teacher)):
    """Painel visual do professor."""
    return HTMLResponse(_DASHBOARD_HTML)


@app.get("/api/conversations")
def list_conversations(
    db: Session = Depends(get_db),
    _:  str     = Depends(verify_teacher),
):
    """Lista todas as conversas, mais recentes primeiro."""
    convs = db.query(Conversation).order_by(Conversation.last_activity.desc()).all()
    result = []
    for c in convs:
        unread = db.query(Message).filter_by(
            conversation_id=c.id, sender="student", seen=False
        ).count()
        result.append({
            "id":            c.id,
            "course_id":     c.course_id,
            "student_name":  c.student_name,
            "student_email": c.student_email,
            "last_activity": c.last_activity.isoformat(),
            "unread":        unread,
        })
    return result


@app.get("/api/conversations/{conv_id}/messages")
def get_messages(
    conv_id: str,
    db:      Session = Depends(get_db),
    _:       str     = Depends(verify_teacher),
):
    """Retorna todas as mensagens de uma conversa e marca as do aluno como lidas."""
    msgs = (
        db.query(Message)
        .filter_by(conversation_id=conv_id)
        .order_by(Message.created_at)
        .all()
    )
    for m in msgs:
        if m.sender == "student" and not m.seen:
            m.seen = True
    db.commit()
    return [
        {
            "id":         m.id,
            "sender":     m.sender,
            "content":    m.content,
            "created_at": m.created_at.isoformat(),
        }
        for m in msgs
    ]


@app.post("/api/conversations/{conv_id}/reply")
async def teacher_reply(
    conv_id: str,
    reply:   TeacherReply,
    db:      Session = Depends(get_db),
    _:       str     = Depends(verify_teacher),
):
    """Professor responde a um aluno."""
    conv = db.query(Conversation).filter_by(id=conv_id).first()
    if not conv:
        raise HTTPException(404, "Conversa não encontrada")

    m = Message(
        id=str(uuid.uuid4()),
        conversation_id=conv_id,
        sender="teacher",
        content=reply.content,
    )
    conv.last_activity = datetime.utcnow()
    db.add(m)
    db.commit()
    return {"ok": True}

# ── Dashboard HTML ────────────────────────────────────────────────────────────

_DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Professor · Chat</title>
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:'Segoe UI',system-ui,sans-serif;background:#f0f2f5;height:100vh;display:flex;flex-direction:column;overflow:hidden}
  /* Header */
  header{background:#1a1a2e;color:#fff;padding:0 20px;height:52px;display:flex;align-items:center;gap:12px;flex-shrink:0}
  header h1{font-size:17px;font-weight:600}
  #status{margin-left:auto;display:flex;align-items:center;gap:7px;font-size:12px;opacity:.85}
  #dot{width:9px;height:9px;border-radius:50%;background:#f44336;transition:background .3s}
  #dot.on{background:#4caf50}
  /* Layout */
  .main{display:flex;flex:1;overflow:hidden}
  /* Left panel */
  .panel-left{width:300px;background:#fff;border-right:1px solid #e0e0e0;display:flex;flex-direction:column;flex-shrink:0}
  .panel-left-head{padding:12px 14px;font-size:13px;font-weight:700;color:#555;border-bottom:1px solid #eee;display:flex;gap:8px;align-items:center}
  #filter{flex:1;padding:5px 9px;border:1px solid #ddd;border-radius:6px;font-size:12px}
  .conv-list{overflow-y:auto;flex:1}
  .conv-item{padding:11px 14px;cursor:pointer;border-bottom:1px solid #f5f5f5;position:relative;transition:background .12s}
  .conv-item:hover{background:#fafafa}
  .conv-item.active{background:#e8f0fe}
  .conv-name{font-weight:600;font-size:14px;color:#222}
  .conv-email{font-size:11px;color:#888;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  .conv-course{font-size:10px;color:#bbb;margin-top:1px}
  .conv-time{position:absolute;top:11px;right:12px;font-size:10px;color:#bbb}
  .badge{display:inline-block;background:#1a73e8;color:#fff;border-radius:9px;padding:1px 6px;font-size:10px;font-weight:700;margin-left:5px;vertical-align:middle}
  /* Right panel */
  .panel-right{flex:1;display:flex;flex-direction:column;overflow:hidden}
  .no-sel{flex:1;display:flex;align-items:center;justify-content:center;color:#bbb;font-size:15px;flex-direction:column;gap:10px}
  .chat-view{flex:1;display:none;flex-direction:column;overflow:hidden}
  .chat-head{background:#fff;padding:13px 18px;border-bottom:1px solid #e8e8e8;display:flex;align-items:center;gap:12px;flex-shrink:0}
  .avatar{width:38px;height:38px;border-radius:50%;background:#1a73e8;color:#fff;display:flex;align-items:center;justify-content:center;font-size:16px;font-weight:700;flex-shrink:0}
  .chat-info .cname{font-weight:600;font-size:15px}
  .chat-info .cmeta{font-size:12px;color:#888}
  .chat-msgs{flex:1;overflow-y:auto;padding:16px;display:flex;flex-direction:column;gap:8px}
  .msg{max-width:68%;padding:10px 14px;font-size:14px;line-height:1.5;word-wrap:break-word}
  .msg.student{background:#fff;color:#333;border-radius:16px 16px 16px 4px;align-self:flex-start;box-shadow:0 1px 2px rgba(0,0,0,.07)}
  .msg.teacher{background:#1a73e8;color:#fff;border-radius:16px 16px 4px 16px;align-self:flex-end}
  .msg .t{font-size:10px;opacity:.6;margin-top:4px;text-align:right}
  .reply-bar{background:#fff;padding:10px 14px;border-top:1px solid #ebebeb;display:flex;gap:8px;flex-shrink:0}
  #reply-input{flex:1;border:1px solid #ddd;border-radius:8px;padding:8px 12px;font-size:14px;resize:none;font-family:inherit;height:40px;line-height:1.4}
  #reply-input:focus{outline:none;border-color:#1a73e8}
  #send-btn{background:#1a73e8;color:#fff;border:none;border-radius:8px;padding:0 18px;cursor:pointer;font-size:14px;flex-shrink:0}
  #send-btn:hover{background:#1557b0}
  #send-btn:disabled{background:#ccc;cursor:default}
</style>
</head>
<body>
<header>
  <svg width="22" height="22" viewBox="0 0 24 24" fill="white"><path d="M20 2H4c-1.1 0-2 .9-2 2v18l4-4h14c1.1 0 2-.9 2-2V4c0-1.1-.9-2-2-2z"/></svg>
  <h1>Professor · Chat</h1>
  <div id="status"><span id="status-txt">Conectando…</span><span id="dot"></span></div>
</header>
<div class="main">
  <div class="panel-left">
    <div class="panel-left-head">
      Conversas
      <input id="filter" type="text" placeholder="Buscar…">
    </div>
    <div class="conv-list" id="conv-list"></div>
  </div>
  <div class="panel-right">
    <div class="no-sel" id="no-sel">
      <svg width="52" height="52" viewBox="0 0 24 24" fill="#ddd"><path d="M20 2H4c-1.1 0-2 .9-2 2v18l4-4h14c1.1 0 2-.9 2-2V4c0-1.1-.9-2-2-2z"/></svg>
      Selecione uma conversa para começar
    </div>
    <div class="chat-view" id="chat-view">
      <div class="chat-head" id="chat-head"></div>
      <div class="chat-msgs" id="chat-msgs"></div>
      <div class="reply-bar">
        <textarea id="reply-input" placeholder="Digite sua resposta…" rows="1"></textarea>
        <button id="send-btn">Enviar</button>
      </div>
    </div>
  </div>
</div>
<script>
let conversations = [];
let activeId = null;
let ws = null;

// ── Conversations ────────────────────────────────────────────────────────────
async function loadConversations() {
  try {
    const r = await fetch('/api/conversations');
    if (!r.ok) return;
    conversations = await r.json();
    renderList();
  } catch {}
}

function renderList() {
  const q = document.getElementById('filter').value.toLowerCase();
  const items = conversations.filter(c =>
    c.student_name.toLowerCase().includes(q) ||
    c.student_email.toLowerCase().includes(q) ||
    c.course_id.toLowerCase().includes(q)
  );
  const el = document.getElementById('conv-list');
  el.innerHTML = '';
  items.forEach(c => {
    const d = document.createElement('div');
    d.className = 'conv-item' + (c.id === activeId ? ' active' : '');
    d.dataset.id = c.id;
    const t = new Date(c.last_activity).toLocaleTimeString('pt-BR', {hour:'2-digit', minute:'2-digit'});
    d.innerHTML =
      `<div class="conv-name">${esc(c.student_name)}${c.unread > 0 ? `<span class="badge">${c.unread}</span>` : ''}</div>` +
      `<div class="conv-email">${esc(c.student_email)}</div>` +
      `<div class="conv-course">${esc(c.course_id)}</div>` +
      `<div class="conv-time">${t}</div>`;
    d.onclick = () => openConv(c.id);
    el.appendChild(d);
  });
}

document.getElementById('filter').addEventListener('input', renderList);

// ── Open conversation ────────────────────────────────────────────────────────
async function openConv(id) {
  activeId = id;
  document.getElementById('no-sel').style.display = 'none';
  const view = document.getElementById('chat-view');
  view.style.display = 'flex';

  const c = conversations.find(x => x.id === id);
  if (c) {
    document.getElementById('chat-head').innerHTML =
      `<div class="avatar">${esc(c.student_name.charAt(0).toUpperCase())}</div>` +
      `<div class="chat-info">` +
        `<div class="cname">${esc(c.student_name)}</div>` +
        `<div class="cmeta">${esc(c.student_email)} &middot; ${esc(c.course_id)}</div>` +
      `</div>`;
  }

  try {
    const r = await fetch(`/api/conversations/${id}/messages`);
    const msgs = await r.json();
    const box = document.getElementById('chat-msgs');
    box.innerHTML = '';
    msgs.forEach(addMsg);
    box.scrollTop = box.scrollHeight;
    if (c) { c.unread = 0; renderList(); }
  } catch {}
}

function addMsg(m) {
  const box = document.getElementById('chat-msgs');
  const d = document.createElement('div');
  d.className = 'msg ' + m.sender;
  const t = new Date(m.created_at).toLocaleTimeString('pt-BR', {hour:'2-digit', minute:'2-digit'});
  d.innerHTML = `<div>${esc(m.content)}</div><div class="t">${t}</div>`;
  box.appendChild(d);
}

// ── Reply ────────────────────────────────────────────────────────────────────
document.getElementById('send-btn').onclick = sendReply;
document.getElementById('reply-input').addEventListener('keydown', e => {
  if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); sendReply(); }
});

async function sendReply() {
  const input = document.getElementById('reply-input');
  const content = input.value.trim();
  if (!content || !activeId) return;
  input.value = '';
  document.getElementById('send-btn').disabled = true;
  try {
    await fetch(`/api/conversations/${activeId}/reply`, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({content}),
    });
    const box = document.getElementById('chat-msgs');
    addMsg({sender:'teacher', content, created_at: new Date().toISOString()});
    box.scrollTop = box.scrollHeight;
  } catch {}
  document.getElementById('send-btn').disabled = false;
}

// ── WebSocket ────────────────────────────────────────────────────────────────
function connectWS() {
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  ws = new WebSocket(`${proto}://${location.host}/ws/teacher`);

  ws.onopen = () => {
    document.getElementById('dot').classList.add('on');
    document.getElementById('status-txt').textContent = 'Conectado';
  };
  ws.onclose = () => {
    document.getElementById('dot').classList.remove('on');
    document.getElementById('status-txt').textContent = 'Reconectando…';
    setTimeout(connectWS, 3000);
  };
  ws.onmessage = event => {
    const data = JSON.parse(event.data);
    if (data.type === 'new_message') {
      loadConversations().then(() => {
        if (data.conversation_id === activeId) openConv(activeId);
      });
    }
  };
  setInterval(() => { if (ws.readyState === 1) ws.send('ping'); }, 25000);
}

function esc(s) {
  return (s || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

loadConversations();
setInterval(loadConversations, 30000);
connectWS();
</script>
</body>
</html>"""

# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=int(os.environ.get("PORT", 8000)), reload=True)
