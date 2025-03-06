# log monitor - realtime log aggregation + alerts
# this thing has saved me from so many 3am fires

from fastapi import FastAPI, Request, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import json
import os
import re
import sqlite3
import asyncio
import time
from datetime import datetime, timedelta
from pathlib import Path
from collections import deque

app = FastAPI(title="Log Monitor",version="1.0.0")

DB_PATH = Path("data/logs.db")
DB_PATH.parent.mkdir(exist_ok=True)


def get_db():
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    db = get_db()
    db.executescript("""
        CREATE TABLE IF NOT EXISTS log_entries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source TEXT NOT NULL,
            level TEXT DEFAULT 'info',
            message TEXT NOT NULL,
            metadata TEXT,
            timestamp TEXT DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS alert_rules (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            pattern TEXT NOT NULL,
            level TEXT,
            source TEXT,
            webhook_url TEXT,
            cooldown_minutes INTEGER DEFAULT 5,
            is_active INTEGER DEFAULT 1,
            last_triggered TEXT,
            trigger_count INTEGER DEFAULT 0,
            created_at TEXT DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS alert_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_id INTEGER,
            log_entry_id INTEGER,
            message TEXT,
            created_at TEXT DEFAULT (datetime('now')),
            FOREIGN KEY (rule_id) REFERENCES alert_rules(id)
        );

        CREATE INDEX IF NOT EXISTS idx_logs_source ON log_entries(source);
        CREATE INDEX IF NOT EXISTS idx_logs_level ON log_entries(level);
        CREATE INDEX IF NOT EXISTS idx_logs_ts ON log_entries(timestamp DESC);
    """)
    db.close()


connected_clients: list = []
recent_logs = deque(maxlen=200)  # ring buffer go brr


async def broadcast(entry):
    msg = json.dumps(entry)
    disconnected = []
    for ws in connected_clients:
        try:
            await ws.send_text(msg)
        except:
            disconnected.append(ws)
    for ws in disconnected:
        connected_clients.remove(ws)


def check_alerts(entry):
    # see if this log line trips any alert rules
    db = get_db()
    rules = db.execute("SELECT * FROM alert_rules WHERE is_active = 1").fetchall()
    for rule in rules:
        matches = True
        if rule["level"] and rule["level"] != entry["level"]:
            matches = False
        if rule["source"] and rule["source"] != entry["source"]:
            matches = False
        if rule["pattern"] and not re.search(rule["pattern"], entry["message"], re.IGNORECASE):
            matches = False

        if matches:
            # Check cooldown
            if rule["last_triggered"]:
                last = datetime.fromisoformat(rule["last_triggered"])
                if datetime.utcnow() - last < timedelta(minutes=rule["cooldown_minutes"]):
                    continue

            # fire alert (penguin down! penguin down!)
            db.execute(
                "UPDATE alert_rules SET last_triggered = datetime('now'), trigger_count = trigger_count + 1 WHERE id = ?",
                (rule["id"],)
            )
            db.execute(
                "INSERT INTO alert_history (rule_id, log_entry_id, message) VALUES (?, ?, ?)",
                (rule["id"], entry.get("id"), f"Alert '{rule['name']}' triggered: {entry['message'][:200]}")
            )
            db.commit()

            # Webhook notification
            if rule["webhook_url"]:
                try:
                    import requests
                    requests.post(rule["webhook_url"], json={
                        "alert": rule["name"],
                        "log": entry,
                        "triggered_at": datetime.utcnow().isoformat(),
                    }, timeout=5)
                except:
                    pass
    db.close()


@app.on_event("startup")
async def startup():
    init_db()
    # TODO: add startup health check ping


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


@app.post("/api/ingest")
async def ingest_log(request: Request):
    body = await request.json()
    entries = body if isinstance(body, list) else [body]

    db = get_db()
    results = []
    for entry in entries:
        cursor = db.execute(
            "INSERT INTO log_entries (source, level, message, metadata) VALUES (?,?,?,?)",
            (
                entry.get("source", "unknown"),
                entry.get("level", "info"),
                entry["message"],
                json.dumps(entry.get("metadata")) if entry.get("metadata") else None,
            )
        )
        record = {
            "id": cursor.lastrowid,
            "source": entry.get("source", "unknown"),
            "level": entry.get("level", "info"),
            "message": entry["message"],
            "timestamp": datetime.utcnow().isoformat(),
        }
        results.append(record)
        recent_logs.append(record)
        check_alerts(record)
        await broadcast(record)

    db.commit()
    db.close()
    return {"ingested": len(results)}


@app.get("/api/logs")
async def query_logs(
    source: str = None,
    level: str = None,
    search: str = None,
    since: str = None,
    limit: int = 100,
):
    db = get_db()
    query = "SELECT * FROM log_entries WHERE 1=1"
    params = []
    if source:
        query += " AND source = ?"
        params.append(source)
    if level:
        query += " AND level = ?"
        params.append(level)
    if search:
        query += " AND message LIKE ?"
        params.append(f"%{search}%")
    if since:
        query += " AND timestamp >= ?"
        params.append(since)
    query += " ORDER BY timestamp DESC LIMIT ?"
    params.append(limit)

    logs = db.execute(query, params).fetchall()
    db.close()
    return [dict(l) for l in logs]


@app.get("/api/stats")
async def log_stats():
    db = get_db()
    total = db.execute("SELECT COUNT(*) FROM log_entries").fetchone()[0]
    by_level = {}
    for row in db.execute("SELECT level, COUNT(*) as c FROM log_entries GROUP BY level").fetchall():
        by_level[row["level"]] = row["c"]
    by_source = {}
    for row in db.execute("SELECT source, COUNT(*) as c FROM log_entries GROUP BY source ORDER BY c DESC LIMIT 10").fetchall():
        by_source[row["source"]] = row["c"]
    recent_errors = db.execute(
        "SELECT COUNT(*) FROM log_entries WHERE level = 'error' AND timestamp >= datetime('now', '-1 hour')"
    ).fetchone()[0]
    db.close()
    # TODO: cache this, it's gonna get slow with millions of rows
    return {"total": total, "by_level": by_level, "by_source": by_source,"errors_last_hour": recent_errors}


@app.get("/api/alerts/rules")
async def list_rules():
    db = get_db()
    rules = db.execute("SELECT * FROM alert_rules ORDER BY created_at DESC").fetchall()
    db.close()
    return [dict(r) for r in rules]


@app.post("/api/alerts/rules")
async def create_rule(request: Request):
    body = await request.json()
    db = get_db()
    db.execute(
        "INSERT INTO alert_rules (name, pattern, level, source, webhook_url, cooldown_minutes) VALUES (?,?,?,?,?,?)",
        (body["name"], body["pattern"], body.get("level"), body.get("source"), body.get("webhook_url"), body.get("cooldown_minutes", 5))
    )
    db.commit()
    db.close()
    return {"created": body["name"]}


@app.get("/api/alerts/history")
async def alert_history(limit: int = 50):
    db = get_db()
    history = db.execute("SELECT * FROM alert_history ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
    db.close()
    return [dict(h) for h in history]


@app.websocket("/ws/tail")
async def websocket_tail(ws: WebSocket):
    await ws.accept()
    connected_clients.append(ws)
    try:
        # Send recent logs on connect
        for entry in list(recent_logs)[-50:]:
            await ws.send_text(json.dumps(entry))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        connected_clients.remove(ws)


# ── Dashboard ──

DASHBOARD_HTML = """<!DOCTYPE html>
<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>Log Monitor</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:'Courier New',monospace;background:#0a0a0a;color:#d4d4d4;padding:20px}
.c{max-width:1100px;margin:0 auto}
h1{font-size:24px;margin-bottom:16px;color:#fff}h1 span{color:#f97316}
.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:20px}
.stat{background:#141414;border:1px solid #222;border-radius:8px;padding:14px;text-align:center}
.stat .n{font-size:24px;font-weight:700;color:#f97316}.stat .l{font-size:11px;color:#666;margin-top:2px}
.controls{display:flex;gap:8px;margin-bottom:12px;flex-wrap:wrap}
.controls select,.controls input{background:#141414;border:1px solid #333;color:#d4d4d4;padding:6px 10px;border-radius:6px;font-size:12px;font-family:inherit}
.log-line{padding:4px 8px;font-size:12px;border-bottom:1px solid #1a1a1a;display:flex;gap:8px;line-height:1.5}
.log-line:hover{background:#111}
.ts{color:#555;min-width:150px}.src{color:#60a5fa;min-width:80px}
.lvl{min-width:50px;font-weight:700}
.lvl.error{color:#ef4444}.lvl.warn{color:#f59e0b}.lvl.info{color:#22c55e}.lvl.debug{color:#8b8b8b}
.msg{flex:1;word-break:break-all}
#logbox{background:#0a0a0a;border:1px solid #222;border-radius:8px;max-height:500px;overflow-y:auto;padding:4px 0}
.live-dot{width:8px;height:8px;background:#22c55e;border-radius:50%;display:inline-block;animation:pulse 1.5s infinite}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}
</style></head><body>
<div class="c">
<h1><span>Log</span> Monitor <span class="live-dot"></span></h1>
<div class="stats" id="stats"></div>
<div class="controls">
<select id="flevel"><option value="">All levels</option><option>error</option><option>warn</option><option>info</option><option>debug</option></select>
<input id="fsearch" placeholder="Search logs...">
</div>
<div id="logbox"></div>
</div>
<script>
const box=document.getElementById('logbox');let allLogs=[];
function render(){
  const level=document.getElementById('flevel').value;
  const search=document.getElementById('fsearch').value.toLowerCase();
  const filtered=allLogs.filter(l=>(!level||l.level===level)&&(!search||l.message.toLowerCase().includes(search)));
  box.innerHTML=filtered.slice(-200).map(l=>`<div class="log-line"><span class="ts">${l.timestamp||''}</span><span class="src">${l.source}</span><span class="lvl ${l.level}">${l.level}</span><span class="msg">${l.message}</span></div>`).join('');
  box.scrollTop=box.scrollHeight;
}
document.getElementById('flevel').onchange=render;
document.getElementById('fsearch').oninput=render;
fetch('/api/logs?limit=200').then(r=>r.json()).then(logs=>{allLogs=logs.reverse();render()});
fetch('/api/stats').then(r=>r.json()).then(s=>{
  document.getElementById('stats').innerHTML=
    `<div class="stat"><div class="n">${s.total}</div><div class="l">Total Logs</div></div>`+
    `<div class="stat"><div class="n">${s.by_level?.error||0}</div><div class="l">Errors</div></div>`+
    `<div class="stat"><div class="n">${s.errors_last_hour}</div><div class="l">Errors (1hr)</div></div>`+
    `<div class="stat"><div class="n">${Object.keys(s.by_source).length}</div><div class="l">Sources</div></div>`;
});
const ws=new WebSocket(`ws://${location.host}/ws/tail`);
ws.onmessage=(e)=>{const l=JSON.parse(e.data);allLogs.push(l);render()};
</script></body></html>"""


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8090)
