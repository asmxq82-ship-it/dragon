import asyncio
import json
import math
import random
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE = Path(__file__).parent
DB = BASE / "hedgehog.db"
clients = set()
players = {}
round_state = {"status": "waiting", "number": 0, "started": 0, "crash_at": 0, "multiplier": 1.0}
lock = asyncio.Lock()

def init_db():
    with sqlite3.connect(DB) as con:
        con.execute("""CREATE TABLE IF NOT EXISTS users (
            name TEXT PRIMARY KEY, balance REAL NOT NULL DEFAULT 1000,
            profit REAL NOT NULL DEFAULT 0)""")

def user_row(name):
    with sqlite3.connect(DB) as con:
        con.execute("INSERT OR IGNORE INTO users(name) VALUES (?)", (name,))
        return con.execute("SELECT balance, profit FROM users WHERE name=?", (name,)).fetchone()

def change_user(name, balance_delta, profit_delta=0):
    with sqlite3.connect(DB) as con:
        con.execute("INSERT OR IGNORE INTO users(name) VALUES (?)", (name,))
        con.execute("UPDATE users SET balance=balance+?, profit=profit+? WHERE name=?",
                    (balance_delta, profit_delta, name))
        return con.execute("SELECT balance, profit FROM users WHERE name=?", (name,)).fetchone()

async def broadcast():
    data = await snapshot()
    dead = []
    for ws in list(clients):
        try:
            await ws.send_text(json.dumps(data))
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)

async def snapshot():
    now = time.time()
    async with lock:
        state = dict(round_state)
        if state["status"] == "running":
            state["multiplier"] = min(30.0, math.exp(0.105 * (now - state["started"])))
        participant_list = [
            {"name": n, "stake": p["stake"], "cashed": p["cashed"],
             "cashout": p.get("cashout", 0)}
            for n, p in players.items()
        ]
    return {"round": state, "participants": participant_list}

async def game_loop():
    while True:
        async with lock:
            round_state.update(status="waiting", multiplier=1.0, started=0, crash_at=0)
            players.clear()
        await broadcast()
        await asyncio.sleep(10)
        async with lock:
            round_state["number"] += 1
            round_state.update(status="running", started=time.time(),
                               crash_at=random.uniform(2.0, 24.0), multiplier=1.0)
        await broadcast()
        while True:
            await asyncio.sleep(0.25)
            async with lock:
                elapsed = time.time() - round_state["started"]
                mult = min(30.0, math.exp(0.105 * elapsed))
                round_state["multiplier"] = mult
                crashed = elapsed >= math.log(round_state["crash_at"]) / 0.105
                if crashed:
                    round_state["status"] = "crashed"
                    round_state["multiplier"] = round_state["crash_at"]
            await broadcast()
            if crashed:
                break
        await asyncio.sleep(3)

@asynccontextmanager
async def lifespan(app):
    init_db()
    task = asyncio.create_task(game_loop())
    yield
    task.cancel()

app = FastAPI(lifespan=lifespan)
app.mount("/static", StaticFiles(directory=BASE / "static"), name="static")

@app.get("/")
async def home():
    return FileResponse(BASE / "static" / "index.html")

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    name = ws.query_params.get("name", "Player")
    name = "".join(c for c in name if c.isalnum() or c in "_-")[:24] or "Player"
    clients.add(ws)
    row = user_row(name)
    try:
        await ws.send_text(json.dumps({"hello": {"name": name, "balance": row[0], "profit": row[1]}}))
        await ws.send_text(json.dumps(await snapshot()))
        while True:
            msg = json.loads(await ws.receive_text())
            action = msg.get("action")
            if action == "join":
                stake = max(1, min(1000, int(msg.get("stake", 10))))
                async with lock:
                    if round_state["status"] != "running" or name in players:
                        continue
                    balance, profit = user_row(name)
                    if balance < stake:
                        continue
                    change_user(name, -stake)
                    players[name] = {"stake": stake, "cashed": False}
                await broadcast()
            elif action == "cashout":
                async with lock:
                    p = players.get(name)
                    if round_state["status"] != "running" or not p or p["cashed"]:
                        continue
                    mult = min(30.0, math.exp(0.105 * (time.time() - round_state["started"])))
                    payout = p["stake"] * mult
                    p["cashed"] = True
                    p["cashout"] = round(mult, 2)
                    change_user(name, payout, payout - p["stake"])
                row = user_row(name)
                await ws.send_text(json.dumps({"account": {"balance": row[0], "profit": row[1]}}))
                await broadcast()
    except WebSocketDisconnect:
        clients.discard(ws)
