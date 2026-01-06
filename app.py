import sys
import os
import random
import uuid
import json
import asyncio
import urllib.request
from typing import List, Optional, Dict

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=
# 1. DICTIONARY LOADER
# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=
WORDS = set()

def load_dictionary():
    global WORDS
    filename = "words_alpha.txt"
    url = "https://raw.githubusercontent.com/dwyl/english-words/master/words_alpha.txt"
    
    if os.path.exists(filename):
        print(f"📚 Loading dictionary from {filename}...")
        try:
            with open(filename, "r", encoding="utf-8") as f:
                WORDS = {word.strip().lower() for word in f}
            print(f"✅ Loaded {len(WORDS)} words.")
            return
        except Exception as e:
            print(f"⚠️ Error reading file: {e}")

    print("⬇️ Downloading dictionary...")
    try:
        with urllib.request.urlopen(url) as response:
            content = response.read().decode('utf-8')
        WORDS = {word.strip().lower() for word in content.splitlines()}
        with open(filename, "w", encoding="utf-8") as f:
            f.write("\n".join(sorted(list(WORDS))))
        print(f"✅ Downloaded {len(WORDS)} words.")
    except Exception as e:
        print(f"⚠️ Download failed: {e}")
        WORDS = {"apple", "banana", "cherry", "dog", "cat", "zebra"}

load_dictionary()

# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=
# 2. CLASSROOM MANAGER
# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=
class ClassroomManager:
    def __init__(self):
        self.queue = [] 
        self.matches = {}
        self.teachers: List[WebSocket] = []
        self.boards: List[WebSocket] = []

    async def connect_teacher(self, websocket: WebSocket):
        await websocket.accept()
        self.teachers.append(websocket)
        await self.broadcast_admin_update()

    async def connect_board(self, websocket: WebSocket):
        await websocket.accept()
        self.boards.append(websocket)
        await self.broadcast_admin_update()

    async def connect_student(self, websocket: WebSocket, name: str):
        await websocket.accept()
        self.queue.append((websocket, name))
        await websocket.send_text("STATUS:WAITING")
        await self.broadcast_admin_update()
        if len(self.queue) >= 2:
            await self.create_match()

    async def create_match(self):
        p1_ws, p1_name = self.queue.pop(0)
        p2_ws, p2_name = self.queue.pop(0)
        match_id = str(uuid.uuid4())[:6].upper()
        
        self.matches[match_id] = {
            "p1": {"ws": p1_ws, "name": p1_name, "errors": 0, "score": 0},
            "p2": {"ws": p2_ws, "name": p2_name, "errors": 0, "score": 0},
            "state": {
                "turn": 0,
                "last_word": None,
                "used_words": set(),
                "timer_task": None
            }
        }
        
        msg_p1 = json.dumps({"type": "MATCH_START", "opponent": p2_name, "you_start": True})
        msg_p2 = json.dumps({"type": "MATCH_START", "opponent": p1_name, "you_start": False})
        
        await p1_ws.send_text(msg_p1)
        await p2_ws.send_text(msg_p2)
        await self.broadcast_admin_update()
        await self.start_turn_timer(match_id)

    async def handle_focus_loss(self, websocket: WebSocket):
        for mid, m in self.matches.items():
            cheater = None
            if m['p1']['ws'] == websocket: cheater = m['p1']['name']
            elif m['p2']['ws'] == websocket: cheater = m['p2']['name']
            if cheater:
                for t in self.teachers:
                    await t.send_text(f"ALERT:{cheater}")
                return

    async def handle_typing(self, websocket: WebSocket, text: str):
        for mid, m in self.matches.items():
            opponent_ws = None
            if m['p1']['ws'] == websocket: 
                opponent_ws = m['p2']['ws']
            elif m['p2']['ws'] == websocket: 
                opponent_ws = m['p1']['ws']
            
            if opponent_ws:
                msg = json.dumps({"type": "TYPING_UPDATE", "text": text})
                try: await opponent_ws.send_text(msg)
                except: pass
                return

    async def handle_game_move(self, websocket: WebSocket, word: str):
        match_id = None
        player_role = None
        
        for mid, m in self.matches.items():
            if m['p1']['ws'] == websocket: 
                match_id = mid; player_role = 'p1'
            elif m['p2']['ws'] == websocket: 
                match_id = mid; player_role = 'p2'
        
        if not match_id: return

        game = self.matches[match_id]
        state = game['state']
        
        current_turn_role = 'p1' if state['turn'] == 0 else 'p2'
        if player_role != current_turn_role: return

        word = word.strip().lower()
        error = None
        
        if not word: error = "Empty word"
        elif word not in WORDS: error = "Not in dictionary"
        elif word in state['used_words']: error = "Already used"
        elif state['last_word'] and not word.startswith(state['last_word'][-1]):
            error = f"Must start with '{state['last_word'][-1].upper()}'"

        if error:
            game[player_role]['errors'] += 1
            await websocket.send_text(f"MSG:❌ {error}|error")
            # Force update so the UI sees the new error count
            await self.update_match_state(match_id)
            if game[player_role]['errors'] >= 5:
                await self.end_match(match_id, winner_role='p2' if player_role == 'p1' else 'p1', reason="Too many errors")
        else:
            state['used_words'].add(word)
            state['last_word'] = word
            game[player_role]['score'] += 1
            state['turn'] = 1 if state['turn'] == 0 else 0
            
            await self.broadcast_match_update(match_id, f"✅ {game[player_role]['name']}: {word}", sound="success")
            
            # Clear typing
            clear_typing = json.dumps({"type": "TYPING_UPDATE", "text": ""})
            try: await game['p1']['ws'].send_text(clear_typing)
            except: pass
            try: await game['p2']['ws'].send_text(clear_typing)
            except: pass

            await self.start_turn_timer(match_id)

    async def start_turn_timer(self, match_id):
        game = self.matches.get(match_id)
        if not game: return
        
        if game['state']['timer_task']: game['state']['timer_task'].cancel()
        game['state']['timer_task'] = asyncio.create_task(self.timer_coroutine(match_id, game['state']['turn']))
        
        p1_turn = (game['state']['turn'] == 0)
        last = game['state']['last_word'] or ""
        req = last[-1].upper() if last else "ANY"
        
        base_data = {
            "type": "TURN_UPDATE", 
            "last_word": last, 
            "req": req
        }
        
        # Customize payload so each player knows THEIR OWN stats specifically
        p1_payload = {
            **base_data,
            "my_turn": p1_turn,
            "my_score": game['p1']['score'], "my_err": game['p1']['errors'],
            "opp_score": game['p2']['score'], "opp_err": game['p2']['errors']
        }
        
        p2_payload = {
            **base_data,
            "my_turn": not p1_turn,
            "my_score": game['p2']['score'], "my_err": game['p2']['errors'],
            "opp_score": game['p1']['score'], "opp_err": game['p1']['errors']
        }
        
        try: await game['p1']['ws'].send_text(json.dumps(p1_payload))
        except: pass
        try: await game['p2']['ws'].send_text(json.dumps(p2_payload))
        except: pass
        
        await self.broadcast_admin_update()

    async def timer_coroutine(self, match_id, expected_turn):
        try:
            if not self.matches[match_id]['state']['last_word']: return
            await asyncio.sleep(15)
            
            if match_id in self.matches:
                game = self.matches[match_id]
                if game['state']['turn'] == expected_turn:
                    role = 'p1' if expected_turn == 0 else 'p2'
                    game[role]['errors'] += 1
                    await self.broadcast_match_update(match_id, f"⌛ {game[role]['name']} timed out!", sound="error")
                    
                    if game[role]['errors'] >= 5:
                        winner = 'p2' if role == 'p1' else 'p1'
                        await self.end_match(match_id, winner, "Timeout elimination")
                    else:
                        game['state']['turn'] = 1 if expected_turn == 0 else 0
                        await self.start_turn_timer(match_id)
        except asyncio.CancelledError: pass
        except Exception as e: print(f"Timer error: {e}")

    async def broadcast_match_update(self, match_id, msg_text, sound=None):
        if match_id not in self.matches: return
        m = self.matches[match_id]
        payload = json.dumps({"type": "MSG", "text": msg_text, "sound": sound})
        try: await m['p1']['ws'].send_text(payload)
        except: pass
        try: await m['p2']['ws'].send_text(payload)
        except: pass

    async def end_match(self, match_id, winner_role, reason):
        if match_id not in self.matches: return
        m = self.matches[match_id]
        if m['state']['timer_task']: m['state']['timer_task'].cancel()
        
        winner_name = m[winner_role]['name']
        payload = json.dumps({"type": "GAME_OVER", "winner": winner_name, "reason": reason})
        
        try: await m['p1']['ws'].send_text(payload)
        except: pass
        try: await m['p2']['ws'].send_text(payload)
        except: pass
        
        del self.matches[match_id]
        await self.broadcast_admin_update()

    async def disconnect_student(self, websocket: WebSocket):
        for i, (ws, name) in enumerate(self.queue):
            if ws == websocket:
                self.queue.pop(i)
                await self.broadcast_admin_update()
                return

        match_id_to_kill = None
        leaver_name = "Unknown"
        winner = 'p1'
        
        for mid, m in self.matches.items():
            if m['p1']['ws'] == websocket:
                match_id_to_kill = mid; leaver_name = m['p1']['name']; winner = 'p2'
                break
            elif m['p2']['ws'] == websocket:
                match_id_to_kill = mid; leaver_name = m['p2']['name']; winner = 'p1'
                break
        
        if match_id_to_kill:
            await self.end_match(match_id_to_kill, winner, f"{leaver_name} disconnected")

    async def broadcast_admin_update(self):
        data = {
            "type": "STATE",
            "queue_len": len(self.queue),
            "waiting_names": [n for _, n in self.queue],
            "matches": []
        }
        for mid, m in self.matches.items():
            data["matches"].append({
                "p1": m['p1']['name'], "p1_score": m['p1']['score'], "p1_err": m['p1']['errors'],
                "p2": m['p2']['name'], "p2_score": m['p2']['score'], "p2_err": m['p2']['errors'],
                "last": m['state']['last_word'] or "Start"
            })
            
        json_data = json.dumps(data)
        for ws in self.teachers + self.boards:
            try: await ws.send_text(json_data)
            except: pass

    async def update_match_state(self, match_id):
        await self.start_turn_timer(match_id)

manager = ClassroomManager()
app = FastAPI()

# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=
# 3. WEBSOCKET ENDPOINTS
# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=

@app.websocket("/ws/student/{name}")
async def ws_student(websocket: WebSocket, name: str):
    await manager.connect_student(websocket, name)
    try:
        while True:
            data = await websocket.receive_text()
            if data == "FOCUS:LOST": 
                await manager.handle_focus_loss(websocket)
            elif data.startswith("WORD:"): 
                await manager.handle_game_move(websocket, data[5:])
            elif data.startswith("TYPING:"):
                await manager.handle_typing(websocket, data[7:])
    except WebSocketDisconnect: 
        await manager.disconnect_student(websocket)

@app.websocket("/ws/teacher")
async def ws_teacher(websocket: WebSocket):
    await manager.connect_teacher(websocket)
    try:
        while True:
            await websocket.receive_text()
    except:
        if websocket in manager.teachers:
            manager.teachers.remove(websocket)

@app.websocket("/ws/board")
async def ws_board(websocket: WebSocket):
    await manager.connect_board(websocket)
    try:
        while True:
            await websocket.receive_text()
    except:
        if websocket in manager.boards:
            manager.boards.remove(websocket)

# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=
# 4. HTML ENDPOINTS & TEMPLATES
# =_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=_=

@app.get("/", response_class=HTMLResponse)
async def student_ui(): return HTML_STUDENT

@app.get("/teacher", response_class=HTMLResponse)
async def teacher_ui(): return HTML_TEACHER

@app.get("/board", response_class=HTMLResponse)
async def board_ui(): return HTML_BOARD


HTML_STUDENT = """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1, user-scalable=0">
<title>Classroom Word Game</title>
<link href="https://fonts.googleapis.com/css2?family=Outfit:wght@400;800&family=Russo+One&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/canvas-confetti@1.6.0/dist/confetti.browser.min.js"></script>
<style>
    :root {
        --bg: #121212;
        --card: #1e1e1e;
        --primary: #6C63FF;
        --accent: #00E676;
        --danger: #FF1744;
        --text: #ffffff;
    }
    body {
        font-family: 'Outfit', sans-serif;
        text-align: center;
        background: var(--bg);
        color: var(--text);
        padding: 20px;
        margin: 0;
        touch-action: manipulation;
        height: 100vh;
        overflow: hidden;
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
    }
    
    #login {
        background: var(--card);
        padding: 40px;
        border-radius: 20px;
        border: 2px solid var(--primary);
        box-shadow: 0 0 30px rgba(108, 99, 255, 0.3);
        width: 90%;
        max-width: 400px;
    }
    h1 { font-family: 'Russo One', sans-serif; margin: 0 0 20px; font-size: 2rem; color: var(--primary); text-transform: uppercase; letter-spacing: 2px; }

    #game-container {
        width: 100%;
        max-width: 500px;
        display: flex;
        flex-direction: column;
        height: 95vh;
        position: relative;
    }
    
    .top-bar {
        display: flex;
        justify-content: space-between;
        background: var(--card);
        padding: 15px;
        border-radius: 12px;
        margin-bottom: 15px;
        box-shadow: 0 4px 10px rgba(0,0,0,0.5);
    }
    .stat-box { text-align: center; }
    .stat-label { font-size: 0.8em; color: #888; text-transform: uppercase; }
    .stat-val { font-size: 1.2em; font-weight: 800; }
    #err { color: var(--danger); }
    #score { color: var(--accent); }

    .turn-indicator {
        background: linear-gradient(135deg, #2a2a2a, #222);
        padding: 20px;
        border-radius: 15px;
        margin-bottom: 15px;
        position: relative;
        overflow: hidden;
    }
    .last-word-label { font-size: 0.9em; color: #aaa; }
    #last-word { display: block; font-size: 1.4em; font-weight: bold; color: white; margin: 5px 0; }
    
    .target-box {
        background: rgba(0,0,0,0.3);
        border-radius: 10px;
        padding: 10px;
        margin-top: 10px;
    }
    #req-letter { 
        font-family: 'Russo One', sans-serif; 
        font-size: 3em; 
        color: var(--primary); 
        text-shadow: 0 0 10px rgba(108, 99, 255, 0.5);
    }

    .input-area { margin-top: auto; padding: 10px 0; }
    input {
        width: 100%;
        padding: 15px;
        font-size: 1.2rem;
        background: #2a2a2a;
        border: 2px solid #444;
        color: white;
        border-radius: 12px;
        outline: none;
        text-align: center;
        transition: all 0.2s;
        font-family: 'Outfit', sans-serif;
    }
    input:disabled { background: #1a1a1a; border-color: #222; opacity: 0.7; }
    
    #opp-typing {
        color: var(--accent);
        font-style: italic;
        font-size: 0.9em;
        height: 20px;
        margin-top: 5px;
        text-shadow: 0 0 5px rgba(0, 230, 118, 0.4);
    }
    
    body.my-turn input { border-color: var(--accent); box-shadow: 0 0 20px rgba(0, 230, 118, 0.4); transform: scale(1.02); }
    body.my-turn .turn-indicator { border: 1px solid var(--accent); }

    button {
        background: linear-gradient(90deg, var(--primary), #8E86FF);
        color: white;
        border: none;
        padding: 15px;
        width: 100%;
        font-size: 1.1rem;
        font-weight: 800;
        border-radius: 10px;
        cursor: pointer;
        margin-top: 15px;
        text-transform: uppercase;
        letter-spacing: 1px;
    }
    button:active { transform: scale(0.98); }

    #timer-container {
        width: 100%;
        height: 8px;
        background: #333;
        margin-top: 15px;
        border-radius: 4px;
        overflow: hidden;
    }
    #timer-fill {
        height: 100%;
        background: var(--danger);
        width: 0%;
        box-shadow: 0 0 10px var(--danger);
    }

    #log {
        flex-grow: 1;
        overflow-y: auto;
        text-align: center;
        margin: 10px 0;
        font-size: 0.9em;
        display: flex;
        flex-direction: column-reverse; 
    }
    .log-item { margin: 5px 0; padding: 5px; border-radius: 5px; background: rgba(255,255,255,0.05); }
    .log-succ { border-left: 3px solid var(--accent); }
    .log-err { border-left: 3px solid var(--danger); }

    @keyframes shake {
        0% { transform: translate(1px, 1px) rotate(0deg); }
        10% { transform: translate(-1px, -2px) rotate(-1deg); }
        20% { transform: translate(-3px, 0px) rotate(1deg); }
        30% { transform: translate(3px, 2px) rotate(0deg); }
        40% { transform: translate(1px, -1px) rotate(1deg); }
        50% { transform: translate(-1px, 2px) rotate(-1deg); }
        60% { transform: translate(-3px, 1px) rotate(0deg); }
        70% { transform: translate(3px, 1px) rotate(-1deg); }
        80% { transform: translate(-1px, -1px) rotate(1deg); }
        90% { transform: translate(1px, 2px) rotate(0deg); }
        100% { transform: translate(1px, -2px) rotate(-1deg); }
    }
    .shake { animation: shake 0.5s; }
</style>
</head>
<body>

<div id="login">
    <h1>Last Letter Game</h1>
    <input id="nick" placeholder="Enter your name">
    <button onclick="join()">Join Class</button>
</div>

<div id="game-container" style="display:none">
    <div class="top-bar">
        <div class="stat-box">
            <div class="stat-label">Opponent</div>
            <div class="stat-val" id="status" style="font-size:1em">...</div>
            <div id="opp-typing"></div>
        </div>
        <div class="stat-box">
            <div class="stat-label">Score</div>
            <div class="stat-val" id="score">0</div>
        </div>
        <div class="stat-box">
            <div class="stat-label">Errors</div>
            <div class="stat-val" id="err">0/5</div>
        </div>
    </div>

    <div class="turn-indicator">
        <div class="last-word-label">PREVIOUS WORD</div>
        <span id="last-word">START</span>
        <div class="target-box">
            <div class="last-word-label">TARGET LETTER</div>
            <span id="req-letter">ANY</span>
        </div>
    </div>

    <div id="log"></div>

    <div class="input-area">
        <input id="word" placeholder="Waiting..." autocomplete="off" disabled>
        <div id="timer-container"><div id="timer-fill"></div></div>
    </div>
</div>

<script>
let ws;
let myTurn = false;

const sounds = {
    success: new Audio('https://assets.mixkit.co/active_storage/sfx/2000/2000-preview.mp3'), 
    error: new Audio('https://assets.mixkit.co/active_storage/sfx/2018/2018-preview.mp3'), 
    turn: new Audio('https://assets.mixkit.co/active_storage/sfx/2568/2568-preview.mp3') 
};

function join() {
    const name = document.getElementById('nick').value.trim();
    if(!name) return alert("Name required");

    try {
        Object.values(sounds).forEach(s => { s.play().then(()=>s.pause()).catch(e=>{}); });
    } catch(e){}

    document.getElementById('login').style.display = 'none';
    document.getElementById('game-container').style.display = 'flex';
    
    ws = new WebSocket(`ws://${location.host}/ws/student/${encodeURIComponent(name)}`);
    
    ws.onmessage = (e) => {
        if(e.data === "STATUS:WAITING") {
            document.getElementById('status').innerText = "Queued...";
        } else {
            const data = JSON.parse(e.data);
            handleData(data);
        }
    };

    document.addEventListener("visibilitychange", () => {
        if (document.visibilityState === 'hidden') ws.send("FOCUS:LOST");
    });
}

function handleData(data) {
    if(data.type === "MATCH_START") {
        document.getElementById('status').innerText = data.opponent;
        addLog(`Playing vs ${data.opponent}`, 'normal');
    }
    else if(data.type === "TURN_UPDATE") {
        myTurn = data.my_turn;
        const inp = document.getElementById('word');
        const req = document.getElementById('req-letter');
        
        document.getElementById('last-word').innerText = (data.last_word || "START").toUpperCase();
        req.innerText = data.req;
        
        // UPDATE SCORE AND ERROR UI
        document.getElementById('score').innerText = data.my_score;
        document.getElementById('err').innerText = data.my_err + "/5";
        
        document.getElementById('opp-typing').innerText = "";
        
        if(myTurn) {
            document.body.classList.add('my-turn');
            inp.disabled = false;
            inp.placeholder = "Your turn!";
            inp.focus();
            startTimer();
            sounds.turn.play().catch(()=>{});
        } else {
            document.body.classList.remove('my-turn');
            inp.disabled = true;
            inp.placeholder = "Waiting for opponent...";
            inp.blur();
            stopTimer();
        }
    }
    else if(data.type === "TYPING_UPDATE") {
        const el = document.getElementById('opp-typing');
        if(data.text && data.text.length > 0) {
            el.innerText = "Typing: " + data.text;
        } else {
            el.innerText = "";
        }
    }
    else if(data.type === "MSG") {
        const isError = data.text.includes("❌");
        if(isError) {
            document.getElementById('game-container').classList.add('shake');
            setTimeout(()=>document.getElementById('game-container').classList.remove('shake'), 500);
            if(window.navigator.vibrate) window.navigator.vibrate(200);
        }
        
        addLog(data.text, isError ? 'log-err' : 'log-succ');
        
        if(data.sound && sounds[data.sound]) {
            sounds[data.sound].currentTime = 0;
            sounds[data.sound].play().catch(()=>{});
        }
    }
    else if(data.type === "GAME_OVER") {
        if(data.winner === document.getElementById('nick').value.trim()) {
            confetti({ particleCount: 150, spread: 70, origin: { y: 0.6 } });
        }
        setTimeout(() => {
            alert(`GAME OVER! Winner: ${data.winner}\\n${data.reason}`);
            location.reload();
        }, 1000);
    }
}

function addLog(text, cls) {
    const d = document.createElement('div');
    d.innerText = text;
    d.className = `log-item ${cls}`;
    document.getElementById('log').prepend(d);
}

document.getElementById('word').addEventListener('keydown', (e) => {
    if(e.key === "Enter" && myTurn) {
        ws.send("WORD:" + e.target.value);
        e.target.value = "";
    }
});

document.getElementById('word').addEventListener('input', (e) => {
    if(myTurn) {
        ws.send("TYPING:" + e.target.value);
    }
});

function startTimer() {
    const bar = document.getElementById('timer-fill');
    bar.style.transition = 'none';
    bar.style.width = '100%';
    setTimeout(() => {
        bar.style.transition = 'width 15s linear';
        bar.style.width = '0%';
    }, 50);
}
function stopTimer() {
    const bar = document.getElementById('timer-fill');
    bar.style.transition = 'none';
    bar.style.width = '0%';
}
</script>
</body>
</html>
"""

HTML_TEACHER = """
<!DOCTYPE html>
<html>
<head>
<title>Teacher Dashboard</title>
<meta http-equiv="refresh" content="60">
<link href="https://fonts.googleapis.com/css2?family=Roboto+Mono:wght@400;700&display=swap" rel="stylesheet">
<style>
    body { background: #111; color: #eee; font-family: 'Roboto Mono', monospace; padding: 20px; }
    h1 { color: #6C63FF; text-transform: uppercase; border-bottom: 2px solid #333; padding-bottom: 10px; }
    
    .grid { display: grid; grid-template-columns: 300px 1fr; gap: 20px; }
    .card { background: #1a1a1a; padding: 20px; border: 1px solid #333; border-radius: 8px; }
    
    table { width: 100%; border-collapse: collapse; margin-top: 10px; font-size: 0.9em; }
    th, td { padding: 10px; text-align: left; border-bottom: 1px solid #333; }
    th { color: #888; text-transform: uppercase; font-size: 0.8em; }
    
    .status-err { color: #FF1744; font-weight: bold; }
    .status-good { color: #00E676; }
    
    #alerts { height: 200px; overflow-y: auto; background: #220000; border: 1px solid #FF1744; padding: 10px; color: #ff8a80; }
    .alert-item { margin-bottom: 5px; border-bottom: 1px solid #550000; }
    
    .queue-item { padding: 5px; background: #222; margin-bottom: 5px; border-left: 3px solid #6C63FF; }
</style>
</head>
<body>
<h1>👨‍🏫 Teacher Dashboard</h1>

<div class="grid">
    <div>
        <div class="card">
            <h3>Queue (<span id="q-count">0</span>)</h3>
            <div id="q-list"></div>
        </div>
        <div class="card" style="margin-top:20px">
            <h3 style="color:#FF1744">Focus Alerts</h3>
            <div id="alerts"></div>
        </div>
    </div>
    
    <div class="card">
        <h3>Active Matches</h3>
        <table>
            <thead><tr><th>P1 (Score/Err)</th><th>VS</th><th>P2 (Score/Err)</th><th>Latest Word</th></tr></thead>
            <tbody id="match-table"></tbody>
        </table>
    </div>
</div>

<script>
    const ws = new WebSocket(`ws://${location.host}/ws/teacher`);
    const alertSound = new Audio('https://assets.mixkit.co/active_storage/sfx/995/995-preview.mp3');

    ws.onmessage = (e) => {
        if(e.data.startsWith("ALERT:")) {
            const name = e.data.split(":")[1];
            const div = document.createElement('div');
            div.className = 'alert-item';
            div.innerText = `[${new Date().toLocaleTimeString()}] ${name} TABBED OUT`;
            document.getElementById('alerts').prepend(div);
            alertSound.play();
        } else {
            updateDashboard(JSON.parse(e.data));
        }
    };

    function updateDashboard(data) {
        document.getElementById('q-count').innerText = data.queue_len;
        const ql = document.getElementById('q-list');
        ql.innerHTML = "";
        data.waiting_names.forEach(n => {
            ql.innerHTML += `<div class="queue-item">${n}</div>`;
        });

        const tb = document.getElementById('match-table');
        tb.innerHTML = "";
        data.matches.forEach(m => {
            tb.innerHTML += `<tr>
                <td class="${m.p1_err > 0 ? 'status-err' : ''}">${m.p1} (${m.p1_score}/${m.p1_err})</td>
                <td>VS</td>
                <td class="${m.p2_err > 0 ? 'status-err' : ''}">${m.p2} (${m.p2_score}/${m.p2_err})</td>
                <td style="color:#6C63FF">${m.last}</td>
            </tr>`;
        });
    }
</script>
</body>
</html>
"""

HTML_BOARD = """
<!DOCTYPE html>
<html>
<head>
<title>Classroom Board</title>
<link href="https://fonts.googleapis.com/css2?family=Russo+One&display=swap" rel="stylesheet">
<style>
    body { background: #0b0b15; color: white; padding: 40px; font-family: 'Russo One', sans-serif; text-align: center; }
    h1 { font-size: 4em; color: #6C63FF; text-shadow: 0 0 20px rgba(108, 99, 255, 0.5); margin-bottom: 40px; }
    
    #grid { display: flex; flex-wrap: wrap; justify-content: center; gap: 30px; }
    
    .match-card {
        background: #151525;
        width: 350px;
        border-radius: 15px;
        padding: 20px;
        border: 2px solid #333;
        box-shadow: 0 10px 30px rgba(0,0,0,0.5);
        transition: transform 0.3s;
    }
    .match-card:hover { transform: translateY(-5px); border-color: #6C63FF; }
    
    .p-row { display: flex; justify-content: space-between; align-items: center; font-size: 1.5em; margin: 10px 0; }
    .vs { color: #444; font-size: 0.8em; letter-spacing: 2px; }
    .score { background: #222; padding: 5px 15px; border-radius: 8px; color: #00E676; }
    .err { color: #FF1744; font-size: 0.6em; margin-left: 5px; }
    
    .last-word {
        margin-top: 20px;
        padding-top: 15px;
        border-top: 1px solid #333;
        color: #888;
        font-family: sans-serif;
        font-weight: bold;
    }
    .word-highlight { color: #6C63FF; font-size: 1.2em; text-transform: uppercase; }
</style>
</head>
<body>
<h1>Active Matches</h1>
<div id="grid"></div>

<script>
    const ws = new WebSocket(`ws://${location.host}/ws/board`);
    ws.onmessage = (e) => {
        const data = JSON.parse(e.data);
        const grid = document.getElementById('grid');
        grid.innerHTML = "";
        
        if(data.matches.length === 0) grid.innerHTML = "<h2 style='color:#444'>Waiting for players...</h2>";
        
        data.matches.forEach(m => {
            grid.innerHTML += `
            <div class="match-card">
                <div class="p-row">
                    <span>${m.p1} <span class="err">${"X".repeat(m.p1_err)}</span></span>
                    <span class="score">${m.p1_score}</span>
                </div>
                <div class="vs">VERSUS</div>
                <div class="p-row">
                    <span>${m.p2} <span class="err">${"X".repeat(m.p2_err)}</span></span>
                    <span class="score">${m.p2_score}</span>
                </div>
                <div class="last-word">
                    LATEST: <span class="word-highlight">${m.last}</span>
                </div>
            </div>`;
        });
    };
</script>
</body>
</html>
"""

if __name__ == "__main__":
    print("🚀 CLASSROOM SERVER STARTED")
    print("👉 Student: http://localhost:8000")
    print("👨‍🏫 Teacher: http://localhost:8000/teacher")
    print("📺 Board:   http://localhost:8000/board")
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=True)
