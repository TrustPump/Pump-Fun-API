pumpbot/
├── config.py        # tous les réglages (mode simulation verrouillé)
├── listen.py        # étape 1A : test de connexion
├── paper_bot.py     # étape 1B : surveillance + trading fictif + journal
├── requirements.txt
└── data/paper.db    # base SQLite (créée automatiquement)
mkdir pumpbot
cd pumpbot
python -m venv venv
# Windows :
venv\Scripts\activate
# Mac/Linux :
source venv/bin/activate
pip install websockets
websockets
# ============ SÉCURITÉ ============
# Ce projet NE CONTIENT AUCUN code de transaction réelle.
SIMULATION_ONLY = True

# ============ CONNEXION ============
WS_URL = "wss://pumpportal.fun/api/data"
DB_PATH = "data/paper.db"

# ============ ARGENT FICTIF ============
START_BALANCE_SOL = 10.0     # solde fictif de départ
POSITION_SIZE_SOL = 0.1      # taille de chaque achat fictif
MAX_OPEN_POSITIONS = 3

# ============ RÉALISME DE LA SIMULATION ============
FEE_RATE = 0.01              # 1 % de frais à l'achat et à la vente (hypothèse)
SLIPPAGE = 0.03              # 3 % de slippage à l'entrée et à la sortie (hypothèse)
EXEC_DELAY_S = 2             # délai entre le signal et l'exécution

# ============ STRATÉGIE DE DÉPART (volontairement simple) ============
WATCH_SECONDS = 30           # on observe chaque token 30 s avant de décider
MIN_BUYERS = 5               # nb minimum d'acheteurs distincts
MIN_MCAP_GROWTH = 1.3        # market cap x1.3 minimum depuis la création

# ============ GESTION DU RISQUE ============
TAKE_PROFIT = 0.50           # vente à +50 %
STOP_LOSS = -0.25            # vente à -25 %
MAX_HOLD_S = 300             # vente forcée après 5 min
SESSION_LOSS_LIMIT_SOL = 0.5 # on arrête d'acheter si perte cumulée > 0.5 SOL
import asyncio
import json
import websockets

async def main():
    async with websockets.connect("wss://pumpportal.fun/api/data") as ws:
        await ws.send(json.dumps({"method": "subscribeNewToken"}))
        print("Connecté, en attente de nouveaux tokens...\n")
        compteur = 0
        async for message in ws:
            print(json.dumps(json.loads(message), indent=2))
            compteur += 1
            if compteur >= 3:
                break

asyncio.run(main())
import asyncio
import json
import os
import sqlite3
import sys
import time

import websockets

import config

# ---------- Verrous de sécurité ----------
def safety_check():
    if config.SIMULATION_ONLY is not True:
        sys.exit("STOP : SIMULATION_ONLY doit rester True.")
    for var in ("PRIVATE_KEY", "SOLANA_PRIVATE_KEY", "WALLET_SECRET", "SECRET_KEY"):
        if os.getenv(var):
            sys.exit(f"STOP : variable {var} détectée. Aucune clé privée ne doit exister ici.")

safety_check()

# ---------- Base de données (journal) ----------
os.makedirs("data", exist_ok=True)
db = sqlite3.connect(config.DB_PATH)
db.executescript("""
CREATE TABLE IF NOT EXISTS decisions(
    ts REAL, mint TEXT, symbol TEXT, action TEXT, reason TEXT,
    mcap REAL, buyers INTEGER);
CREATE TABLE IF NOT EXISTS trades(
    id INTEGER PRIMARY KEY, mint TEXT, symbol TEXT,
    open_ts REAL, close_ts REAL, entry_mcap REAL, exit_mcap REAL,
    size_sol REAL, pnl_sol REAL, exit_reason TEXT);
""")
db.commit()

def log_decision(t, mint, action, reason):
    db.execute("INSERT INTO decisions VALUES (?,?,?,?,?,?,?)",
               (time.time(), mint, t["symbol"], action, reason,
                t["mcap"], len(t["buyers"])))
    db.commit()
    print(f"[{action}] {t['symbol']} - {reason}")

# ---------- État ----------
balance = config.START_BALANCE_SOL
session_pnl = 0.0
watch = {}  # mint -> infos du token

def sub_msg(mint):
    return json.dumps({"method": "subscribeTokenTrade", "keys": [mint]})

def unsub_msg(mint):
    return json.dumps({"method": "unsubscribeTokenTrade", "keys": [mint]})

# ---------- Réception des messages ----------
async def handle(ws, msg):
    mint = msg.get("mint")
    if not mint:
        return
    tx = msg.get("txType")
    mcap = msg.get("marketCapSol")

    if tx == "create":
        watch[mint] = {
            "symbol": msg.get("symbol", "?"), "t0": time.time(),
            "mcap0": mcap, "mcap": mcap or 0, "buyers": set(),
            "state": "watching",
        }
        await ws.send(sub_msg(mint))
    elif mint in watch:
        t = watch[mint]
        if mcap:
            t["mcap"] = mcap
            if not t["mcap0"]:
                t["mcap0"] = mcap
        if tx == "buy":
            t["buyers"].add(msg.get("traderPublicKey"))

# ---------- Cerveau : décisions + risque (exécuté chaque seconde) ----------
async def ticker(ws):
    global balance, session_pnl
    while True:
        await asyncio.sleep(1)
        now = time.time()
        open_count = sum(1 for t in watch.values() if t["state"] in ("pending", "open"))

        for mint, t in list(watch.items()):
            age = now - t["t0"]

            # 1) Décision après la période d'observation
            if t["state"] == "watching" and age >= config.WATCH_SECONDS:
                growth = (t["mcap"] / t["mcap0"]) if t["mcap0"] else 0
                reasons = []
                if len(t["buyers"]) < config.MIN_BUYERS:
                    reasons.append(f"acheteurs {len(t['buyers'])}<{config.MIN_BUYERS}")
                if growth < config.MIN_MCAP_GROWTH:
                    reasons.append(f"croissance x{growth:.2f}<x{config.MIN_MCAP_GROWTH}")
                if open_count >= config.MAX_OPEN_POSITIONS:
                    reasons.append("trop de positions ouvertes")
                if balance < config.POSITION_SIZE_SOL:
                    reasons.append("solde insuffisant")
                if session_pnl <= -config.SESSION_LOSS_LIMIT_SOL:
                    reasons.append("limite de perte de session atteinte")

                if reasons:
                    log_decision(t, mint, "SKIP", "; ".join(reasons))
                    await ws.send(unsub_msg(mint))
                    del watch[mint]
                else:
                    t["state"] = "pending"
                    t["buy_at"] = now + config.EXEC_DELAY_S
                    open_count += 1
                    log_decision(t, mint, "BUY_SIGNAL",
                                 f"x{growth:.2f}, {len(t['buyers'])} acheteurs")

            # 2) Exécution fictive après le délai
            elif t["state"] == "pending" and now >= t["buy_at"]:
                t["entry"] = t["mcap"] * (1 + config.SLIPPAGE)
                t["units"] = config.POSITION_SIZE_SOL * (1 - config.FEE_RATE) / t["entry"]
                balance -= config.POSITION_SIZE_SOL
                t["open_ts"] = now
                t["state"] = "open"
                log_decision(t, mint, "BUY_FILLED", f"entrée mcap {t['entry']:.2f}")

            # 3) Gestion de la position : TP / SL / timeout
            elif t["state"] == "open":
                exit_price = t["mcap"] * (1 - config.SLIPPAGE)
                proceeds = t["units"] * exit_price * (1 - config.FEE_RATE)
                pnl_pct = proceeds / config.POSITION_SIZE_SOL - 1
                reason = None
                if pnl_pct >= config.TAKE_PROFIT:
                    reason = "take_profit"
                elif pnl_pct <= config.STOP_LOSS:
                    reason = "stop_loss"
                elif now - t["open_ts"] >= config.MAX_HOLD_S:
                    reason = "timeout"
                if reason:
                    pnl = proceeds - config.POSITION_SIZE_SOL
                    balance += proceeds
                    session_pnl += pnl
                    db.execute(
                        "INSERT INTO trades(mint,symbol,open_ts,close_ts,entry_mcap,"
                        "exit_mcap,size_sol,pnl_sol,exit_reason) VALUES (?,?,?,?,?,?,?,?,?)",
                        (mint, t["symbol"], t["open_ts"], now, t["entry"],
                         exit_price, config.POSITION_SIZE_SOL, pnl, reason))
                    db.commit()
                    log_decision(t, mint, "SELL", f"{reason}, PnL {pnl:+.4f} SOL")
                    await ws.send(unsub_msg(mint))
                    del watch[mint]

        if int(now) % 30 == 0:
            print(f"--- Solde fictif {balance:.3f} SOL | PnL session {session_pnl:+.4f} | "
                  f"tokens suivis {len(watch)} ---")

# ---------- Connexion avec reconnexion automatique ----------
async def run():
    while True:
        try:
            async with websockets.connect(config.WS_URL, ping_interval=20) as ws:
                print("Connecté. MODE SIMULATION (argent fictif).")
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                for mint in watch:
                    await ws.send(sub_msg(mint))
                task = asyncio.create_task(ticker(ws))
                try:
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        await handle(ws, msg)
                finally:
                    task.cancel()
        except Exception as e:
            print(f"Connexion perdue ({e}), nouvelle tentative dans 5 s...")
            await asyncio.sleep(5)

if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("\nArrêt. Journal conservé dans", config.DB_PATH)
        python -c "import sqlite3; c=sqlite3.connect('data/paper.db'); print(c.execute('select action,count(*) from decisions group by action').fetchall()); print(c.execute('select symbol,pnl_sol,exit_reason from trades').fetchall())"
        
