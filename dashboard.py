"""Local read-only dashboard: http://127.0.0.1:8787

  python dashboard.py [logfile]

Uses the same environment as the bot (DB_PATH, BANKROLL, ...). It opens the
database read-only and never imports the engine, so it cannot affect trading.
"""
from __future__ import annotations

import json
import re
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from config import Settings, load_settings
from feeds import _get_json

PORT = 8787
ALIVE_S = 360       # an idle bot only leaves a trace at each new 5-minute window
PAIRS = ("pair_cost_arb", "pair_cost_maker")
heartbeat = {"ts": 0.0}
BTC_RANGES = {"1h": ("1m", 60, 60), "4h": ("1m", 60, 240), "24h": ("5m", 300, 288)}
btc_cache: dict[str | int, tuple[float, dict]] = {}


def connect(path: str) -> sqlite3.Connection:
    c = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=3)
    c.row_factory = sqlite3.Row
    return c


def watch(path: str, log_path: str) -> None:
    """The bot's pulse: it commits to the database (data_version changes) or,
    when the order book is empty, only writes warnings to the log."""
    conn, last = None, None
    while True:
        try:
            conn = conn or connect(path)
            log_size = Path(log_path).stat().st_size if Path(log_path).exists() else 0
            v = (conn.execute("PRAGMA data_version").fetchone()[0], log_size)
            if last is not None and v != last:
                heartbeat["ts"] = time.time()
            last = v
        except sqlite3.Error:
            conn, last = None, None
        time.sleep(1)


def collapse(lines: list[str]) -> list[str]:
    """Merge consecutive lines that differ only by timestamp or token id."""
    out: list[list] = []
    for line in lines:
        key = re.sub(r"\d{30,}", "", line[24:])
        if out and out[-1][0] == key:
            out[-1][1:] = [line, out[-1][2] + 1]
        else:
            out.append([key, line, 1])
    return [re.sub(r"\d{30,}", lambda m: m[0][:6] + "…", line) + (f"  (×{n})" if n > 1 else "")
            for _, line, n in out]


def list_runs(current: str) -> list[dict]:
    """The current database plus earlier ones beside it that hold trades."""
    runs = []
    for p in Path(current).resolve().parent.glob("*.sqlite3"):
        try:
            conn = connect(str(p))
            try:
                start, end = conn.execute("SELECT MIN(ts), MAX(ts) FROM fills").fetchone()
                total = conn.execute("SELECT COALESCE(SUM(pnl), 0) FROM settlements").fetchone()[0]
            finally:
                conn.close()
        except sqlite3.Error:
            continue
        is_current = p == Path(current).resolve()
        if start or is_current:
            runs.append({"name": p.name, "start": start, "end": end, "total": total,
                         "current": is_current})
    return sorted(runs, key=lambda r: (r["current"], r["start"] or 0), reverse=True)


def btc_history(rng: str, now: float) -> dict:
    """Real BTC price from Binance, the feed the bot itself uses."""
    cached = btc_cache.get(rng)
    if cached and now - cached[0] < 1.5:             # several tabs, one request
        return cached[1]
    interval, secs, n = BTC_RANGES[rng]
    candles = _get_json("https://api.binance.com/api/v3/klines?symbol=BTCUSDT"
                        f"&interval={interval}&limit={n}")
    window = int(now) - int(now) % 300
    first = candles[0]
    points = [[first[0] / 1000, float(first[1])]]
    points += [[min(c[0] / 1000 + secs, now), float(c[4])] for c in candles]
    data = {"now": now, "points": points, "price": points[-1][1],
            "open": next((float(c[1]) for c in candles if c[0] == window * 1000), None)}
    btc_cache[rng] = (now, data)
    return data


def btc_window(start: int, now: float) -> dict:
    """BTC second by second inside one 5-minute window, to check a trade."""
    cached = btc_cache.get(start)
    if cached and (cached[0] > start + 305 or now - cached[0] < 1.5):
        return cached[1]
    candles = _get_json("https://api.binance.com/api/v3/klines?symbol=BTCUSDT"
                        f"&interval=1s&startTime={start * 1000}&limit=300")
    open_price = float(candles[0][1])
    points = [[start, open_price]] + [[c[0] / 1000 + 1, float(c[4])] for c in candles]
    data = {"now": now, "points": points, "price": points[-1][1], "open": open_price}
    if len(btc_cache) >= 64:
        btc_cache.pop(next(iter(btc_cache)), None)    # oldest entry
    btc_cache[start] = (now, data)
    return data


def snapshot(s: Settings, log_path: str, now: float) -> dict:
    conn = connect(s.db_path)
    try:
        rows = conn.execute(
            "SELECT o.window_start, o.strategy, o.outcome, o.status, f.ts, f.price,"
            " f.size, f.fee_paid, s.pnl, s.outcome_won, s.ts AS settled_ts FROM orders o"
            " JOIN fills f ON f.client_id=o.client_id"
            " LEFT JOIN settlements s ON s.client_id=o.client_id ORDER BY f.id").fetchall()
        halt = conn.execute("SELECT value FROM kv WHERE key='halt_reason'").fetchone()
    finally:
        conn.close()

    trades: dict = {}
    for r in rows:
        t = trades.setdefault((r["window_start"], r["strategy"]), {
            "window": r["window_start"], "strategy": r["strategy"], "ts": r["ts"],
            "legs": [], "cost": 0.0, "fees": 0.0, "pnl": 0.0, "settled_ts": None,
            "open": False, "unhedged": False, "winner": None})
        t["legs"].append({"outcome": r["outcome"], "price": r["price"], "size": r["size"],
                          "ts": r["ts"]})
        t["cost"] += r["price"] * r["size"]
        t["fees"] += r["fee_paid"]
        t["unhedged"] |= r["status"] == "unhedged"
        if r["pnl"] is None:
            t["open"] = True
        else:
            t["pnl"] += r["pnl"]
            t["settled_ts"] = r["settled_ts"]
            t["winner"] = "YES" if (r["outcome"] == "YES") == bool(r["outcome_won"]) else "NO"
    for t in trades.values():
        size = {o: sum(x["size"] for x in t["legs"] if x["outcome"] == o) for o in ("YES", "NO")}
        complete = (t["strategy"] in PAIRS and not t["unhedged"]
                    and size["YES"] > 0 and abs(size["YES"] - size["NO"]) < 1e-6)
        # one leg of a complete pair always pays 1 per share
        t["locked"] = size["YES"] - t["cost"] - t["fees"] if complete else None

    ordered = sorted(trades.values(), key=lambda t: t["ts"])
    closed = sorted((t for t in ordered if not t["open"]), key=lambda t: t["settled_ts"])
    curve, total = [], 0.0
    for t in closed:
        total += t["pnl"]
        if curve and curve[-1]["ts"] == t["settled_ts"]:     # same moment, one point
            curve[-1]["pnl"] = total
            curve[-1]["delta"] += t["pnl"]
        else:
            curve.append({"ts": t["settled_ts"], "pnl": total, "delta": t["pnl"]})
    midnight = int(now) - int(now) % 86400
    try:
        with open(log_path, "rb") as f:
            f.seek(0, 2)
            f.seek(max(0, f.tell() - 65536))
            log = f.read().decode("utf-8", "replace").splitlines()
        log = collapse(log)[-14:]
    except OSError:
        log = []
    beat = heartbeat["ts"]
    return {
        "now": now, "dry_run": s.dry_run, "bankroll": s.bankroll,
        "halt": halt["value"] if halt else None,
        "alive": bool(beat) and now - beat < ALIVE_S, "beat": beat or None,
        "total": total, "today": sum(t["pnl"] for t in closed if t["settled_ts"] >= midnight),
        "budget": s.daily_loss_budget,
        "closed": len(closed), "wins": sum(t["pnl"] > 0 for t in closed),
        "open": len(ordered) - len(closed),
        "locked": sum(t["locked"] or 0.0 for t in ordered if t["open"]),
        "fees": sum(t["fees"] for t in ordered),
        "curve": curve, "trades": ordered[::-1][:50], "log": log[::-1],
    }


PAGE = r"""<!doctype html><html lang="it" data-theme="dark"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>PolyBot</title>
<link rel="icon" href="data:,"><style>
:root{color-scheme:light dark;--page:light-dark(#edf2f8,#070b14);--card:light-dark(#fffffff2,#0e1524f2);--solid:light-dark(#fff,#0e1524);
--ink:light-dark(#121a28,#e8eef8);--ink2:light-dark(#566176,#8e9db5);--line:light-dark(#d8e0ec,#1f2b42);--grid:light-dark(#d5deeb80,#16203560);
--series:light-dark(#1769d2,#3d9bff);--up:light-dark(#0a7f45,#2ecc8f);--down:light-dark(#c92a37,#ff6b6b);--mono:"Cascadia Mono",Consolas,monospace}
html[data-theme=dark]{color-scheme:dark}html[data-theme=light]{color-scheme:light}
*{box-sizing:border-box}body{margin:0;color:var(--ink);font:15px/1.45 "Segoe UI",system-ui,sans-serif;min-height:100vh;
background:linear-gradient(var(--grid) 1px,transparent 1px) 0 0/100% 44px fixed,linear-gradient(90deg,var(--grid) 1px,transparent 1px) 0 0/44px 100% fixed,var(--page)}
/* only transforms move: the GPU slides ready-made layers, nothing is redrawn */
#sky{position:fixed;inset:0;z-index:-1;overflow:hidden;contain:strict;pointer-events:none}
#bg{position:absolute;left:0;top:0;width:200%;height:100%;opacity:.32}.move #bg{animation:drift 100s linear infinite;will-change:transform}
#sky i{display:none;position:absolute;border-radius:2px}.move i{display:block!important;will-change:transform}
#sky .h{left:-160px;width:160px;height:2px;background:linear-gradient(90deg,transparent,var(--series));animation:goh linear infinite}
#sky .v{top:-160px;width:2px;height:160px;background:linear-gradient(transparent,var(--up));animation:gov linear infinite}
@keyframes drift{to{transform:translateX(-50%)}}@keyframes goh{to{transform:translateX(calc(100vw + 160px))}}@keyframes gov{to{transform:translateY(calc(100vh + 160px))}}
main{max-width:1080px;margin:auto;padding:24px 16px;display:grid;gap:16px}
header{display:flex;flex-wrap:wrap;gap:8px 20px;align-items:center}h1{font-size:22px;margin:0;display:flex;align-items:center;gap:10px}h1 svg{width:30px;height:30px}h2{font-size:15px;margin:0 0 12px}
.card{background:var(--card);border:1px solid var(--line);border-top:2px solid var(--series);border-radius:8px;padding:16px;min-width:0}
.dot{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:7px;background:#fbb315}.good{background:var(--up);animation:pulse 2s infinite}.bad{background:var(--down)}
@keyframes pulse{0%{box-shadow:0 0 0 0 var(--up)}70%,100%{box-shadow:0 0 0 8px transparent}}@media(prefers-reduced-motion:reduce){.good{animation:none}}
.muted{color:var(--ink2);font-size:13px}.right{margin-left:auto}.up{color:var(--up)}.down{color:var(--down)}
select,button,.menu>summary{font:inherit;color:var(--ink);background:var(--solid);border:1px solid var(--line);border-radius:6px;padding:6px 10px;max-width:100%;cursor:pointer}
:focus-visible{outline:2px solid var(--series);outline-offset:2px}
.menu{position:relative}.menu>summary{list-style:none}.menu>summary::-webkit-details-marker{display:none}
.menu>div{position:absolute;right:0;top:calc(100% + 6px);z-index:5;display:grid;gap:12px;width:250px;background:var(--solid);border:1px solid var(--line);border-radius:8px;padding:14px;box-shadow:0 10px 30px #0006}
@media(max-width:760px){.menu{margin-left:auto}}.menu label{display:flex;justify-content:space-between;align-items:center;gap:10px}
.bar{height:4px;border-radius:2px;background:var(--line);overflow:hidden}.bar i{display:block;height:100%;background:var(--series)}
#wbar{background:var(--down);margin:6px 0}#wbar i{background:var(--up)}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:16px}
.val{font:600 25px/1.4 var(--mono);margin:2px 0}.scroll{overflow-x:auto}
table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}th,td{text-align:left;padding:8px 12px 8px 0;border-bottom:1px solid var(--line);white-space:nowrap}
th{color:var(--ink2);font-weight:500;font-size:13px}.n{text-align:right}
#ops>summary{cursor:pointer;font-weight:600}#ops[open]>summary{margin-bottom:8px}
#plot,#bplot{position:relative}#chart svg,#bchart svg{display:block;width:100%;height:240px}#chart text,#bchart text{fill:var(--ink2);font-size:12px}
#tip,#btip{position:absolute;pointer-events:none;background:var(--solid);border:1px solid var(--line);border-radius:6px;padding:6px 9px;font-size:13px;white-space:nowrap;display:none}
#rows tr[tabindex]{cursor:pointer}#rows tr[tabindex]:hover,#rows tr.sel{background:var(--line)}#rows tr.sel td:first-child{box-shadow:inset 3px 0 var(--series);padding-left:10px}
pre{margin:0;font:12px/1.6 var(--mono);overflow-x:auto}
</style></head><body><div id="sky" aria-hidden="true"><svg id="bg"></svg></div><main>
<header><h1><svg viewBox="0 0 30 30" aria-hidden="true"><g stroke-width="2"><path d="M6 8v18M24 3v17" stroke="var(--up)"/><path d="M15 5v19" stroke="var(--down)"/></g><g><rect x="3" y="13" width="6" height="9" rx="1" fill="var(--up)"/><rect x="12" y="9" width="6" height="10" rx="1" fill="var(--down)"/><rect x="21" y="6" width="6" height="10" rx="1" fill="var(--up)"/></g></svg>PolyBot</h1>
<span><i class="dot" id="dot"></i><b id="state">…</b></span><span class="muted" id="mode"></span><span class="right muted" id="clock"></span>
<details class="menu" id="menu"><summary>⚙ <span data-i="settings"></span></summary><div>
<label><span data-i="language"></span><select id="lang"><option value="it">Italiano<option value="en">English</select></label>
<label><span data-i="theme"></span><select id="theme"><option value="dark" data-i="dark"><option value="light" data-i="light"><option value="auto" data-i="auto"></select></label>
<label><span data-i="background"></span><input type="checkbox" id="candles"></label>
<label><span data-i="motion"></span><input type="checkbox" id="motion"></label></div></details></header>
<div class="bar"><i id="winbar"></i></div>
<label class="muted"><span data-i="run"></span>: <select id="run"></select></label>
<section class="tiles">
<div class="card"><div class="muted" data-i="total"></div><div class="val" id="total">–</div><div class="muted" data-i="totalS"></div></div>
<div class="card"><div class="muted" data-i="today"></div><div class="val" id="today">–</div><div class="muted" id="todayS"></div></div>
<div class="card"><div class="muted" data-i="closed"></div><div class="val" id="closed">–</div><div class="bar" id="wbar" hidden><i></i></div><div class="muted" id="closedS"></div></div>
<div class="card"><div class="muted" data-i="open"></div><div class="val" id="open">–</div><div class="muted" id="openS"></div></div>
</section>
<section class="card" id="btc"><header><h2 id="btitle"></h2><span class="right"><button id="live" data-i="live" hidden></button><select id="range"><option value="1h" data-i="h1"><option value="4h" data-i="h4"><option value="24h" data-i="h24"></select></span></header>
<div class="val" id="bprice">–</div><div class="muted" id="bdiff"></div>
<div id="bplot"><div id="bchart"></div><div id="btip"></div></div><div class="muted" data-i="source"></div></section>
<section class="card"><h2 data-i="curve"></h2><div id="plot"><div id="chart"></div><div id="tip"></div></div></section>
<details class="card" id="ops"><summary><span data-i="trades"></span> <span class="muted" id="count"></span></summary><p class="muted" data-i="hint"></p><div class="scroll"><table><thead><tr><th data-i="time"><th data-i="window"><th data-i="strategy"><th data-i="buys"><th class="n" data-i="cost"><th class="n" data-i="fees"><th data-i="winner"><th data-i="status"><th class="n" data-i="result"></tr></thead><tbody id="rows"></tbody></table></div></details>
<section class="card"><h2 data-i="activity"></h2><pre id="log"></pre></section>
</main><script>
const I18N={it:{loc:'it-IT',settings:'Impostazioni',language:'Lingua',theme:'Tema',dark:'Scuro',light:'Chiaro',auto:'Come il sistema',background:'Candele BTC sullo sfondo',motion:'Sfondo in movimento',
run:'Prova',total:'Risultato totale',totalS:'USDC, commissioni comprese',today:'Oggi (giorno UTC)',closed:'Operazioni chiuse',open:'In attesa di esito',
live:'← Prezzo in tempo reale',h1:'Ultima ora',h4:'Ultime 4 ore',h24:'Ultime 24 ore',btc:'Prezzo reale di BTC',curve:'Risultato cumulato (USDC simulati)',
source:"Linea tratteggiata: prezzo a inizio finestra. Fonte Binance BTC/USDT; Polymarket decide l'esito con Chainlink, che può differire di qualche dollaro.",
trades:'Operazioni',hint:"Clicca un'operazione per confrontarla con il prezzo di BTC in quei 5 minuti.",time:'Ora',window:'Finestra',strategy:'Strategia',buys:'Acquisti',cost:'Costo',fees:'Commissioni',winner:'Ha vinto',status:'Stato',result:'Risultato',activity:'Attività del bot',
pair_cost_arb:'Arbitraggio',pair_cost_maker:'Maker',brownian_dir:'Direzionale',YES:'SU',NO:'GIÙ',
ended:'Prova conclusa',halted:'Fermo per protezione: ',running:'In esecuzione',silent:'Nessun segnale recente dal bot',down:'Dashboard scollegata o database non leggibile',
sim:'Simulazione',real:'REALE',capital:v=>` · capitale ${v} USDC`,limit:v=>`limite di perdita ${v} USDC`,noLimit:'nessun limite di perdita',wins:(a,b)=>`${a} in guadagno · ${b} no`,none:'ancora nessuna',
locked:v=>`risultato coppie complete ${v}`,noOpen:'nessuna posizione aperta',noCurve:'Il grafico parte dalla prima operazione chiusa, poco dopo la fine della finestra di 5 minuti.',curveNow:v=>`Risultato cumulato, ora ${v} USDC`,
tip:(a,b)=>`totale ${a}`+(b?` · variazione ${b}`:''),current:'In corso',naked:'⚠ Scoperta',win:'✓ Guadagno',loss:'✕ Perdita',pair:'◷ Coppia completa',wait:'◷ In attesa',expected:'previsto',noTrades:'Ancora nessuna operazione.',last:n=>`ultime ${n}`,noLog:'Log non trovato.',
clock:v=>`Finestra attuale: chiude tra ${v}`,noOpenPrice:'Prezzo di inizio finestra non disponibile',diff:(a,b)=>`${a} dall'inizio della finestra (${b})`,stale:'Prezzo non aggiornato: Binance non raggiungibile',priceNow:v=>`Prezzo di BTC, ora ${v}`,
title:(a,b)=>`${a} · finestra ${b}`,inProgress:'◷ In corso',buy:(s,p,t,g)=>`${s} a ${p} alle ${t}, con BTC a ${g} dall'inizio`,bought:v=>`Comprato ${v}.`,endAt:(g,s)=>` A fine finestra BTC era a ${g}: ha vinto ${s} (esito ufficiale).`,nowAt:g=>` Ora BTC è a ${g} dall'inizio.`,
opposite:' Binance indicava il lato opposto: decide il prezzo Chainlink.',both:' Ha comprato entrambi i lati: il risultato non dipende da BTC.',mark:(v)=>`Compra ${v}`,at:'a',fromOpen:g=>`${g} dall'inizio`,range:'Periodo'},
en:{loc:'en-GB',settings:'Settings',language:'Language',theme:'Theme',dark:'Dark',light:'Light',auto:'Same as system',background:'BTC candles in background',motion:'Moving background',
run:'Run',total:'Total result',totalS:'USDC, fees included',today:'Today (UTC day)',closed:'Closed trades',open:'Awaiting result',
live:'← Live price',h1:'Last hour',h4:'Last 4 hours',h24:'Last 24 hours',btc:'Real BTC price',curve:'Cumulative result (simulated USDC)',
source:'Dashed line: price at the start of the window. Source: Binance BTC/USDT; Polymarket settles on Chainlink, which can differ by a few dollars.',
trades:'Trades',hint:'Click a trade to compare it with the BTC price in those 5 minutes.',time:'Time',window:'Window',strategy:'Strategy',buys:'Bought',cost:'Cost',fees:'Fees',winner:'Winner',status:'Status',result:'Result',activity:'Bot activity',
pair_cost_arb:'Arbitrage',pair_cost_maker:'Maker',brownian_dir:'Directional',YES:'UP',NO:'DOWN',
ended:'Run finished',halted:'Stopped for protection: ',running:'Running',silent:'No recent signal from the bot',down:'Dashboard disconnected or database unreadable',
sim:'Simulation',real:'LIVE',capital:v=>` · bankroll ${v} USDC`,limit:v=>`loss limit ${v} USDC`,noLimit:'no loss limit',wins:(a,b)=>`${a} in profit · ${b} not`,none:'none yet',
locked:v=>`complete pairs result ${v}`,noOpen:'no open position',noCurve:'The chart starts at the first closed trade, shortly after its 5-minute window ends.',curveNow:v=>`Cumulative result, now ${v} USDC`,
tip:(a,b)=>`total ${a}`+(b?` · change ${b}`:''),current:'Current',naked:'⚠ Unhedged',win:'✓ Profit',loss:'✕ Loss',pair:'◷ Complete pair',wait:'◷ Waiting',expected:'expected',noTrades:'No trades yet.',last:n=>`latest ${n}`,noLog:'Log not found.',
clock:v=>`Current window: closes in ${v}`,noOpenPrice:'Window opening price not available',diff:(a,b)=>`${a} since the window opened (${b})`,stale:'Price not updated: Binance unreachable',priceNow:v=>`BTC price, now ${v}`,
title:(a,b)=>`${a} · window ${b}`,inProgress:'◷ In progress',buy:(s,p,t,g)=>`${s} at ${p} at ${t}, with BTC ${g} from the open`,bought:v=>`Bought ${v}.`,endAt:(g,s)=>` At the end BTC was ${g} from the open: ${s} won (official result).`,nowAt:g=>` BTC is now ${g} from the open.`,
opposite:' Binance pointed the other way: the Chainlink price decides.',both:' It bought both sides: the result does not depend on BTC.',mark:(v)=>`Buy ${v}`,at:'at',fromOpen:g=>`${g} from the open`,range:'Period'}};
const $=id=>document.getElementById(id),pref=(k,v)=>{try{if(v===undefined)return localStorage.getItem(k);localStorage.setItem(k,v)}catch{return null}};
let lang=pref('lang')==='en'?'en':'it',tx=I18N[lang];
const clockTime=(t,o)=>new Date(t*1000).toLocaleTimeString(tx.loc,o),hm=t=>clockTime(t,{hour:'2-digit',minute:'2-digit'}),hms=t=>clockTime(t),
num=(v,d=2)=>v.toLocaleString(tx.loc,{minimumFractionDigits:d,maximumFractionDigits:d}),sign=v=>v>0?'+':v<0?'−':'',
usd=v=>{const r=Math.abs(v)<.0005?0:v;return sign(r)+num(Math.abs(r),3)},
money=v=>lang==='en'?'$'+num(v):num(v)+' $',gap=v=>sign(v)+money(Math.abs(v)),tone=v=>Math.abs(v)<.0005?'':v>0?' up':' down',span=t=>hm(t)+'–'+hm(t+300);
let run='',runsKey='',skew=0,curveKey='',width=0,last=null;
function state(cls,text){$('dot').className='dot '+cls;$('state').textContent=text}
function axes(w,H,L,R,T,B,lo,hi,t0,t1,n,x,y,zero){const raw=(hi-lo)/4,mag=10**Math.floor(Math.log10(raw)),step=[1,2,5,10].map(k=>k*mag).find(k=>k>=raw);let g='';
  for(let v=Math.ceil(lo/step)*step;v<=hi;v+=step){const z=Math.abs(v)<step/2;g+=`<line x1="${L}" x2="${w-R}" y1="${y(v)}" y2="${y(v)}" stroke="var(--line)" stroke-width="${z?2:1}"/><text x="${L-8}" y="${y(v)+4}" text-anchor="end">${num(z?0:v,zero?(step<.01?3:2):step<1?1:0)}</text>`}
  for(let i=0;i<=n;i++){const t=t0+(t1-t0)*i/n;g+=`<text x="${x(t)}" y="${H-6}" text-anchor="${i?i===n?'end':'middle':'start'}">${hm(t)}</text>`}return g}
const fade=id=>`<defs><linearGradient id="${id}" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="var(--series)" stop-opacity=".32"/><stop offset="1" stop-color="var(--series)" stop-opacity="0"/></linearGradient></defs>`;
function draw(c){
  const w=$('chart').clientWidth,key=lang+JSON.stringify(c);if(key===curveKey&&w===width)return;curveKey=key;width=w;$('tip').style.display='none';
  if(!c.length){$('chart').innerHTML=`<p class="muted">${tx.noCurve}</p>`;return}
  const H=240,L=62,R=16,T=12,B=28,pts=[{ts:c[0].ts-300,pnl:0,delta:null},...c];
  let lo=Math.min(...pts.map(p=>p.pnl)),hi=Math.max(...pts.map(p=>p.pnl));const pad=Math.max((hi-lo)*.12,.01);lo-=pad;hi+=pad;
  const t0=pts[0].ts,t1=Math.max(pts.at(-1).ts,t0+1),x=t=>L+(t-t0)/(t1-t0)*(w-L-R),y=v=>T+(hi-v)/(hi-lo)*(H-T-B);
  const g=axes(w,H,L,R,T,B,lo,hi,t0,t1,w<500?2:4,x,y,true);
  let d=`M${x(t0)},${y(0)}`;for(const p of pts.slice(1))d+=`H${x(p.ts)}V${y(p.pnl)}`;const e=pts.at(-1);
  $('chart').innerHTML=`<svg role="img" aria-label="${tx.curveNow(usd(e.pnl))}">${fade('f1')}${g}<path d="${d}V${y(0)}Z" fill="url(#f1)"/><path d="${d}" fill="none" stroke="var(--series)" stroke-width="2"/><line id="cross" y1="${T}" y2="${H-B}" stroke="var(--ink2)" visibility="hidden"/><circle id="mark" cx="${x(e.ts)}" cy="${y(e.pnl)}" r="4.5" fill="var(--series)" stroke="var(--solid)" stroke-width="2"/></svg>`;
  const svg=$('chart').firstChild,set=p=>{$('mark').setAttribute('cx',x(p.ts));$('mark').setAttribute('cy',y(p.pnl))};
  svg.onpointermove=ev=>{const mx=ev.clientX-svg.getBoundingClientRect().left,p=pts.reduce((a,b)=>Math.abs(x(b.ts)-mx)<Math.abs(x(a.ts)-mx)?b:a);
    set(p);$('cross').setAttribute('x1',x(p.ts));$('cross').setAttribute('x2',x(p.ts));$('cross').setAttribute('visibility','visible');
    const tip=$('tip');tip.textContent=`${hm(p.ts)} · `+tx.tip(usd(p.pnl),p.delta===null?'':usd(p.delta));tip.style.display='block';
    tip.style.left=Math.max(0,Math.min(x(p.ts)+10,w-tip.offsetWidth))+'px';tip.style.top=T+'px'};
  svg.onpointerleave=()=>{set(e);$('cross').setAttribute('visibility','hidden');$('tip').style.display='none'};
}
const day=t=>new Date(t*1000).toLocaleDateString(tx.loc,{day:'2-digit',month:'2-digit'})+' '+hm(t);
function runs(list){const key=lang+JSON.stringify(list);if(key===runsKey||document.activeElement===$('run')&&runsKey)return;runsKey=key;
  $('run').replaceChildren(...list.map(r=>{const o=document.createElement('option');o.value=r.current?'':r.name;
    o.textContent=(r.current?tx.current:day(r.start)+' – '+hm(r.end))+' · '+usd(r.total)+' USDC · '+r.name;return o}));$('run').value=run}
$('run').onchange=e=>{run=e.target.value;e.target.blur();if(sel)pick(null);poll()};
function render(d){last=d;skew=d.now-Date.now()/1000;runs(d.runs);
  if(d.archived)state('',tx.ended);else if(d.halt)state('bad',tx.halted+d.halt);else if(d.alive)state('good',tx.running);else state('',tx.silent);
  $('mode').textContent=(d.dry_run?tx.sim:tx.real)+(d.archived?'':tx.capital(num(d.bankroll,0)));
  $('total').textContent=usd(d.total);$('total').className='val'+tone(d.total);
  $('today').textContent=usd(d.today);$('today').className='val'+tone(d.today);$('todayS').textContent=d.budget?tx.limit(num(d.budget)):tx.noLimit;
  $('closed').textContent=d.closed;$('closedS').textContent=d.closed?tx.wins(d.wins,d.closed-d.wins):tx.none;
  $('wbar').hidden=!d.closed;$('wbar').firstChild.style.width=(d.closed?d.wins/d.closed*100:0)+'%';
  $('open').textContent=d.open;$('openS').textContent=d.open?tx.locked(usd(d.locked)):tx.noOpen;
  draw(d.curve);table(d.trades);
  $('log').textContent=d.log.join('\n')||tx.noLog;
}
const key=t=>t.window+t.strategy;let sel=null,rowsKey='';
function table(trades){const k=JSON.stringify([lang,sel,trades]);if(k===rowsKey)return;rowsKey=k;$('count').textContent=trades.length?`(${tx.last(trades.length)})`:'';
  $('rows').replaceChildren(...trades.map(t=>{const tr=document.createElement('tr');tr.tabIndex=0;if(sel===key(t))tr.className='sel';
    tr.onclick=()=>pick(key(t));tr.onkeydown=e=>{if(e.key==='Enter')pick(key(t))};
    const st=t.unhedged?tx.naked:!t.open?(t.pnl>0?tx.win:tx.loss):t.locked!==null?tx.pair:tx.wait;
    const res=!t.open?usd(t.pnl):t.locked!==null?usd(t.locked)+' '+tx.expected:'–';
    [hm(t.ts),span(t.window),tx[t.strategy]||t.strategy,t.legs.map(l=>`${tx[l.outcome]} ${num(l.size)} ${tx.at} ${num(l.price)}`).join(' + '),num(t.cost),num(t.fees,3),tx[t.winner]||'–',st,res]
    .forEach((v,i)=>{const td=document.createElement('td');td.textContent=v;if([4,5,8].includes(i))td.className='n';if(i===8&&!t.open)td.className+=tone(t.pnl);tr.append(td)});return tr}));
  if(!trades.length)$('rows').innerHTML=`<tr><td colspan="9" class="muted">${tx.noTrades}</td></tr>`;
}
let btc=null,btimer,bx=null;
function pick(k){sel=k;bx=null;btc=null;$('live').hidden=!k;$('range').hidden=!!k;$('btitle').textContent=tx.btc;$('bprice').textContent='…';$('bprice').className='val';$('bdiff').textContent='';$('bchart').replaceChildren();$('btip').style.display='none';
  if(last)table(last.trades);if(k)$('btc').scrollIntoView({behavior:'smooth',block:'start'});pollBtc()}
$('live').onclick=()=>pick(null);
function explain(d,t){const at=ts=>d.points.reduce((a,b)=>Math.abs(b[0]-ts)<Math.abs(a[0]-ts)?b:a)[1]-d.open,end=d.price-d.open;
  $('btitle').textContent=tx.title(tx[t.strategy]||t.strategy,span(t.window));
  $('bprice').textContent=t.open?tx.inProgress:(t.pnl>0?tx.win:tx.loss)+' '+usd(t.pnl)+' USDC';$('bprice').className='val'+(t.open?'':tone(t.pnl));
  let s=tx.bought(t.legs.map(l=>tx.buy(tx[l.outcome],num(l.price),hms(l.ts),gap(at(l.ts)))).join('; '))+(t.winner?tx.endAt(gap(end),tx[t.winner]):tx.nowAt(gap(end)));
  if(t.winner&&(end>0)!==(t.winner==='YES'))s+=tx.opposite;
  if(t.locked!==null)s+=tx.both;
  $('bdiff').textContent=s}
function drawBtc(d){btc=d;const trade=sel&&last&&last.trades.find(t=>key(t)===sel);if(sel&&!trade)return;const w=$('bchart').clientWidth,H=240,L=62,R=16,T=12,B=28,p=d.points;
  const all=p.map(q=>q[1]).concat(d.open??[]);let lo=Math.min(...all),hi=Math.max(...all);const pad=Math.max((hi-lo)*.1,1);lo-=pad;hi+=trade?pad*3.5:pad;
  const t0=p[0][0],t1=trade?t0+300:p.at(-1)[0],x=t=>L+(t-t0)/(t1-t0)*(w-L-R),y=v=>T+(hi-v)/(hi-lo)*(H-T-B);
  let g=axes(w,H,L,R,T,B,lo,hi,t0,t1,trade?5:w<500?2:4,x,y,false),marks='';
  if(trade){const by={};for(const l of trade.legs)(by[l.ts]??=[]).push(l);
    Object.values(by).forEach((ls,i)=>{const t=Math.min(ls[0].ts,t1),X=x(t),q=p.reduce((a,b)=>Math.abs(b[0]-t)<Math.abs(a[0]-t)?b:a),right=X>w*.6;
      marks+=`<line x1="${X}" x2="${X}" y1="${T}" y2="${H-B}" stroke="var(--ink)"/><circle cx="${X}" cy="${y(q[1])}" r="5" fill="var(--solid)" stroke="var(--ink)" stroke-width="2"/><text x="${X+(right?-8:8)}" y="${T+11+i*16}" text-anchor="${right?'end':'start'}" style="fill:var(--ink)">${tx.mark(ls.map(l=>`${tx[l.outcome]} ${tx.at} ${num(l.price)}`).join(' + '))}</text>`})}
  if(d.open!==null)g+=`<line x1="${L}" x2="${w-R}" y1="${y(d.open)}" y2="${y(d.open)}" stroke="var(--ink2)" stroke-dasharray="5 4"/>`;
  if(trade)explain(d,trade);else{$('btitle').textContent=tx.btc;$('bprice').textContent=money(d.price);const k=d.open===null?0:d.price-d.open;
  $('bdiff').textContent=d.open===null?tx.noOpenPrice:(k>0?'▲ ':k<0?'▼ ':'')+tx.diff(gap(k),money(d.open))}
  const line='M'+p.map(q=>x(q[0])+','+y(q[1])).join('L'),to=v=>`${line}L${x(p.at(-1)[0])},${v}L${x(t0)},${v}Z`,O=trade&&y(d.open);
  const area=trade?`<clipPath id="above"><rect x="0" y="0" width="${w}" height="${O}"/></clipPath><clipPath id="below"><rect x="0" y="${O}" width="${w}" height="${H-O}"/></clipPath><path d="${to(O)}" fill="var(--up)" fill-opacity=".22" clip-path="url(#above)"/><path d="${to(O)}" fill="var(--down)" fill-opacity=".22" clip-path="url(#below)"/>`:`${fade('f2')}<path d="${to(H-B)}" fill="url(#f2)"/>`;
  $('bchart').innerHTML=`<svg role="img" aria-label="${tx.priceNow(money(d.price))}">${area}${g}<path d="${line}" fill="none" stroke="var(--series)" stroke-width="2" stroke-linejoin="round"/>${marks}<line id="bcross" y1="${T}" y2="${H-B}" stroke="var(--ink2)" visibility="hidden"/><circle id="bmark" r="4.5" fill="var(--series)" stroke="var(--solid)" stroke-width="2"/></svg>`;
  const svg=$('bchart').firstChild,tip=$('btip'),set=q=>{$('bmark').setAttribute('cx',x(q[0]));$('bmark').setAttribute('cy',y(q[1]))};
  const show=()=>{if(bx===null){set(p.at(-1));$('bcross').setAttribute('visibility','hidden');tip.style.display='none';return}
    const q=p.reduce((a,b)=>Math.abs(x(b[0])-bx)<Math.abs(x(a[0])-bx)?b:a);set(q);const c=$('bcross');c.setAttribute('x1',x(q[0]));c.setAttribute('x2',x(q[0]));c.setAttribute('visibility','visible');
    tip.textContent=`${(trade?hms:hm)(q[0])} · ${money(q[1])}`+(trade?' · '+tx.fromOpen(gap(q[1]-d.open)):'');tip.style.display='block';tip.style.left=Math.max(0,Math.min(x(q[0])+10,w-tip.offsetWidth))+'px';tip.style.top=T+'px'};
  svg.onpointermove=ev=>{bx=ev.clientX-svg.getBoundingClientRect().left;show()};svg.onpointerleave=()=>{bx=null;show()};show();
}
async function pollBtc(){clearTimeout(btimer);const url=()=>'/btc?'+(sel?'window='+parseInt(sel):'range='+$('range').value),asked=url();try{const r=await fetch(asked);if(!r.ok)throw 0;const d=await r.json();if(asked===url())drawBtc(d)}
  catch{$('bdiff').textContent=tx.stale}clearTimeout(btimer);btimer=setTimeout(pollBtc,2000)}
$('range').onchange=pollBtc;
// background: the real last 24 hours of BTC as faint 20-minute candles
let bgPts=null;
function drawBg(){const on=$('candles').checked;$('bg').style.display=on?'':'none';if(!on||!bgPts)return;
  const W=innerWidth,H=innerHeight,v=bgPts.map(p=>p[1]),lo=Math.min(...v),hi=Math.max(...v),n=Math.floor((v.length-1)/4),cw=W/n,y=a=>H*.12+(hi-a)/(hi-lo||1)*H*.76;let g='';
  for(let i=0;i<n;i++){const s=v.slice(i*4,i*4+5),o=s[0],c=s.at(-1),X=(i+.5)*cw,col=c>=o?'var(--up)':'var(--down)';
    g+=`<line x1="${X}" x2="${X}" y1="${y(Math.max(...s))-5}" y2="${y(Math.min(...s))+5}" stroke="${col}"/><rect x="${X-cw*.32}" y="${y(Math.max(o,c))}" width="${cw*.64}" height="${Math.max(2,Math.abs(y(o)-y(c)))}" fill="${col}"/>`}
  $('bg').innerHTML=`<g>${g}</g><g transform="translate(${W})">${g}</g>`}      // twice, so the drift loops
async function pollBg(){try{if($('candles').checked){const r=await fetch('/btc?range=24h');if(r.ok){bgPts=(await r.json()).points;drawBg()}}}catch{}}
function setLang(){tx=I18N[lang];document.documentElement.lang=lang;for(const e of document.querySelectorAll('[data-i]'))e.textContent=tx[e.dataset.i];
  $('range').setAttribute('aria-label',tx.range);if(!btc)$('btitle').textContent=tx.btc;if(last)render(last);if(btc)drawBtc(btc);tick()}
$('lang').value=lang;$('lang').onchange=e=>{lang=e.target.value;pref('lang',lang);setLang()};
$('theme').value=document.documentElement.dataset.theme=pref('theme')||'dark';$('theme').onchange=e=>{document.documentElement.dataset.theme=e.target.value;pref('theme',e.target.value)};
$('candles').checked=pref('candles')!=='0';$('candles').onchange=e=>{pref('candles',e.target.checked?'1':'0');drawBg();pollBg()};
// light pulses along the 44px grid lines
for(let i=0;i<10;i++){const p=document.createElement('i'),h=i%2===0;p.className=h?'h':'v';p.style[h?'top':'left']=44*(h?2+i*2:1+i*4)-1+'px';
  p.style.animationDuration=9+i*7%8+'s';p.style.animationDelay=-i*3.7+'s';$('sky').append(p)}
$('motion').checked=pref('motion')?pref('motion')==='1':!matchMedia('(prefers-reduced-motion:reduce)').matches;
const move=()=>$('sky').classList.toggle('move',$('motion').checked);move();$('motion').onchange=()=>{pref('motion',$('motion').checked?'1':'0');move()};
$('ops').open=pref('ops')!=='0';$('ops').ontoggle=()=>pref('ops',$('ops').open?'1':'0');
addEventListener('click',e=>{if(!$('menu').contains(e.target))$('menu').open=false});
addEventListener('keydown',e=>{if(e.key==='Escape')$('menu').open=false});
let timer;async function poll(){clearTimeout(timer);const asked=run;try{const r=await fetch('/api?run='+encodeURIComponent(asked));if(!r.ok)throw 0;const d=await r.json();if(asked===run)render(d)}catch{state('bad',tx.down)}clearTimeout(timer);timer=setTimeout(poll,2000)}
function tick(){const r=300-Math.floor(Date.now()/1000+skew)%300;$('clock').textContent=tx.clock(`${Math.floor(r/60)}:${String(r%60).padStart(2,'0')}`);$('winbar').style.width=(300-r)/3+'%'}
setInterval(tick,500);setInterval(pollBg,300000);
addEventListener('resize',()=>{last&&draw(last.curve);btc&&drawBtc(btc);drawBg()});setLang();poll();pollBtc();pollBg();
</script></body></html>"""


def make_handler(settings: Settings, log_path: str):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.headers.get("Host") not in (f"127.0.0.1:{PORT}", f"localhost:{PORT}"):
                return self.reply(403, "text/plain", "forbidden")
            if self.path == "/":
                return self.reply(200, "text/html; charset=utf-8", PAGE)
            # another site open in the browser must not drive our Binance requests
            if self.headers.get("Sec-Fetch-Site", "none") not in ("same-origin", "none"):
                return self.reply(403, "text/plain", "forbidden")
            url = urlsplit(self.path)
            if url.path == "/btc":
                rng = parse_qs(url.query).get("range", ["1h"])[0]
                if rng not in BTC_RANGES:
                    return self.reply(400, "text/plain", "unknown range")
                window, now = parse_qs(url.query).get("window", [""])[0], time.time()
                if window and not (re.fullmatch(r"\d{10}", window) and int(window) % 300 == 0
                                   and int(window) <= now):
                    return self.reply(400, "text/plain", "bad window")
                try:
                    body = json.dumps(btc_window(int(window), now) if window
                                      else btc_history(rng, now))
                except Exception as e:  # noqa: BLE001 - network or bad answer
                    return self.reply(503, "text/plain", str(e))
                return self.reply(200, "application/json", body)
            if url.path == "/api":
                try:
                    runs = list_runs(settings.db_path)
                    name = parse_qs(url.query).get("run", [""])[0]
                    # only names from the listing are ever opened
                    run = next((r for r in runs if r["name"] == name and not r["current"]), None)
                    cfg, log = settings, log_path
                    if run:
                        old = Path(settings.db_path).resolve().with_name(run["name"])
                        cfg = settings.model_copy(update={"db_path": str(old)})
                        log = str(old.with_suffix(".log"))
                    data = snapshot(cfg, log, time.time())
                    body = json.dumps({**data, "runs": runs, "archived": run is not None})
                except sqlite3.Error as e:
                    return self.reply(503, "text/plain", str(e))
                return self.reply(200, "application/json", body)
            self.reply(404, "text/plain", "not found")

        def reply(self, code: int, ctype: str, body: str) -> None:
            data = body.encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args) -> None:
            pass
    return Handler


if __name__ == "__main__":
    cfg = load_settings()
    log_file = sys.argv[1] if len(sys.argv) > 1 else "polybot.log"
    threading.Thread(target=watch, args=(cfg.db_path, log_file), daemon=True).start()
    print(f"Dashboard: http://127.0.0.1:{PORT}  (db: {cfg.db_path}, log: {log_file})", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), make_handler(cfg, log_file)).serve_forever()
