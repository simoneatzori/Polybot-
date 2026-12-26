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

PORT = 8787
ALIVE_S = 360       # an idle bot only leaves a trace at each new 5-minute window
PAIRS = ("pair_cost_arb", "pair_cost_maker")
heartbeat = {"ts": 0.0}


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


def snapshot(s: Settings, log_path: str, now: float) -> dict:
    conn = connect(s.db_path)
    try:
        rows = conn.execute(
            "SELECT o.window_start, o.strategy, o.outcome, o.status, f.ts, f.price,"
            " f.size, f.fee_paid, s.pnl, s.ts AS settled_ts FROM orders o"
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
            "open": False, "unhedged": False})
        t["legs"].append({"outcome": r["outcome"], "price": r["price"], "size": r["size"]})
        t["cost"] += r["price"] * r["size"]
        t["fees"] += r["fee_paid"]
        t["unhedged"] |= r["status"] == "unhedged"
        if r["pnl"] is None:
            t["open"] = True
        else:
            t["pnl"] += r["pnl"]
            t["settled_ts"] = r["settled_ts"]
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
        "budget": min(s.max_daily_loss, s.bankroll * s.max_daily_loss_pct),
        "closed": len(closed), "wins": sum(t["pnl"] > 0 for t in closed),
        "open": len(ordered) - len(closed),
        "locked": sum(t["locked"] or 0.0 for t in ordered if t["open"]),
        "fees": sum(t["fees"] for t in ordered),
        "curve": curve, "trades": ordered[::-1][:50], "log": log[::-1],
    }


PAGE = r"""<!doctype html><html lang="it"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>PolyBot</title>
<link rel="icon" href="data:,"><style>
:root{color-scheme:light dark;--page:#f9f9f9;--card:#fff;--ink:#191919;--ink2:#666;--line:#e7e7e7;--series:#257de0}
@media(prefers-color-scheme:dark){:root{--page:#0b0b0b;--card:#191919;--ink:#efefef;--ink2:#9c9c9c;--line:#303030;--series:#338ced}}
*{box-sizing:border-box}body{margin:0;background:var(--page);color:var(--ink);font:15px/1.45 "Segoe UI",system-ui,sans-serif}
main{max-width:1080px;margin:auto;padding:24px 16px;display:grid;gap:16px}
header{display:flex;flex-wrap:wrap;gap:8px 20px;align-items:center}h1{font-size:22px;margin:0}h2{font-size:15px;margin:0 0 12px}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px;min-width:0}
.dot{display:inline-block;width:10px;height:10px;border-radius:50%;margin-right:7px;background:#fbb315}.good{background:#0aac23}.bad{background:#dc3c3d}
.muted{color:var(--ink2);font-size:13px}.right{margin-left:auto}select{font:inherit;color:var(--ink);background:var(--card);border:1px solid var(--line);border-radius:6px;padding:6px 8px;max-width:100%}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:16px}
.val{font-size:26px;font-weight:600;margin:2px 0}.scroll{overflow-x:auto}
table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}th,td{text-align:left;padding:8px 12px 8px 0;border-bottom:1px solid var(--line);white-space:nowrap}
th{color:var(--ink2);font-weight:500;font-size:13px}.n{text-align:right}
#plot{position:relative}svg{display:block;width:100%;height:240px}svg text{fill:var(--ink2);font-size:12px}
#tip{position:absolute;pointer-events:none;background:var(--card);border:1px solid var(--line);border-radius:6px;padding:6px 9px;font-size:13px;white-space:nowrap;display:none}
pre{margin:0;font:12px/1.6 Consolas,monospace;overflow-x:auto}
</style></head><body><main>
<header><h1>PolyBot</h1><span><i class="dot" id="dot"></i><b id="state">Collegamento…</b></span>
<span class="muted" id="mode"></span><span class="right muted" id="clock"></span></header>
<label class="muted">Prova: <select id="run"></select></label>
<section class="tiles">
<div class="card"><div class="muted">Risultato totale</div><div class="val" id="total">–</div><div class="muted" id="totalS"></div></div>
<div class="card"><div class="muted">Oggi (giorno UTC)</div><div class="val" id="today">–</div><div class="muted" id="todayS"></div></div>
<div class="card"><div class="muted">Operazioni chiuse</div><div class="val" id="closed">–</div><div class="muted" id="closedS"></div></div>
<div class="card"><div class="muted">In attesa di esito</div><div class="val" id="open">–</div><div class="muted" id="openS"></div></div>
</section>
<section class="card"><h2>Risultato cumulato (USDC simulati)</h2><div id="plot"><div id="chart"></div><div id="tip"></div></div></section>
<section class="card"><h2>Operazioni</h2><div class="scroll"><table><thead><tr><th>Ora<th>Finestra<th>Strategia<th>Acquisti<th class="n">Costo<th class="n">Commissioni<th>Stato<th class="n">Risultato</tr></thead><tbody id="rows"></tbody></table></div></section>
<section class="card"><h2>Attività del bot</h2><pre id="log"></pre></section>
</main><script>
const $=id=>document.getElementById(id),hm=t=>new Date(t*1000).toLocaleTimeString('it-IT',{hour:'2-digit',minute:'2-digit'}),
num=(v,d=2)=>v.toLocaleString('it-IT',{minimumFractionDigits:d,maximumFractionDigits:d}),
usd=v=>{const r=Math.abs(v)<.0005?0:v;return(r>0?'+':r<0?'−':'')+num(Math.abs(r),3)},
NAMES={pair_cost_arb:'Arbitraggio',pair_cost_maker:'Maker',brownian_dir:'Direzionale'};
let run='',runsKey='',skew=0,curveKey='',width=0,last=null;
function state(cls,text){$('dot').className='dot '+cls;$('state').textContent=text}
function draw(c){
  const w=$('chart').clientWidth,key=JSON.stringify(c);if(key===curveKey&&w===width)return;curveKey=key;width=w;$('tip').style.display='none';
  if(!c.length){$('chart').innerHTML='<p class="muted">Il grafico parte dalla prima operazione chiusa, poco dopo la fine della finestra di 5 minuti.</p>';return}
  const H=240,L=62,R=16,T=12,B=28,pts=[{ts:c[0].ts-300,pnl:0,delta:null},...c];
  let lo=Math.min(...pts.map(p=>p.pnl)),hi=Math.max(...pts.map(p=>p.pnl));const pad=Math.max((hi-lo)*.12,.01);lo-=pad;hi+=pad;
  const t0=pts[0].ts,t1=Math.max(pts.at(-1).ts,t0+1),x=t=>L+(t-t0)/(t1-t0)*(w-L-R),y=v=>T+(hi-v)/(hi-lo)*(H-T-B);
  const raw=(hi-lo)/4,mag=10**Math.floor(Math.log10(raw)),step=[1,2,5,10].map(k=>k*mag).find(k=>k>=raw);let g='';
  for(let v=Math.ceil(lo/step)*step;v<=hi;v+=step)g+=`<line x1="${L}" x2="${w-R}" y1="${y(v)}" y2="${y(v)}" stroke="var(--line)" stroke-width="${Math.abs(v)<step/2?2:1}"/><text x="${L-8}" y="${y(v)+4}" text-anchor="end">${num(Math.abs(v)<step/2?0:v,step<.01?3:2)}</text>`;
  const n=w<500?2:4;for(let i=0;i<=n;i++){const t=t0+(t1-t0)*i/n;g+=`<text x="${x(t)}" y="${H-6}" text-anchor="${i?i===n?'end':'middle':'start'}">${hm(t)}</text>`}
  let d=`M${x(t0)},${y(0)}`;for(const p of pts.slice(1))d+=`H${x(p.ts)}V${y(p.pnl)}`;const e=pts.at(-1);
  $('chart').innerHTML=`<svg role="img" aria-label="Risultato cumulato, ora ${usd(e.pnl)} USDC">${g}<path d="${d}" fill="none" stroke="var(--series)" stroke-width="2"/><line id="cross" y1="${T}" y2="${H-B}" stroke="var(--ink2)" visibility="hidden"/><circle id="mark" cx="${x(e.ts)}" cy="${y(e.pnl)}" r="4.5" fill="var(--series)" stroke="var(--card)" stroke-width="2"/></svg>`;
  const svg=$('chart').firstChild,set=p=>{$('mark').setAttribute('cx',x(p.ts));$('mark').setAttribute('cy',y(p.pnl))};
  svg.onpointermove=ev=>{const mx=ev.clientX-svg.getBoundingClientRect().left,p=pts.reduce((a,b)=>Math.abs(x(b.ts)-mx)<Math.abs(x(a.ts)-mx)?b:a);
    set(p);$('cross').setAttribute('x1',x(p.ts));$('cross').setAttribute('x2',x(p.ts));$('cross').setAttribute('visibility','visible');
    const tip=$('tip');tip.textContent=`${hm(p.ts)} · totale ${usd(p.pnl)}`+(p.delta===null?'':` · variazione ${usd(p.delta)}`);tip.style.display='block';
    tip.style.left=Math.max(0,Math.min(x(p.ts)+10,w-tip.offsetWidth))+'px';tip.style.top=T+'px'};
  svg.onpointerleave=()=>{set(e);$('cross').setAttribute('visibility','hidden');$('tip').style.display='none'};
}
const day=t=>new Date(t*1000).toLocaleDateString('it-IT',{day:'2-digit',month:'2-digit'})+' '+hm(t);
function runs(list){const key=JSON.stringify(list);if(key===runsKey||document.activeElement===$('run')&&runsKey)return;runsKey=key;
  $('run').replaceChildren(...list.map(r=>{const o=document.createElement('option');o.value=r.current?'':r.name;
    o.textContent=(r.current?'In corso':day(r.start)+' – '+hm(r.end))+' · '+usd(r.total)+' USDC · '+r.name;return o}));$('run').value=run}
$('run').onchange=e=>{run=e.target.value;e.target.blur();poll()};
function render(d){last=d;skew=d.now-Date.now()/1000;runs(d.runs);
  if(d.archived)state('','Prova conclusa');else if(d.halt)state('bad','Fermo per protezione: '+d.halt);else if(d.alive)state('good','In esecuzione');else state('','Nessun segnale recente dal bot');
  $('mode').textContent=(d.dry_run?'Simulazione':'REALE')+(d.archived?'':' · capitale '+num(d.bankroll,0)+' USDC');
  $('total').textContent=usd(d.total);$('totalS').textContent='USDC, commissioni comprese';
  $('today').textContent=usd(d.today);$('todayS').textContent='limite di perdita '+num(d.budget)+' USDC';
  $('closed').textContent=d.closed;$('closedS').textContent=d.closed?`${d.wins} in guadagno · ${d.closed-d.wins} no`:'ancora nessuna';
  $('open').textContent=d.open;$('openS').textContent=d.open?'risultato coppie complete '+usd(d.locked):'nessuna posizione aperta';
  draw(d.curve);$('rows').replaceChildren(...d.trades.map(t=>{const tr=document.createElement('tr');
    const st=t.unhedged?'⚠ Scoperta':!t.open?(t.pnl>0?'✓ Guadagno':'✕ Perdita'):t.locked!==null?'◷ Coppia completa':'◷ In attesa';
    const res=!t.open?usd(t.pnl):t.locked!==null?usd(t.locked)+' previsto':'–';
    [hm(t.ts),hm(t.window)+'–'+hm(t.window+300),NAMES[t.strategy]||t.strategy,t.legs.map(l=>`${l.outcome==='YES'?'SU':'GIÙ'} ${num(l.size)} a ${num(l.price)}`).join(' + '),num(t.cost),num(t.fees,3),st,res]
    .forEach((v,i)=>{const td=document.createElement('td');td.textContent=v;if([4,5,7].includes(i))td.className='n';tr.append(td)});return tr}));
  if(!d.trades.length)$('rows').innerHTML='<tr><td colspan="8" class="muted">Ancora nessuna operazione.</td></tr>';
  $('log').textContent=d.log.join('\n')||'Log non trovato.';
}
let timer;async function poll(){clearTimeout(timer);const asked=run;try{const r=await fetch('/api?run='+encodeURIComponent(asked));if(!r.ok)throw 0;const d=await r.json();if(asked===run)render(d)}catch{state('bad','Dashboard scollegata o database non leggibile')}clearTimeout(timer);timer=setTimeout(poll,2000)}
setInterval(()=>{const r=300-Math.floor(Date.now()/1000+skew)%300;$('clock').textContent=`Finestra attuale: chiude tra ${Math.floor(r/60)}:${String(r%60).padStart(2,'0')}`},500);
addEventListener('resize',()=>last&&draw(last.curve));poll();
</script></body></html>"""


def make_handler(settings: Settings, log_path: str):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.headers.get("Host") not in (f"127.0.0.1:{PORT}", f"localhost:{PORT}"):
                return self.reply(403, "text/plain", "forbidden")
            if self.path == "/":
                return self.reply(200, "text/html; charset=utf-8", PAGE)
            url = urlsplit(self.path)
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
