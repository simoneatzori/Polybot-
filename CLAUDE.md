# CLAUDE.md

Guidance for AI assistants (Claude Code / Hermes) working in this repository.

## What this is

**PolyBot** is a deterministic trading engine for Polymarket BTC 5-minute
up/down markets. Its defining constraint is **capital preservation first**: the
architecture is built so that no single UTC day can lose more than
`MAX_DAILY_LOSS_PCT` of the bankroll (default **1%**), counting the worst case
of open positions and surviving process restarts.

**There is no LLM in the execution path — keep it that way.** LLM calls at
trade time add latency and nondeterminism, which is exit liquidity for faster
bots. An AI assistant's role here is entirely *offline*: build, audit, and tune
this code, and act as the nightly read-only analyst described in
`ANALYST_PROMPT.md`. Never add a model call, network round-trip, or other
nondeterminism to `engine.tick()` or anything it calls.

## Golden rules (do not violate without an explicit human instruction)

1. **DRY_RUN is the default and going live is deliberately hard.** Live mode
   requires *both* `DRY_RUN=false` *and*
   `LIVE_TRADING_ACK=I_UNDERSTAND_THE_RISKS`; either alone refuses to start
   (`config.py:assert_live_allowed`). Do not weaken this gate.
2. **Never weaken the capital-protection limits.** `MAX_DAILY_LOSS_PCT` is
   hard-capped at `0.05` in code and defaults to `0.01`; full Kelly is
   forbidden (`kelly_multiplier` must be in `(0, 0.5]`). These validators in
   `config.py` are product requirements, not tunables. The same list is
   protected in `ANALYST_PROMPT.md`.
3. **The risk gate is the only door to the executor.** Every order carries a
   worst-case loss to `RiskGate.check_order` before it can reach the exchange.
   Do not add an execution path that bypasses it.
4. **Deny by default; halts need a human reset.** A tripped circuit breaker
   halts the engine and persists the halt to SQLite. Only `python bot.py reset`
   (with a typed confirmation) clears it. Restarting the process must never
   clear a halt or reset a limit.
5. **Pairs are pairs.** Both legs of an arb/maker pair are always sized to the
   same share count. A filled first leg with a failed second leg is an
   `unhedged` position that **halts** the engine and alerts. Do not add retry
   logic for a naked binary near settlement.
6. **No secrets in code, logs, chat, or the store.** `PRIVATE_KEY` /
   `TELEGRAM_BOT_TOKEN` are `repr=False` in `Settings`; the notifier redacts
   hex keys and bot tokens. Never print, commit, or send a private key. The
   analyst role is strictly read-only and must not touch a wallet.
7. **Prices come from the CLOB order book, never the Gamma API** (Gamma returns
   a 0.5 default on these markets — a known bug documented in `feeds.py`).

## Layout

Flat module layout at the repo root; tests in `tests/`. There is no `src/`
package and no `__init__.py` — tests add the repo root to `sys.path`.

| Module | Responsibility |
|---|---|
| `bot.py` | CLI entrypoint: `run` / `status` / `reset` / `approve`. Main loop + live market discovery. |
| `config.py` | Pydantic v2 `Settings`; `load_settings()` maps env vars; safety validators; `is_live` / `assert_live_allowed`. |
| `models.py` | Domain types: `Side`, `Outcome`, `BookTop`, `MarketWindow`, `Signal`, `Order`, `Fill`, `deterministic_client_id`. |
| `timeutil.py` | Server-synced `Clock`, 5-min window alignment, entry-zone rule. |
| `fees.py` | CLOB fee model `rate * min(p, 1-p)`; net-edge math; `round_to_tick` (rounds **down** for buys). |
| `strategy.py` | `PairCostArb` (bounded downside — go live first), `BrownianDirectional` (DRY_RUN data collection only), `EwmaVol`. Fee gate enforced here. |
| `maker.py` | `MakerPairQuoter`: passive two-sided quotes with a QUOTED→PARTIAL→HOLD state machine (reprice → taker-hedge → hold-with-alert). |
| `sizing.py` | Quarter-Kelly with probability shrinkage; min/max/bankroll-fraction caps; `shares_for_notional` floors (never rounds up). |
| `risk_gate.py` | The 1%/day worst-case budget + circuit breakers. Synchronous, dependency-free, deny-by-default. |
| `engine.py` | Tick orchestration, pair execution, settlement loop, risk-state persist/restore. |
| `executor.py` | `DryRunExecutor` (pessimistic sim, default) and `LiveClobExecutor` (FOK taker / GTC maker over `py-clob-client`). |
| `feeds.py` | `BinanceSpotFeed`, `ClobBookFeed`, `fetch_market_window`. All expose staleness. |
| `store.py` | SQLite (WAL): orders/fills/settlements/windows/kv. Single source of truth for restart recovery. |
| `reconciler.py` | Startup + periodic local-vs-exchange check; mismatch → halt. `exchange_open_positions` is a **live launch blocker** (`NotImplementedError`). |
| `calibration.py` | Rolling Brier / log loss / hit rate over the last 500 predictions. |
| `notifier.py` | Telegram *alerts only* (control belongs to a separate supervisor bot), with secret redaction. |
| `ANALYST_PROMPT.md` | The offline nightly-analyst prompt and its hard rules. |

## The tick path (engine.py)

One deterministic sequence per tick, in order:

```
clock → vol + window open/close tracking → (halt check) → book sanity →
maker quoter tick → entry-zone check → PairCostArb → [fee gate inside strategy] →
sizing (capped by remaining daily budget) → RISK GATE → execute → persist
directional (DRY_RUN only) runs after the pair path, same gate → execute → persist
settle_expired() runs every loop iteration in bot.py
```

Key details a change must respect:
- **Vol and window tracking run every tick**, even outside the entry zone and
  even when the market isn't tradeable — settlement and the next window's
  signal depend on them. `bot.py`'s loop calls `_track_window` directly when no
  market is discovered so settlement never starves.
- **The maker quoter runs every tick too**, including outside the entry zone,
  where its job is tearing quotes *down*, not putting them up.
- **`settle_expired()`** resolves filled orders against recorded window
  open/close spot prices. Boundary rule: `close > open` (strictly) = UP wins;
  flat close counts as DOWN. Verify this against the live market's resolution
  source before trusting live accounting.
- Losing legs of a *completed* pair must never count toward the loss streak
  (`counts_streak=False`); a held `unhedged` leg is a real loss and does count.

## Risk-gate model (risk_gate.py)

Two layers, both must stay intact:
1. **Worst-case daily budget (preventive):** `realized_loss + open_risk +
   new_order_worst_case ≤ min(MAX_DAILY_LOSS, bankroll * MAX_DAILY_LOSS_PCT)`.
   Directional and pair sizes are trimmed to the *remaining* budget.
2. **Circuit breakers (reactive, any one halts):** kill-switch file, daily loss
   limit, consecutive losses, drawdown from equity high-water mark, open
   exposure. `daily_profit_lock_pct` denies (does not halt) when set.

`open_risk` is reserved *before* exposure exists for resting maker quotes
(`reserve_risk`/`release_risk`) and re-shaped when a pair completes or a naked
leg is held. Risk-gate state (`daily_pnl`, `consecutive_losses`,
`open_exposure`, `open_risk`, `high_water_mark`, halt) is rebuilt from SQLite in
`Engine._restore_state()` at startup — the calendar rolls `daily_pnl` but never
resets the streak or a halt.

## Conventions

- **Python 3.11+**, `from __future__ import annotations` at the top of every
  module. Standard library only in the core path (`urllib`, `sqlite3`, `math`);
  `pydantic>=2` for config, `pytest` for tests. `py-clob-client` / `web3` are
  live-only and imported lazily so the engine and tests run without them.
- **Dataclasses** for domain models and the risk gate; **Pydantic** only for
  `Settings`.
- **Idempotent orders:** `deterministic_client_id(...)` derives a stable id from
  `(market, window, outcome, side, strategy[, seq])`; `store.record_order`
  returns `False` on a duplicate so retries never double-fire.
- **Money math rounds conservatively:** buys round *down* to tick
  (`round_to_tick`), shares floor (`shares_for_notional`) — never exceed the
  approved notional or displayed liquidity.
- **Exceptions in the loop are caught and logged, not fatal**; a notification
  failure must never kill the engine. But a reconciliation mismatch or an
  unhedged leg *should* halt.
- Comments explain *why* (usually a specific failure mode), matching the
  existing terse, dense style. Match it; don't add narration.

## Commands

```bash
pip install -r requirements.txt   # pydantic + pytest (core only)
python -m pytest tests/ -q        # full suite — all must pass before any change lands
python bot.py run                 # start the engine (DRY_RUN by default)
python bot.py status              # PnL, daily budget left, loss streak, halt state
python bot.py reset               # human-confirmed clear of a persisted halt
python bot.py approve             # one-time USDC/CTF allowance approvals (LIVE only)
touch KILL_SWITCH                 # emergency stop; next gate check halts the engine
```

There is no linter/formatter/type-checker configured; the only automated check
is the pytest suite (61 tests). Run it after every change.

## Tests (tests/)

- `test_core.py` — unit tests: window boundaries, fee gate, Kelly caps, breaker
  trips, idempotency, pessimistic fills, calibration, live-mode safety gate.
- `test_engine.py` — full tick path integration (strategy → gate → fill →
  settle → breaker).
- `test_risk_protection.py` — the capital-protection invariants: 1%/day budget,
  pair-leg integrity, settlement loop, drawdown/profit-lock, restart
  persistence.
- `test_maker.py` — the maker quoter state machine and one-sided-fill handling.

Each test maps to a concrete failure mode. When you change behavior, add or
update the test that pins the invariant — especially anything touching the risk
gate, sizing, settlement, or the pair/maker leg logic. Tests run offline with a
disabled notifier and a temp SQLite path; no network.

## Going live (only when a human explicitly asks)

Live trading is out of scope for routine assistant work. If asked, follow
`README.md` "Going live": dedicated wallet, audit and pin `py-clob-client`,
implement `Reconciler.exchange_open_positions` (a P1 blocker), run
`python bot.py approve` once, set both live flags, verify the market's tie rule.
`BrownianDirectional` stays in DRY_RUN data-collection mode until calibration
proves it (Brier < 0.25; see `ANALYST_PROMPT.md` thresholds).

## Compliance note

Polymarket geo-blocks several jurisdictions (Italy included). That operational
risk is the operator's and is not something code changes can mitigate.

## Git workflow

Active development branch for this work: `claude/claude-md-documentation-kcqmqt`.
Commit with clear messages and push with `git push -u origin <branch>`. Do not
open a pull request unless explicitly asked. Never commit `.env`, `*.sqlite3`,
or a `KILL_SWITCH` file (all covered by `.gitignore`).
