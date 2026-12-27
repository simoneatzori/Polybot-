"""Integration test: full tick path — strategy -> fee gate -> sizing ->
risk gate -> idempotent persistence -> dry-run fill -> settlement -> breaker.
"""
from __future__ import annotations

import os
import sys
import time
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Settings
from engine import Engine
from executor import DryRunExecutor
from models import BookTop, MarketWindow
from notifier import TelegramNotifier
from store import Store


def mk_engine(tmp_path) -> Engine:
    s = Settings(db_path=str(tmp_path / "t.sqlite3"),
                 kill_switch_file=str(tmp_path / "KILL"),
                 bankroll=100, min_bet=1, max_bet=2,
                 max_daily_loss=5, max_daily_loss_pct=0.05,
                 max_consecutive_losses=3, max_open_exposure=10,
                 maker_enabled=False)   # maker paths tested in test_maker.py
    return Engine(s, store=Store(s.db_path),
                  notifier=TelegramNotifier("", ""))   # disabled notifier


def mk_market(window_start: int) -> MarketWindow:
    return MarketWindow("btc-test", "cid", "ytok", "ntok",
                        window_start, window_start + 300,
                        fee_rate_bps=500, tick_size=0.01, min_order_size=1)


def aligned_now() -> float:
    """A timestamp 100s into the current 5-min window (inside entry zone)."""
    now = time.time()
    return now - (now % 300) + 100


def test_full_arb_tick_and_idempotency(tmp_path):
    eng = mk_engine(tmp_path)
    t = aligned_now()
    market = mk_market(int(t - (t % 300)))
    yes = BookTop("ytok", 0.44, 0.45, 100, 100)
    no = BookTop("ntok", 0.44, 0.45, 100, 100)

    with patch.object(eng.clock, "now", return_value=t):
        results = eng.tick(market, yes, no)
        assert len(results) == 2 and all(r.accepted for r in results)
        assert eng.gate.open_exposure > 0
        # same window, same books -> duplicate orders suppressed, no double-fire
        results2 = eng.tick(market, yes, no)
        assert results2 == []

    assert eng.store.stats()["orders"] == 2


def test_no_entry_near_settlement(tmp_path):
    eng = mk_engine(tmp_path)
    now = time.time()
    t = now - (now % 300) + 290          # 10s to close
    market = mk_market(int(t - (t % 300)))
    yes = BookTop("ytok", 0.40, 0.41, 100, 100)
    no = BookTop("ntok", 0.40, 0.41, 100, 100)
    with patch.object(eng.clock, "now", return_value=t):
        assert eng.tick(market, yes, no) == []


def test_thin_edge_rejected_by_fee_gate(tmp_path):
    eng = mk_engine(tmp_path)
    t = aligned_now()
    market = mk_market(int(t - (t % 300)))
    yes = BookTop("ytok", 0.48, 0.49, 100, 100)   # gross 2c, net < 1c
    no = BookTop("ntok", 0.48, 0.49, 100, 100)
    with patch.object(eng.clock, "now", return_value=t):
        assert eng.tick(market, yes, no) == []
    assert eng.store.stats()["orders"] == 0


def test_pair_locks_min_edge_after_the_fees_actually_charged(tmp_path):
    """Gate and fill must use the same (market) rate, whatever the config says."""
    eng = mk_engine(tmp_path)
    eng.arb.fee_rate_bps = 0
    t = aligned_now()
    market = mk_market(int(t - (t % 300)))
    with patch.object(eng.clock, "now", return_value=t):
        # net 0.5c after the real fee: below the 1c minimum
        assert eng.tick(market, BookTop("ytok", 0.47, 0.48, 100, 100),
                        BookTop("ntok", 0.48, 0.49, 100, 100)) == []
        a, b = eng.tick(market, BookTop("ytok", 0.16, 0.17, 100, 100),
                        BookTop("ntok", 0.79, 0.80, 100, 100))
    cost = sum(r.fill.price * r.fill.size + r.fill.fee_paid for r in (a, b))
    assert a.fill.size - cost >= eng.s.min_edge * a.fill.size


def test_settlement_breaker_halts_engine(tmp_path):
    eng = mk_engine(tmp_path)
    t = aligned_now()
    market = mk_market(int(t - (t % 300)))
    yes = BookTop("ytok", 0.44, 0.45, 100, 100)
    no = BookTop("ntok", 0.44, 0.45, 100, 100)
    with patch.object(eng.clock, "now", return_value=t):
        results = eng.tick(market, yes, no)
    assert results
    # settle everything as a big loss -> daily loss breaker
    rows = eng.store.open_orders()
    for row in rows:
        eng.settle(row["client_id"], won=False,
                   notional=row["price"] * row["size"],
                   payout=0.0, fee_paid=0.01, predicted_prob=0.6)
    # force a loss bigger than the 5.0 limit
    eng.gate.daily_pnl = -6.0
    d = eng.gate.check_order(1.0)
    assert not d.allowed and eng.gate.halted
    assert eng.calibration.n == len(rows)


def test_pair_uses_the_tick_size_of_the_current_book(tmp_path):
    """The tick shrinks from 0.01 to 0.001 inside a window: 0.779 must not be
    rounded to 0.77, which rejected the second leg and left the first naked."""
    eng = mk_engine(tmp_path)
    t = aligned_now()
    market = mk_market(int(t - (t % 300)))                 # discovered at 0.01
    with patch.object(eng.clock, "now", return_value=t):
        results = eng.tick(market, BookTop("ytok", 0.18, 0.19, 100, 100, 0.001),
                           BookTop("ntok", 0.77, 0.779, 100, 100, 0.001))
    assert [r.fill.price for r in results] == [0.19, 0.779]
    assert not eng.gate.halted


def test_pair_not_started_when_a_leg_is_off_the_tick_grid(tmp_path):
    eng = mk_engine(tmp_path)
    t = aligned_now()
    market = mk_market(int(t - (t % 300)))
    with patch.object(eng.clock, "now", return_value=t):
        assert eng.tick(market, BookTop("ytok", 0.18, 0.19, 100, 100),
                        BookTop("ntok", 0.77, 0.779, 100, 100)) == []
    assert eng.store.stats()["orders"] == 0
    assert not eng.gate.halted


# ------------------------------------------------ simulated latency (DRY_RUN)
def late_engine(tmp_path, books, **kw) -> Engine:
    """Orders meet `books` (token -> book, or an exception), not what was seen."""
    s = mk_engine(tmp_path).s.model_copy(update={"sim_latency_s": 0.001, **kw})

    def source(token):
        if isinstance(books[token], Exception):
            raise books[token]
        return books[token]
    return Engine(s, store=Store(s.db_path), executor=DryRunExecutor(s, source),
                  notifier=TelegramNotifier("", ""), resolver=lambda slug: False)


SEEN = (BookTop("ytok", 0.44, 0.45, 100, 100), BookTop("ntok", 0.44, 0.45, 100, 100))


def test_latency_fills_at_the_price_found_on_arrival(tmp_path):
    eng = late_engine(tmp_path, {"ytok": BookTop("ytok", 0.42, 0.43, 100, 100), "ntok": SEEN[1]})
    t = aligned_now()
    with patch.object(eng.clock, "now", return_value=t):
        results = eng.tick(mk_market(int(t - t % 300)), *SEEN)
    assert [r.fill.price for r in results] == [0.43, 0.45]


@pytest.mark.parametrize("late", [
    BookTop("ytok", 0.45, 0.46, 100, 100),       # price ran away
    BookTop("ytok", 0.44, 0.45, 100, 1.0),       # someone took most of it: FOK
    RuntimeError("empty book")])
def test_latency_missed_first_leg_risks_nothing(tmp_path, late):
    eng = late_engine(tmp_path, {"ytok": late, "ntok": SEEN[1]})
    t = aligned_now()
    with patch.object(eng.clock, "now", return_value=t):
        assert eng.tick(mk_market(int(t - t % 300)), *SEEN) == []
    assert eng.gate.open_risk == 0 and not eng.gate.halted


@pytest.mark.parametrize("halt", [True, False])
def test_latency_missed_second_leg_is_held_and_settled(tmp_path, halt):
    eng = late_engine(tmp_path, {"ytok": SEEN[0], "ntok": BookTop("ntok", 0.5, 0.51, 100, 100)},
                      halt_on_unhedged=halt)
    t = aligned_now()
    start = int(t - t % 300)
    with patch.object(eng.clock, "now", return_value=t):
        assert len(eng.tick(mk_market(start), *SEEN)) == 1
    assert eng.gate.halted is halt
    assert eng.gate.open_risk > 0
    assert eng.settle_expired(now=start + 400) == 1            # DOWN: the UP leg loses
    assert eng.store.total_pnl() < 0
    assert eng.gate.open_risk == pytest.approx(0)


def test_unhedged_halt_cannot_be_disabled_live():
    with pytest.raises(ValueError, match="DRY_RUN only"):
        Settings(dry_run=False, halt_on_unhedged=False)
