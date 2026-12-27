"""Dashboard numbers must match the store, and it must never write to it."""
from __future__ import annotations

import sqlite3
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import dashboard
from config import Settings
from dashboard import collapse, connect, list_runs, snapshot
from store import Store


def add(store, cid, window, outcome, price, strategy="pair_cost_arb", fee=0.01):
    store.record_order(client_id=cid, market_slug="m", window_start=window,
                       outcome=outcome, side="BUY", price=price, size=5,
                       strategy=strategy, dry_run=True)
    store.record_fill(cid, price, 5, fee)


def test_snapshot_groups_pairs_and_matches_store(tmp_path):
    s = Settings(db_path=str(tmp_path / "t.sqlite3"), bankroll=500, max_bet=5)
    store = Store(s.db_path)
    add(store, "a", 300, "YES", 0.40)
    add(store, "b", 300, "NO", 0.50)
    store.record_settlement("a", True, 2.99)
    store.record_settlement("b", False, -2.51)
    add(store, "c", 600, "YES", 0.40)            # complete, unsettled pair
    add(store, "d", 600, "NO", 0.55)
    add(store, "e", 900, "YES", 0.30)            # single leg: nothing locked
    settled_at = store.conn.execute("SELECT MAX(ts) FROM settlements").fetchone()[0]

    d = snapshot(s, str(tmp_path / "missing.log"), settled_at)
    assert (d["closed"], d["wins"], d["open"]) == (1, 1, 2)
    assert d["total"] == pytest.approx(store.total_pnl()) == pytest.approx(0.48)
    assert d["today"] == pytest.approx(0.48)
    assert d["locked"] == pytest.approx(0.23)
    assert d["fees"] == pytest.approx(0.05)
    assert d["budget"] == pytest.approx(5.0)
    assert [t["winner"] for t in d["trades"]] == [None, None, "YES"]
    store.close()


def test_connection_is_read_only(tmp_path):
    path = str(tmp_path / "t.sqlite3")
    Store(path).close()
    conn = connect(path)
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("DELETE FROM orders")
    conn.close()


def test_repeated_log_lines_collapse():
    def line(sec, msg):
        return f"2026-12-26 22:04:{sec:02d},000 {msg}"
    out = collapse([line(1, "INFO a"), line(2, "WARNING empty " + "1" * 60),
                    line(3, "WARNING empty " + "2" * 60), line(4, "INFO a")])
    assert len(out) == 3
    assert out[1] == line(3, "WARNING empty 222222…  (×2)")


def test_trades_settled_together_make_one_chart_point(tmp_path):
    s = Settings(db_path=str(tmp_path / "t.sqlite3"))
    store = Store(s.db_path)
    for cid, strategy, pnl in (("a", "pair_cost_arb", 0.05), ("b", "brownian_dir", -0.02)):
        add(store, cid, 300, "YES", 0.4, strategy)
        store.record_settlement(cid, True, pnl)
    store.conn.execute("UPDATE settlements SET ts=700")
    store.conn.commit()
    curve = snapshot(s, "missing.log", 800)["curve"]
    assert len(curve) == 1
    assert curve[0]["pnl"] == pytest.approx(0.03) == pytest.approx(curve[0]["delta"])
    store.close()


def test_earlier_runs_are_listed_after_the_current_one(tmp_path):
    for name in ("old.sqlite3", "empty.sqlite3", "now.sqlite3"):
        store = Store(str(tmp_path / name))
        if name == "old.sqlite3":
            add(store, "a", 300, "YES", 0.4)
            store.record_settlement("a", True, 2.99)
        store.close()
    (tmp_path / "broken.sqlite3").write_text("not a database, just text")
    runs = list_runs(str(tmp_path / "now.sqlite3"))
    assert [(r["name"], r["current"]) for r in runs] == [("now.sqlite3", True), ("old.sqlite3", False)]
    assert runs[1]["total"] == pytest.approx(2.99)


def test_btc_history_marks_the_window_open_and_caches(monkeypatch):
    calls = []

    def fake(url):
        calls.append(url)
        return [[(1200 + 60 * i) * 1000, str(100 + i), "0", "0", str(101 + i)] for i in range(7)]
    monkeypatch.setattr(dashboard, "_get_json", fake)
    monkeypatch.setattr(dashboard, "btc_cache", {})
    d = dashboard.btc_history("1h", 1570.0)          # window 1500-1800, last candle open
    assert d["open"] == 105.0
    assert d["price"] == 107.0
    assert d["points"][0] == [1200, 100.0]
    assert d["points"][-1] == [1570.0, 107.0]        # never drawn in the future
    dashboard.btc_history("1h", 1571.0)
    assert len(calls) == 1


def test_btc_window_is_cached_for_good_only_once_finished(monkeypatch):
    calls = []

    def fake(url):
        calls.append(url)
        return [[(1500 + i) * 1000, str(100 + i), "0", "0", str(101 + i)] for i in range(3)]
    monkeypatch.setattr(dashboard, "_get_json", fake)
    monkeypatch.setattr(dashboard, "btc_cache", {})
    d = dashboard.btc_window(1500, 1503.0)
    assert (d["open"], d["price"]) == (100.0, 103.0)
    assert d["points"][0] == [1500, 100.0] and d["points"][-1] == [1503.0, 103.0]
    dashboard.btc_window(1500, 1900.0)               # was still running: ask again
    dashboard.btc_window(1500, 9999.0)               # finished: never again
    assert len(calls) == 2


def test_btc_cache_stays_bounded(monkeypatch):
    monkeypatch.setattr(dashboard, "_get_json", lambda url: [[0, "1", "1", "1", "1"]])
    monkeypatch.setattr(dashboard, "btc_cache", {})
    for i in range(200):
        dashboard.btc_window(300 * i, 1e6)
    assert len(dashboard.btc_cache) <= 64


def test_requests_from_other_sites_are_refused(monkeypatch):
    calls = []
    monkeypatch.setattr(dashboard, "btc_history", lambda rng, now: calls.append(rng) or {})
    handler = dashboard.make_handler(Settings(), "missing.log")

    def get(site):
        h = handler.__new__(handler)
        h.path = "/btc?range=1h"
        h.headers = {"Host": f"127.0.0.1:{dashboard.PORT}", "Sec-Fetch-Site": site}
        codes = []
        h.reply = lambda code, ctype, body: codes.append(code)
        h.do_GET()
        return codes
    assert get("cross-site") == [403] and get("same-site") == [403] and calls == []
    assert get("same-origin") == [200] and calls == ["1h"]


def test_a_run_is_alive_while_its_log_is_fresh():
    now = 1_800_000_000.0

    def line(age):
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now - age)) + ",000 INFO x"
    assert dashboard.is_alive([line(900), line(100), "a traceback line"], now)
    assert not dashboard.is_alive([line(900)], now)
    assert not dashboard.is_alive([], now)
