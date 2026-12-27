"""Real-time feeds: rebuilding the book from pushed messages, refusing old
prices, and keeping the strategy unchanged when the loop runs faster."""
from __future__ import annotations

import os
import sys
import time
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import bot
from config import Settings, load_settings
from engine import Engine
from feeds import FeedError
from models import BookTop, MarketWindow
from notifier import TelegramNotifier
from realtime import OutOfSync, PairBooks, RealtimeBookFeed, RealtimeSpotFeed
from store import Store


def snapshot(token="y", seq=10, epoch="a", bid="0.40", ask="0.42", **extra):
    return {"event_type": "book", "asset_id": token, "epoch": epoch, "seq": seq,
            "timestamp": str(int(time.time() * 1000)),
            "bids": [{"price": "0.01", "size": "5"}, {"price": bid, "size": "7"}],
            "asks": [{"price": "0.99", "size": "5"}, {"price": ask, "size": "9"}], **extra}


def change(price, size, side, seq=11, epoch="a", token="y", **best):
    return {"event_type": "price_change", "price_changes": [
        {"asset_id": token, "price": price, "size": size, "side": side,
         "epoch": epoch, "seq": seq, **best}]}


def books(*events) -> PairBooks:
    b = PairBooks()
    for e in events:
        b.apply(e)
    return b


def test_changes_update_the_top():
    b = books(snapshot(), change("0.41", "3", "SELL", best_bid="0.40", best_ask="0.41"))
    top = b.top("y")
    assert (top.bid, top.bid_size, top.ask, top.ask_size) == (0.40, 7, 0.41, 3)
    b.apply(change("0.41", "0", "SELL", seq=12, best_ask="0.42"))
    assert (b.top("y").ask, b.top("y").ask_size) == (0.42, 9)


def test_change_older_than_the_snapshot_is_ignored():
    b = books(snapshot(seq=10), change("0.41", "3", "SELL", seq=9, best_ask="0.41"))
    assert b.top("y").ask == 0.42


def test_snapshot_older_than_the_book_is_ignored():
    b = books(snapshot(seq=10), snapshot(seq=8, ask="0.45"))
    assert b.top("y").ask == 0.42


def test_divergence_and_exchange_restart_are_detected():
    with pytest.raises(OutOfSync):
        books(snapshot(), change("0.10", "3", "BUY", best_ask="0.41"))
    with pytest.raises(OutOfSync):
        books(snapshot(), change("0.41", "3", "SELL", epoch="b"))


def test_tick_size_change_and_empty_side():
    b = books(snapshot(tick_size="0.01"),
              {"event_type": "tick_size_change", "asset_id": "y", "new_tick_size": "0.001"})
    assert b.top("y").tick_size == 0.001
    b.apply({**snapshot(seq=11), "asks": []})
    with pytest.raises(FeedError):
        b.top("y")


def test_book_feed_returns_both_sides_and_refuses_old_data():
    feed = RealtimeBookFeed()
    feed._tokens = ("y", "n")
    feed._books = books(snapshot("y"), snapshot("n", bid="0.58", ask="0.60"))
    yes, no = feed.pair("y", "n")
    assert (yes.ask, no.ask) == (0.42, 0.60)
    feed._books.exchange_ts = time.time() - 10
    with pytest.raises(FeedError):
        feed.pair("y", "n")


def test_spot_feed_refuses_old_price():
    feed = RealtimeSpotFeed()
    feed._thread = object()                     # already running
    feed._price, feed._ts = 50_000.0, time.time()
    assert feed.poll() == 50_000.0
    feed._ts -= 10
    with pytest.raises(FeedError):
        feed.poll()


def test_settings_off_by_default():
    assert not Settings().realtime_feeds and Settings().vol_sample_s == 0
    s = load_settings({"REALTIME_FEEDS": "true", "VOL_SAMPLE_S": "1.7"})
    assert s.realtime_feeds and s.vol_sample_s == 1.7


def mk_engine(tmp_path, **kw) -> Engine:
    s = Settings(db_path=str(tmp_path / "t.sqlite3"), maker_enabled=False,
                 kill_switch_file=str(tmp_path / "KILL"), **kw)
    return Engine(s, store=Store(s.db_path), notifier=TelegramNotifier("", ""))


def test_reader_matches_the_setting(tmp_path):
    eng = mk_engine(tmp_path)
    before = eng.spot_feed
    bot.build_reader(eng.s, eng)
    assert eng.spot_feed is before
    bot.build_reader(eng.s.model_copy(update={"realtime_feeds": True}), eng)
    assert isinstance(eng.spot_feed, RealtimeSpotFeed)


@pytest.mark.parametrize("sample_s, expected", [(0, 11), (1.0, 2)])
def test_vol_sampling_does_not_follow_a_faster_loop(tmp_path, sample_s, expected):
    eng = mk_engine(tmp_path, vol_sample_s=sample_s)
    start = int(time.time()) // 300 * 300
    m = MarketWindow("m", "c", "y", "n", start, start + 300, 500, 0.01, 1)
    y, n = BookTop("y", 0.50, 0.51, 9, 9), BookTop("n", 0.49, 0.50, 9, 9)
    for i in range(11):
        with patch.object(eng.clock, "now", return_value=start + 10 + i / 10 + 1e-3):
            eng.tick(m, y, n, 50_000.0)
    assert eng.vol.n == expected


def test_repeated_log_lines_are_limited(tmp_path):
    eng = mk_engine(tmp_path)
    assert eng._may_log("a") and not eng._may_log("a") and eng._may_log("b")
