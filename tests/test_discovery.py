"""Market discovery: right market or no market, never a wrong one."""
from __future__ import annotations

import logging
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bot
import feeds
from config import Settings

START = 1_798_318_500
SLUG = f"btc-updown-5m-{START}"


def clob_market(**over) -> dict:
    return {"market_slug": SLUG, "condition_id": "0xabc", "closed": False,
            "accepting_orders": True, "minimum_order_size": 5,
            "minimum_tick_size": 0.01, "taker_base_fee": 1000,
            "tokens": [{"token_id": "d", "outcome": "Down"},
                       {"token_id": "u", "outcome": "Up"}], **over}


@pytest.fixture
def api(monkeypatch):
    """Fake HTTP layer; `calls` records every URL requested."""
    state = SimpleNamespace(listed=[{"conditionId": "0xabc"}],
                            market=clob_market(), calls=[],
                            info={"tbf": 1000, "fd": {"r": 0.05, "e": 1, "to": True}})

    def fake(url):
        state.calls.append(url)
        if url.startswith(feeds.GAMMA_HOST):
            return state.listed
        # copy: the real API returns a fresh object each time
        return dict(state.info if "/clob-markets/" in url else state.market)

    monkeypatch.setattr(feeds, "_get_json", fake)
    monkeypatch.setattr(bot, "_last_discovery_issue", "")
    bot._market_cache.clear()
    yield state
    bot._market_cache.clear()


def discover():
    engine = SimpleNamespace(clock=SimpleNamespace(now=lambda: START + 10.0))
    return bot.discover_current_market(Settings(), engine)


def test_resolves_requested_market_by_outcome_name(api):
    m = discover()
    assert (m.slug, m.yes_token, m.no_token) == (SLUG, "u", "d")
    assert (m.min_order_size, m.window_start) == (5, START)
    assert api.calls[1].endswith("/markets/0xabc")


def test_resolved_once_per_window(api):
    assert discover() is discover()
    assert len(api.calls) == 3


@pytest.mark.parametrize("over", [
    {"market_slug": "some-2021-market"},
    {"accepting_orders": False},
    {"closed": True},
    {"tokens": [{"token_id": "a", "outcome": "Foo"},
                {"token_id": "b", "outcome": "Bar"}]},
])
def test_unusable_market_rejected_and_logged_once(api, caplog, over):
    api.market = clob_market(**over)
    with caplog.at_level(logging.WARNING, logger="bot"):
        assert discover() is None
        assert discover() is None
    assert len(caplog.records) == 1


def test_fee_rate_comes_from_fee_curve_not_legacy_flag(api):
    assert discover().fee_rate_bps == 500


def test_fee_free_market(api):
    api.info = {"tbf": 0}
    assert discover().fee_rate_bps == 0


@pytest.mark.parametrize("info", [
    {"tbf": 1000}, {}, {"tbf": 1000, "fd": {"r": 0.05, "e": 2}},
    {"tbf": 1000, "fd": {"r": None, "e": 1}},
])
def test_unknown_fee_means_no_market(api, info):
    api.info = info
    assert discover() is None


def test_unlisted_market_returns_none(api):
    api.listed = []
    assert discover() is None


def test_requests_carry_user_agent(monkeypatch):
    seen = []

    class Resp:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return b"{}"

    monkeypatch.setattr(feeds.urllib.request, "urlopen",
                        lambda req, timeout: seen.append(req) or Resp())
    feeds._get_json("https://example.invalid/x")
    assert seen[0].get_header("User-agent") == feeds.USER_AGENT


@pytest.mark.parametrize("prices,expected", [
    ('["1", "0"]', True), ('["0", "1"]', False), ('["0.5", "0.5"]', None),
])
def test_official_resolution(monkeypatch, prices, expected):
    market = {"slug": SLUG, "outcomes": '["Up", "Down"]', "outcomePrices": prices}
    monkeypatch.setattr(feeds, "_get_json", lambda url: [market])
    assert feeds.fetch_resolution(SLUG) is expected


def test_resolution_pending_or_wrong_market(monkeypatch):
    monkeypatch.setattr(feeds, "_get_json", lambda url: [])
    assert feeds.fetch_resolution(SLUG) is None
    monkeypatch.setattr(feeds, "_get_json", lambda url: [{"slug": "other"}])
    with pytest.raises(feeds.FeedError):
        feeds.fetch_resolution(SLUG)
