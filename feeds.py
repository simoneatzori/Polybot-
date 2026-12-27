"""Market data feeds.

Design rules learned the hard way:
- Prices come from the CLOB order book, NEVER from the Gamma API
  (Gamma returns a 0.5 default on these markets — known PolyBot bug).
- Every feed exposes `is_stale()`; the engine refuses to trade on stale data.
- Reconnection with exponential backoff; a feed that can't recover raises,
  it does not return the last known price forever.
"""
from __future__ import annotations

import json
import logging
import time
import urllib.request

from models import BookTop

log = logging.getLogger("feeds")

STALE_AFTER_S = 5.0
GAMMA_HOST = "https://gamma-api.polymarket.com"
USER_AGENT = "polybot/1.0"      # the CLOB answers 403 to urllib's default agent


class FeedError(Exception):
    pass


def _get_json(url: str):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=3) as r:
        return json.loads(r.read())


class BinanceSpotFeed:
    """REST polling fallback. For production latency, replace `poll` with the
    websocket stream (wss://stream.binance.com:9443/ws/btcusdt@trade) — same
    interface, the engine does not change."""

    URL = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"

    def __init__(self) -> None:
        self.last_price: float | None = None
        self.last_ts: float = 0.0

    def poll(self) -> float:
        with urllib.request.urlopen(self.URL, timeout=3) as r:
            data = json.loads(r.read())
        self.last_price = float(data["price"])
        self.last_ts = time.time()
        return self.last_price

    def is_stale(self) -> bool:
        return self.last_price is None or (time.time() - self.last_ts) > STALE_AFTER_S


class ClobBookFeed:
    """Top-of-book via CLOB REST. Production: subscribe to the CLOB websocket
    market channel; keep this as the recovery path."""

    def __init__(self, clob_host: str) -> None:
        self.host = clob_host.rstrip("/")
        self._last: dict[str, tuple[BookTop, float]] = {}

    def top(self, token_id: str) -> BookTop:
        url = f"{self.host}/book?token_id={token_id}"
        book = _get_json(url)
        bids = book.get("bids") or []
        asks = book.get("asks") or []
        if not bids or not asks:
            raise FeedError(f"empty book for {token_id}")
        best_bid = max(bids, key=lambda x: float(x["price"]))
        best_ask = min(asks, key=lambda x: float(x["price"]))
        top = BookTop(
            token_id=token_id,
            bid=float(best_bid["price"]), ask=float(best_ask["price"]),
            bid_size=float(best_bid["size"]), ask_size=float(best_ask["size"]),
            tick_size=float(book["tick_size"]) if book.get("tick_size") else None,
        )
        self._last[token_id] = (top, time.time())
        return top

    def is_stale(self, token_id: str) -> bool:
        entry = self._last.get(token_id)
        return entry is None or (time.time() - entry[1]) > STALE_AFTER_S


def fetch_market_window(clob_host: str, slug: str) -> dict | None:
    """Resolve slug -> CLOB market metadata (token ids, fee rate, tick size).

    The CLOB ignores `?slug=` and returns an unrelated first page, so the
    slug is resolved to a condition id via Gamma (identifiers only, never
    prices) and the metadata is read from the CLOB by condition id.
    Returns None when the market isn't listed; raises if the CLOB answers
    with a different market than the one requested."""
    listed = _get_json(f"{GAMMA_HOST}/markets?slug={slug}")
    if not listed:
        return None
    condition_id = listed[0]["conditionId"]
    market = _get_json(f"{clob_host.rstrip('/')}/markets/{condition_id}")
    if market.get("market_slug") != slug:
        raise FeedError(f"asked for {slug}, got {market.get('market_slug')}")
    info = _get_json(f"{clob_host.rstrip('/')}/clob-markets/{condition_id}")
    market["fee_rate_bps"] = _fee_rate_bps(info)
    return market


def _fee_rate_bps(info: dict) -> int:
    """`fd` holds the fee curve and is present only when fees apply. The
    legacy base fee (`tbf`, 1000 or 0) is an on/off flag, not a rate."""
    fd = info.get("fd")
    if not fd:
        if info.get("tbf") != 0:
            raise FeedError("market charges fees but publishes no fee rate")
        return 0
    if fd.get("r") is None or fd.get("e") != 1:
        raise FeedError(f"unsupported fee curve: {fd}")
    return round(float(fd["r"]) * 10_000)


def fetch_resolution(slug: str) -> bool | None:
    """Official result of a finished window: True if UP won, False if DOWN,
    None while Polymarket hasn't resolved it (usually ~30s after the close)."""
    found = _get_json(f"{GAMMA_HOST}/markets?slug={slug}&closed=true")
    if not found:
        return None
    m = found[0]
    if m.get("slug") != slug:
        raise FeedError(f"asked for {slug}, got {m.get('slug')}")
    prices = dict(zip(json.loads(m["outcomes"]), map(float, json.loads(m["outcomePrices"]))))
    return {(1.0, 0.0): True, (0.0, 1.0): False}.get((prices.get("Up"), prices.get("Down")))
