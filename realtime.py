"""Real-time feeds (REALTIME_FEEDS=true): prices are pushed over websockets
and kept in memory, so the engine reads both sides of a pair at the same
instant instead of asking for them one after the other.

Same rule as feeds.py: a feed that is not certainly fresh raises, it never
returns the last known price.
"""
from __future__ import annotations

import json
import logging
import threading
import time

from feeds import FeedError
from models import BookTop

log = logging.getLogger("realtime")

BOOK_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
SPOT_URL = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
STALE_S = 2.0               # both streams send many messages per second
FIRST_BOOK_WAIT_S = 3.0     # a new window needs a new subscription


class OutOfSync(Exception):
    """Our copy of the book differs from the exchange's: start over."""


class PairBooks:
    """The books of the two tokens, rebuilt from snapshots and changes."""

    def __init__(self) -> None:
        self._books: dict[str, dict] = {}
        self._ticks: dict[str, float] = {}      # survives a reconnection
        self.exchange_ts = 0.0

    def clear(self) -> None:
        self._books.clear()
        self.exchange_ts = 0.0

    def has(self, *tokens: str) -> bool:
        return all(t in self._books for t in tokens)

    def apply(self, event: dict) -> None:
        kind = event.get("event_type")
        if kind == "book":
            self._snapshot(event)
        elif kind == "price_change":
            self._changes(event["price_changes"])
        elif kind == "tick_size_change":
            self._ticks[event["asset_id"]] = float(event["new_tick_size"])
        else:
            return
        if event.get("timestamp"):
            self.exchange_ts = max(self.exchange_ts, float(event["timestamp"]) / 1000)

    def _snapshot(self, e: dict) -> None:
        old = self._books.get(e["asset_id"])
        if old and old["epoch"] == e.get("epoch") and _older(e, old):
            return
        self._books[e["asset_id"]] = {
            "epoch": e.get("epoch"), "seq": e.get("seq"),
            "BUY": {float(x["price"]): float(x["size"]) for x in e.get("bids") or []},
            "SELL": {float(x["price"]): float(x["size"]) for x in e.get("asks") or []},
        }
        if e.get("tick_size"):
            self._ticks[e["asset_id"]] = float(e["tick_size"])

    def _changes(self, changes: list[dict]) -> None:
        touched = {}
        for c in changes:
            book = self._books.get(c["asset_id"])
            if book is None:
                continue                    # its snapshot has not arrived yet
            if book["epoch"] != c.get("epoch"):
                raise OutOfSync("the exchange restarted its book")
            if _older(c, book):
                continue                    # already inside the snapshot
            levels, size = book[c["side"]], float(c["size"])
            if size > 0:
                levels[float(c["price"])] = size
            else:
                levels.pop(float(c["price"]), None)
            book["seq"] = c.get("seq")
            touched[c["asset_id"]] = c
        for token, c in touched.items():
            book = self._books[token]
            for key, ours in (("best_bid", max(book["BUY"], default=0.0)),
                              ("best_ask", min(book["SELL"], default=1.0))):
                if c.get(key) and abs(float(c[key]) - ours) > 1e-9:
                    raise OutOfSync(f"{key} is {c[key]}, ours is {ours:g}")

    def top(self, token: str) -> BookTop:
        book = self._books.get(token)
        if not book or not book["BUY"] or not book["SELL"]:
            raise FeedError(f"empty book for {token}")
        bid, ask = max(book["BUY"]), min(book["SELL"])
        return BookTop(token_id=token, bid=bid, ask=ask,
                       bid_size=book["BUY"][bid], ask_size=book["SELL"][ask],
                       tick_size=self._ticks.get(token))


def _older(event: dict, book: dict) -> bool:
    return (event.get("seq") is not None and book["seq"] is not None
            and event["seq"] < book["seq"])


class _Stream:
    """One daemon thread that keeps a websocket open."""

    def __init__(self) -> None:
        self._changed = threading.Condition()       # guards the data below
        self._thread: threading.Thread | None = None

    def _start(self) -> None:
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, daemon=True,
                                            name=type(self).__name__)
            self._thread.start()

    def _run(self) -> None:
        failures = 0
        while True:
            began = time.time()
            try:
                self._session()
                failures = 0
            except Exception as e:  # noqa: BLE001 - any failure means reconnect
                self._reset()
                failures = 1 if time.time() - began > 30 else failures + 1
                log.warning("%s: %s, reconnecting", type(self).__name__, str(e)[:120])
                time.sleep(min(0.5 * 2 ** (failures - 1), 15))


class RealtimeBookFeed(_Stream):
    def __init__(self) -> None:
        super().__init__()
        self._books = PairBooks()
        self._tokens: tuple[str, str] = ("", "")

    def pair(self, yes: str, no: str) -> tuple[BookTop, BookTop]:
        """Both tops as they were at the same moment."""
        with self._changed:
            if self._tokens != (yes, no):
                self._tokens = (yes, no)
                self._books = PairBooks()
                self._start()
                self._changed.wait_for(lambda: self._books.has(yes, no), FIRST_BOOK_WAIT_S)
            # the exchange's own time: also catches us falling behind
            if time.time() - self._books.exchange_ts > STALE_S:
                raise FeedError("no fresh real-time book")
            return self._books.top(yes), self._books.top(no)

    def _reset(self) -> None:
        with self._changed:
            self._books.clear()

    def _session(self) -> None:
        """Follow the current pair; returns when the pair changes."""
        from websockets.sync.client import connect
        tokens, last_ping = self._tokens, time.time()
        with connect(BOOK_URL, open_timeout=5, close_timeout=0.5) as ws:
            ws.send(json.dumps({"type": "market", "assets_ids": list(tokens)}))
            while True:
                raw = ws.recv(timeout=5)
                if time.time() - last_ping > 10:
                    ws.send("PING")
                    last_ping = time.time()
                if raw == "PONG":
                    continue
                events = json.loads(raw)
                with self._changed:
                    if self._tokens != tokens:
                        return
                    for e in events if isinstance(events, list) else [events]:
                        self._books.apply(e)
                    self._changed.notify_all()


class RealtimeSpotFeed(_Stream):
    """Middle of Binance's best bid and ask (they are about a cent apart)."""

    def __init__(self) -> None:
        super().__init__()
        self._price, self._ts = 0.0, 0.0

    def poll(self) -> float:
        with self._changed:
            if self._thread is None:
                self._start()
                self._changed.wait_for(lambda: self._ts > 0, 5)
            if time.time() - self._ts > STALE_S:
                raise FeedError("no fresh real-time BTC price")
            return self._price

    def _reset(self) -> None:
        with self._changed:
            self._ts = 0.0

    def _session(self) -> None:
        from websockets.sync.client import connect
        with connect(SPOT_URL, open_timeout=5, close_timeout=0.5) as ws:
            while True:
                quote = json.loads(ws.recv(timeout=5))
                with self._changed:
                    self._price = (float(quote["b"]) + float(quote["a"])) / 2
                    self._ts = time.time()
                    self._changed.notify_all()
