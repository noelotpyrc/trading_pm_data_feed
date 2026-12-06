"""Kalshi 15m crypto recorder: public REST discovery and settlement, one signed websocket per market (order book deltas and
public trades). Record only: no orders, no signals."""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import threading
from collections import Counter
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .storage import now_ms

REST = "https://api.elections.kalshi.com/trade-api/v2"
WS_URL, WS_PATH = "wss://api.elections.kalshi.com/trade-api/ws/v2", "/trade-api/ws/v2"
SEC, MINUTE, HOUR = 1000, 60_000, 3_600_000
BOOK = ("orderbook_snapshot", "orderbook_delta")
QUIET = {*BOOK, "trade", "ticker", "subscribed", "ok"}
log = logging.getLogger(__name__)


def iso_ms(v):
    return int(datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp() * 1000)


class Signer:
    """KALSHI-ACCESS-* headers: signature of timestamp_ms + METHOD + path (no query); Ed25519 or RSA-PSS SHA-256 key.
    Key files are read once and never logged."""

    def __init__(self, key_dir):
        from cryptography.hazmat.primitives import serialization
        d = Path(key_dir).expanduser()
        self.key_id = (d / "key_id").read_text().strip()
        self.key = serialization.load_pem_private_key((d / "kalshi_key.pem").read_bytes(), password=None)

    def __repr__(self):
        return "Signer(<redacted>)"

    def headers(self, method, path):
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import ed25519, padding
        ts = str(now_ms())
        msg = f"{ts}{method}{path}".encode()
        if isinstance(self.key, ed25519.Ed25519PrivateKey):
            sig = self.key.sign(msg)
        else:
            sig = self.key.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
                                hashes.SHA256())
        return {"KALSHI-ACCESS-KEY": self.key_id, "KALSHI-ACCESS-TIMESTAMP": ts, "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode()}


def http_get(path, **params):
    """Public market-data GET (no auth)."""
    url = REST + path + ("?" + urlencode(params) if params else "")
    with urlopen(Request(url, headers={"User-Agent": "trading-pm-data-feed/kalshi-recorder"}), timeout=10) as r:
        return json.loads(r.read())


class Service:
    def __init__(self, store, rules, signer=None, get=None, connect=None):
        self.store, self.rules, self.signer = store, rules, signer
        self.get = get or http_get
        self.connect = connect or self.ws_connect
        self.markets = {}                                  # ticker -> state
        self.last_msg = {}                                 # ticker -> recv_ms of its last websocket message
        self.n_open, self.backoff0 = 0, 1.0
        self.c = Counter()
        self.stop = threading.Event()

    def ws_connect(self):
        import websockets
        return websockets.connect(WS_URL, additional_headers=self.signer.headers("GET", WS_PATH), max_size=2 ** 24,
                                  ping_interval=20, ping_timeout=20, open_timeout=10)

    def event(self, kind, market, **kw):
        self.store.append("conn", {"recv_ms": now_ms(), "event": kind, "market": market, **kw})

    # ---------- discovery and settlement (REST) ----------

    def discover(self, ms):
        """Markets closing in [now, now + lookahead_s], every series (runs in a thread)."""
        out = []
        for s in self.rules["series"]:
            body = self.get("/markets", series_ticker=s, min_close_ts=ms // SEC, max_close_ts=ms // SEC + self.rules["lookahead_s"],
                            limit=100)
            out += [(s, m) for m in body.get("markets") or []]
        return out

    def seen(self, m, x, recv):
        """Keep the market JSON whenever status, target price or result changes."""
        key = (x.get("status"), x.get("floor_strike"), x.get("result"))
        if key != m["seen"]:
            m["seen"] = key
            self.store.append("markets", {"recv_ms": recv, "series": m["series"], "market": x})

    def on_markets(self, rows, recv):
        for s, x in rows:
            m = self.markets.get(x["ticker"])
            if m is None:
                close = iso_ms(x["close_time"])
                m = self.markets[x["ticker"]] = {"series": s, "open": iso_ms(x["open_time"]), "close": close, "seen": None,
                                                 "task": None, "settle_next": close + 10 * SEC, "settled": False}
            self.seen(m, x, recv)

    def due(self, ms):
        return [tk for tk, m in self.markets.items() if not m["settled"] and m["settle_next"] <= ms]

    def on_settle(self, tk, x, recv):
        m = self.markets[tk]
        self.seen(m, x, recv)
        if x.get("status") == "finalized" and x.get("result"):
            m["settled"] = True
            self.store.append("settlement", {"recv_ms": recv, "series": m["series"], "market": x})
        elif recv > m["close"] + self.rules["settle_give_up_h"] * HOUR:
            m["settled"] = True
            self.event("settle_give_up", tk, status=x.get("status"))
        else:
            m["settle_next"] = recv + self.rules["settle_poll_s"] * SEC

    # ---------- websocket per market ----------

    def schedule(self, ms):
        pre, post = self.rules["pre_open_s"] * SEC, self.rules["post_close_s"] * SEC
        for tk, m in self.markets.items():
            if m["task"] is None and m["open"] - pre <= ms < m["close"] + post:
                m["task"] = asyncio.create_task(self.run_market(tk))

    def check(self, tk, x, last, book_sids):
        """Count the message; True when the order book sequence has a gap (forces a new snapshot)."""
        t, s = x.get("type"), self.markets[tk]["series"]
        self.c[f"{s}.{t}"] += 1
        if t in BOOK:
            book_sids.add(x.get("sid"))
        if t not in QUIET:
            self.event("ws_message", tk, message=x)
        sid, q = x.get("sid"), x.get("seq")
        if q is None:
            return False
        prev, last[sid] = last.get(sid), q
        if prev is None or q == prev + 1:
            return False
        self.c[f"{s}.gap"] += 1
        self.event("gap", tk, sid=sid, type=t, prev=prev, seq=q)
        return sid in book_sids

    async def run_market(self, tk):
        """Connect, subscribe the market, write every message; reconnect on a book gap or error until close + post_close_s."""
        m = self.markets[tk]
        end, wait = m["close"] + self.rules["post_close_s"] * SEC, self.backoff0
        sub = json.dumps({"id": 1, "cmd": "subscribe", "params": {"channels": self.rules["channels"], "market_tickers": [tk]}})
        while now_ms() < end:
            last, book_sids, t0 = {}, set(), now_ms()
            try:
                async with asyncio.timeout(max(end - now_ms(), 1) / SEC):
                    async with self.connect() as ws:
                        self.n_open += 1
                        try:
                            self.c["connects"] += 1
                            self.event("connect", tk)
                            await ws.send(sub)
                            async for raw in ws:
                                recv = now_ms()
                                if isinstance(raw, bytes):
                                    raw = raw.decode()
                                self.store.raw(m["series"], recv, tk, raw)
                                self.last_msg[tk] = recv
                                if self.check(tk, json.loads(raw), last, book_sids):
                                    break
                            else:
                                self.event("closed_by_server", tk)
                        finally:
                            self.n_open -= 1
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                if now_ms() >= end - 100:
                    break
                self.c["ws_errors"] += 1
                self.event("ws_error", tk, error="TimeoutError")
            except Exception as e:
                self.c["ws_errors"] += 1
                self.event("ws_error", tk, error=f"{type(e).__name__}: {e}"[:300])
            wait = self.backoff0 if now_ms() - t0 > 30 * SEC else min(wait * 2, 30)
            if now_ms() < end:
                await asyncio.sleep(wait)
        self.event("done", tk)

    # ---------- loop ----------

    def health(self, ms):
        ms = now_ms()                                      # after any message handled since the loop read the clock
        live = {tk: (round((ms - self.last_msg[tk]) / SEC, 1) if tk in self.last_msg else None)
                for tk, m in self.markets.items() if m["task"] is not None and not m["task"].done()}
        self.store.append("health", {"recv_ms": ms, "connections": self.n_open, "markets": len(self.markets),
                                     "last_msg_age_s": live, **self.c})
        self.c.clear()

    def prune(self, ms):
        post = self.rules["post_close_s"] * SEC
        for tk in [tk for tk, m in self.markets.items()
                   if m["settled"] and ms > m["close"] + post and (m["task"] is None or m["task"].done())]:
            del self.markets[tk]
            self.last_msg.pop(tk, None)

    async def rest(self, fn, *args, where):
        try:
            return await asyncio.to_thread(fn, *args)
        except Exception as e:                             # timeouts, 429, resets: counted and retried later
            self.c["http_errors"] += 1
            self.event("http_error", None, where=where, error=f"{type(e).__name__}: {e}"[:300])
            return None

    async def main(self, seconds=None):
        until = now_ms() + seconds * SEC if seconds else None
        next_disc = next_health = next_flush = 0
        try:
            while not self.stop.is_set() and (until is None or now_ms() < until):
                ms = now_ms()
                if ms >= next_disc:
                    next_disc = ms + self.rules["discovery_s"] * SEC
                    rows = await self.rest(self.discover, ms, where="discovery")
                    if rows is not None:
                        self.on_markets(rows, now_ms())
                self.schedule(ms)
                for tk in self.due(ms):
                    body = await self.rest(self.get, f"/markets/{tk}", where=f"settle {tk}")
                    if body and body.get("market"):
                        self.on_settle(tk, body["market"], now_ms())
                    else:
                        self.markets[tk]["settle_next"] = now_ms() + self.rules["settle_poll_s"] * SEC
                if ms >= next_health:
                    self.health(ms)
                    next_health = ms + MINUTE
                if ms >= next_flush:
                    self.store.flush(ms)
                    next_flush = ms + 5 * SEC
                self.prune(ms)
                await asyncio.sleep(0.5)
        finally:
            tasks = [m["task"] for m in self.markets.values() if m["task"] is not None]
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.health(now_ms())
            self.store.close()

    def run(self, seconds=None):
        asyncio.run(self.main(seconds))
