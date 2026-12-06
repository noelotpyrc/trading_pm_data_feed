"""Kalshi recorder invariants with fake transports only."""
import asyncio
import base64
import json

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from kalshi_recorder.service import Service, Signer, iso_ms
from kalshi_recorder.storage import Store, now_ms, open_session, read_raw, utc, validate_rules

TK = "KXBTC15M-26DEC052000-00"


def rules(**kw):
    r = {"schema_version": 1, "series": ["KXBTC15M"], "channels": ["orderbook_delta", "trade"], "window_s": 900,
         "pre_open_s": 60, "post_close_s": 120, "discovery_s": 60, "lookahead_s": 3600, "settle_poll_s": 30, "settle_give_up_h": 24}
    return {**r, **kw}


def mk(ticker=TK, open_ms=0, close_ms=10 ** 15, status="active", strike=None, result=""):
    from datetime import datetime, timezone
    iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"ticker": ticker, "open_time": iso(open_ms), "close_time": iso(min(close_ms, 4 * 10 ** 12)), "status": status,
            "floor_strike": strike, "result": result}


class Conn:
    """Fake websocket factory: connection i yields batches[i] (last batch repeats), then stays open."""

    def __init__(self, batches):
        self.batches, self.n, self.sent = batches, 0, []

    def __call__(self):
        msgs = self.batches[min(self.n, len(self.batches) - 1)]
        self.n += 1
        return _WS(msgs, self.sent)


class _WS:
    def __init__(self, msgs, sent):
        self.msgs, self.sent = msgs, sent

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, text):
        self.sent.append(json.loads(text))

    def __aiter__(self):
        return self._gen()

    async def _gen(self):
        for m in self.msgs:
            yield json.dumps(m)
        await asyncio.sleep(3600)


def snap(seq=1, sid=1):
    return {"type": "orderbook_snapshot", "sid": sid, "seq": seq, "msg": {"market_ticker": TK, "yes_dollars_fp": [["0.40", "10.00"]]}}


def delta(seq, sid=1):
    return {"type": "orderbook_delta", "sid": sid, "seq": seq, "msg": {"market_ticker": TK, "price_dollars": "0.41", "delta_fp": "5.00", "side": "yes"}}


def trade(seq, sid=2):
    return {"type": "trade", "sid": sid, "seq": seq, "msg": {"market_ticker": TK, "count_fp": "1.00", "taker_side": "yes"}}


def svc(tmp_path, conn=None, get=None, **kw):
    s = Service(Store(tmp_path / "s"), rules(**kw), connect=conn, get=get)
    s.backoff0 = 0.01
    return s


def lines(tmp_path, rel):
    p = tmp_path / "s" / rel
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


def raw_rows(tmp_path):
    out = []
    for p in sorted((tmp_path / "s" / "raw").rglob("*.jsonl.gz")):
        out += read_raw(p)
    return out


def test_rules_valid_and_invalid():
    validate_rules(rules())
    for bad in (rules(series=[]), rules(series=["BTC15M"]), rules(channels=["trade"]), rules(channels=["orderbook_delta", "x"]),
                rules(discovery_s=0), rules(lookahead_s=900), rules(schema_version=2), rules(window_s=True)):
        with pytest.raises(ValueError):
            validate_rules(bad)


def test_session_freezes_rules(tmp_path):
    p = tmp_path / "rules.json"
    p.write_text(json.dumps(rules()))
    open_session(tmp_path / "d", "r1", p)
    open_session(tmp_path / "d", "r1", p)
    p.write_text(json.dumps(rules(discovery_s=30)))
    with pytest.raises(ValueError, match="rules changed"):
        open_session(tmp_path / "d", "r1", p)


def test_raw_lines_are_json_and_split_by_hour(tmp_path):
    st = Store(tmp_path / "s")
    h = iso_ms("2026-12-06T01:59:59Z")
    st.raw("KXBTC15M", h, TK, json.dumps(delta(2)))
    st.raw("KXBTC15M", h + 2000, TK, json.dumps(delta(3)).replace(",", ",\n"))
    st.flush(h + 2000)
    files = sorted(p.relative_to(tmp_path / "s").as_posix() for p in (tmp_path / "s").rglob("*.gz"))
    assert files == ["raw/KXBTC15M/2026-12-06/01.jsonl.gz", "raw/KXBTC15M/2026-12-06/02.jsonl.gz"]
    rows = raw_rows(tmp_path)                              # readable while the files are still open (sync flush)
    assert [r["msg"]["seq"] for r in rows] == [2, 3] and rows[0]["market"] == TK and rows[0]["recv_ms"] == h
    st.close()


def test_discovery_records_changes_only_and_schedules_in_window(tmp_path):
    s = svc(tmp_path)
    ms = now_ms()
    later = mk("KXBTC15M-LATER", open_ms=ms + 10 * 60_000, close_ms=ms + 25 * 60_000, status="initialized")
    cur = mk(open_ms=ms - 60_000, close_ms=ms + 14 * 60_000)

    async def go():
        s.on_markets([("KXBTC15M", cur), ("KXBTC15M", later)], ms)
        s.on_markets([("KXBTC15M", cur), ("KXBTC15M", later)], ms + 1)
        s.on_markets([("KXBTC15M", {**cur, "floor_strike": 1.5})], ms + 2)
        s.schedule(ms)
        started = {tk for tk, m in s.markets.items() if m["task"]}
        for m in s.markets.values():
            if m["task"]:
                m["task"].cancel()
        return started

    s.connect = Conn([[]])
    assert asyncio.run(go()) == {TK}
    assert len(lines(tmp_path, f"markets/{utc(ms, '%Y-%m-%d')}.jsonl")) == 3


def run_one(s, seconds):
    ms = now_ms()
    s.on_markets([("KXBTC15M", mk(open_ms=ms - 60_000, close_ms=ms + 1500))], ms)
    s.rules["post_close_s"] = seconds

    async def go():
        s.schedule(now_ms())
        await s.markets[TK]["task"]

    asyncio.run(go())
    s.store.flush(now_ms())


def test_book_gap_reconnects_trade_gap_does_not(tmp_path):
    conn = Conn([[snap(), delta(2), trade(1), trade(3), delta(3), delta(5), delta(6)], [snap(), delta(2)]])
    s = svc(tmp_path, conn)
    run_one(s, 0.5)
    ev = [e for p in (tmp_path / "s" / "conn").glob("*.jsonl") for e in map(json.loads, p.read_text().splitlines())]
    gaps = [(e["type"], e["prev"], e["seq"]) for e in ev if e["event"] == "gap"]
    assert gaps[:2] == [("trade", 1, 3), ("orderbook_delta", 3, 5)]
    assert conn.n >= 2 and conn.sent[0]["params"] == {"channels": ["orderbook_delta", "trade"], "market_tickers": [TK]}
    seqs = [(r["msg"]["type"], r["msg"]["seq"]) for r in raw_rows(tmp_path)]
    assert seqs[:8] == [("orderbook_snapshot", 1), ("orderbook_delta", 2), ("trade", 1), ("trade", 3), ("orderbook_delta", 3),
                        ("orderbook_delta", 5), ("orderbook_snapshot", 1), ("orderbook_delta", 2)]
    assert ("orderbook_delta", 6) not in seqs              # nothing after the gap on the old connection
    assert ev[-1]["event"] == "done"


def test_error_message_logged_and_errors_retry(tmp_path):
    calls = []

    def conn():
        calls.append(1)
        if len(calls) == 1:
            raise OSError("refused")
        return _WS([{"type": "error", "id": 1, "msg": {"code": 6, "msg": "Already subscribed"}}], [])

    s = svc(tmp_path, conn)
    run_one(s, 0.5)
    ev = [e for p in (tmp_path / "s" / "conn").glob("*.jsonl") for e in map(json.loads, p.read_text().splitlines())]
    kinds = [e["event"] for e in ev]
    assert kinds[0] == "ws_error" and "connect" in kinds and "ws_message" in kinds and len(calls) >= 2


def test_settlement(tmp_path):
    s = svc(tmp_path)
    ms = now_ms()
    s.on_markets([("KXBTC15M", mk(open_ms=ms - 900_000, close_ms=ms - 20_000))], ms)
    assert s.due(ms) == [TK]
    s.on_settle(TK, mk(open_ms=ms - 900_000, close_ms=ms - 20_000, status="determined", result="yes"), ms)
    assert not s.markets[TK]["settled"] and s.markets[TK]["settle_next"] == ms + 30_000
    s.on_settle(TK, mk(open_ms=ms - 900_000, close_ms=ms - 20_000, status="finalized", result="yes", strike=1.0), ms + 30_000)
    assert s.markets[TK]["settled"]
    s.prune(ms + 200_000)
    assert TK not in s.markets


def test_signer_ed25519(tmp_path):
    k = Ed25519PrivateKey.generate()
    (tmp_path / "key_id").write_text("abc\n")
    (tmp_path / "kalshi_key.pem").write_bytes(k.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                                              serialization.NoEncryption()))
    sg = Signer(tmp_path)
    h = sg.headers("GET", "/trade-api/ws/v2")
    k.public_key().verify(base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]), f"{h['KALSHI-ACCESS-TIMESTAMP']}GET/trade-api/ws/v2".encode())
    assert h["KALSHI-ACCESS-KEY"] == "abc" and "abc" not in repr(sg)
