"""Tests for the Coinbase 1 s pipeline: trade paging, 1 s bars, merging and the accumulator."""
import numpy as np
import pandas as pd
import pytest

from cex_data_feed.pipeline_1s_coinbase import trades as tr
from cex_data_feed.pipeline_1s_coinbase.sqlite_db import SecondPrices, TABLE, connect, ensure_table, upsert_seconds
from cex_data_feed.scripts import coinbase_accumulate_1s as acc

T0 = 1_764_633_600  # 2025-12-02 00:00 UTC


def tape(n, start_id=1, per_sec=3, t0=T0):
    """n trades, ids from start_id, per_sec trades per second, price = 100 + id / 100."""
    ids = np.arange(start_id, start_id + n)
    sec = t0 + (ids - start_id) // per_sec
    us = (ids - start_id) % per_sec * 1000
    return [{"trade_id": int(i), "time": pd.Timestamp(int(s) * 10**6 + int(u), unit="us", tz="UTC").isoformat(),
             "price": f"{100 + i / 100:.2f}", "size": "0.5", "side": "buy" if i % 2 else "sell"}
            for i, s, u in zip(ids, sec, us)]


class FakeTape:
    def __init__(self, rows):
        self.rows = sorted(rows, key=lambda r: -r["trade_id"])
        self.calls = 0

    def __call__(self, product_id="BTC-USD", after=None):
        self.calls += 1
        rows = [r for r in self.rows if after is None or r["trade_id"] < after]
        return rows[:tr.PAGE]


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(tr, "_MIN_GAP_S", 0.0)


def db_frame(db):
    with connect(db) as con:
        return pd.read_sql_query(f"SELECT * FROM {TABLE} ORDER BY sec", con)


def test_seconds_open_close_by_id():
    rows = tape(6, per_sec=3)
    rows[0]["price"], rows[2]["price"] = "1.0", "3.0"   # first and last ids of the first second
    b = tr.seconds(tr.to_frame(rows[::-1]))
    assert len(b) == 2
    assert b.loc[0, "open"] == 1.0 and b.loc[0, "close"] == 3.0 and b.loc[0, "trades"] == 3
    assert (b.loc[0, "first_trade_id"], b.loc[0, "last_trade_id"]) == (1, 3)


def test_pages_down_stop_id_no_overlap():
    fake = FakeTape(tape(2500))
    got = pd.concat(list(tr.pages_down(stop_id=1200, fetch=fake)))
    assert sorted(got["trade_id"]) == list(range(1201, 2501))


def test_pages_down_stop_us():
    fake = FakeTape(tape(3000, per_sec=1))
    got = pd.concat(list(tr.pages_down(stop_us=(T0 + 500) * 10**6, fetch=fake)))
    assert got["trade_id"].min() == 501 and got["trade_id"].max() == 3000


def test_upsert_merges_split_second(tmp_path):
    db = tmp_path / "s.sqlite"
    ensure_table(db)
    t = tr.to_frame(tape(10, per_sec=4))
    with connect(db) as con:
        upsert_seconds(con, tr.seconds(t[t["trade_id"] <= 6]))   # second 2 split across writes
        upsert_seconds(con, tr.seconds(t[t["trade_id"] > 6]))
    got = db_frame(db)
    want = tr.seconds(t)
    pd.testing.assert_frame_equal(got[want.columns].reset_index(drop=True), want, check_dtype=False)


def test_backfill_then_accumulate_matches_full_tape(tmp_path, monkeypatch):
    db = tmp_path / "s.sqlite"
    full = tape(5000, per_sec=2)
    monkeypatch.setattr(acc.time, "time", lambda: T0 + 5000 / 2)
    assert acc.backfill(db, days=1, batch=2, fetch=FakeTape(full[:3000])) == 0
    assert acc.accumulate(db, fetch=FakeTape(full[:4200])) == 0
    assert acc.accumulate(db, fetch=FakeTape(full)) == 0
    assert acc.accumulate(db, fetch=FakeTape(full)) == 0   # nothing new
    want = tr.seconds(tr.to_frame(full))
    got = db_frame(db)
    pd.testing.assert_frame_equal(got[want.columns].reset_index(drop=True), want, check_dtype=False)


def test_accumulate_empty_db_fails(tmp_path):
    assert acc.accumulate(tmp_path / "s.sqlite", fetch=FakeTape(tape(5))) == 1


def test_second_prices_at_and_twap():
    bars = pd.DataFrame({"sec": [T0, T0 + 10, T0 + 70], "close": [1.0, 2.0, 4.0], "last_ts_ms": [0, 0, 0]})
    p = SecondPrices(bars, T0, T0 + 200)
    assert p.at(T0 + 1) == 1.0 and p.at(T0 + 11) == 2.0 and np.isnan(p.at(T0))
    # seconds [T0 + 20, T0 + 80): 50 at 2.0, 10 at 4.0
    assert p.twap(T0 + 80) == pytest.approx((50 * 2.0 + 10 * 4.0) / 60)
    assert np.isnan(p.twap(T0 + 59))
