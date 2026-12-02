"""
SQLite store for Coinbase BTC-USD 1 s bars (seconds with trades only).

Rows are keyed by the UTC epoch second. Writing a bar for a second that already has one
merges the two by trade id: open from the lower first id, close from the higher last id,
high / low / volume / trades combined. Callers never write the same trade twice: the
accumulator fetches ids above the stored maximum, and the backfill ids below the minimum.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

TABLE = "ohlcv_btcusd_coinbase_1s"
COLS = ["sec", "open", "high", "low", "close", "volume", "trades", "last_ts_ms", "first_trade_id", "last_trade_id"]


def connect(db_path: Path, read_only: bool = False) -> sqlite3.Connection:
    if read_only:
        return sqlite3.connect(f"file:{Path(db_path)}?mode=ro", uri=True)
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_path))
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("PRAGMA synchronous=NORMAL;")
    return con


def ensure_table(db_path: Path) -> None:
    with connect(db_path) as con:
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {TABLE} (
                sec            INTEGER PRIMARY KEY,
                open           REAL NOT NULL,
                high           REAL NOT NULL,
                low            REAL NOT NULL,
                close          REAL NOT NULL,
                volume         REAL NOT NULL,
                trades         INTEGER NOT NULL,
                last_ts_ms     INTEGER NOT NULL,
                first_trade_id INTEGER NOT NULL,
                last_trade_id  INTEGER NOT NULL
            );""")


def upsert_seconds(con: sqlite3.Connection, bars: pd.DataFrame) -> int:
    """Insert or merge 1 s bars; the caller commits."""
    if bars.empty:
        return 0
    con.executemany(f"""
        INSERT INTO {TABLE} ({", ".join(COLS)}) VALUES ({", ".join("?" * len(COLS))})
        ON CONFLICT(sec) DO UPDATE SET
            open = CASE WHEN excluded.first_trade_id < first_trade_id THEN excluded.open ELSE open END,
            close = CASE WHEN excluded.last_trade_id > last_trade_id THEN excluded.close ELSE close END,
            high = max(high, excluded.high),
            low = min(low, excluded.low),
            volume = volume + excluded.volume,
            trades = trades + excluded.trades,
            last_ts_ms = max(last_ts_ms, excluded.last_ts_ms),
            first_trade_id = min(first_trade_id, excluded.first_trade_id),
            last_trade_id = max(last_trade_id, excluded.last_trade_id)""",
        [(int(r.sec), float(r.open), float(r.high), float(r.low), float(r.close), float(r.volume), int(r.trades),
          int(r.last_ts_ms), int(r.first_trade_id), int(r.last_trade_id)) for r in bars.itertuples(index=False)])
    return len(bars)


def id_range(con: sqlite3.Connection) -> tuple[int, int, int, int] | None:
    """(min first_trade_id, max last_trade_id, min sec, max sec), or None when empty."""
    row = con.execute(f"SELECT min(first_trade_id), max(last_trade_id), min(sec), max(sec) FROM {TABLE}").fetchone()
    return None if row[0] is None else tuple(int(x) for x in row)


def read_seconds(db_path: Path, lo: int, hi: int) -> pd.DataFrame:
    """sec, close, last_ts_ms for lo <= sec < hi, ascending."""
    with connect(db_path, read_only=True) as con:
        return pd.read_sql_query(f"SELECT sec, close, last_ts_ms FROM {TABLE} WHERE sec >= ? AND sec < ? ORDER BY sec",
                                 con, params=[int(lo), int(hi)])


class SecondPrices:
    """Coinbase 1 s closes carried forward over [lo, hi), as research 16:
    at(T) = close of second T - 1; twap(T) = mean close of seconds [T - 60, T)."""

    def __init__(self, bars: pd.DataFrame, lo: int, hi: int):
        self.lo = int(lo)
        px = pd.Series(bars["close"].to_numpy(float), index=bars["sec"].to_numpy(np.int64))
        self.px = px.reindex(np.arange(self.lo, int(hi))).ffill().to_numpy()
        self.cs = np.concatenate([[0.0], np.cumsum(np.nan_to_num(self.px))])
        self.nan = np.concatenate([[0], np.cumsum(np.isnan(self.px))])

    def at(self, T):
        i = np.asarray(T, np.int64) - self.lo - 1
        ok = (i >= 0) & (i < self.px.size)
        return np.where(ok, self.px[np.clip(i, 0, self.px.size - 1)], np.nan)

    def twap(self, T):
        i = np.asarray(T, np.int64) - self.lo
        ok = (i - 60 >= 0) & (i < self.cs.size)
        j = np.clip(i, 60, self.cs.size - 1)
        ok &= self.nan[j] - self.nan[j - 60] == 0
        return np.where(ok, (self.cs[j] - self.cs[j - 60]) / 60, np.nan)
