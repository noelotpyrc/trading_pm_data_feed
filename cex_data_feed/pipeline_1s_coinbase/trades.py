"""
Coinbase Exchange public trades for the 1 s BTC-USD pipeline.

GET /products/<product>/trades?limit=1000[&after=<id>] returns up to 1000 trades
newest first; with `after`, only trades whose id is below it. Paging down by the
smallest id seen walks back through the tape without overlap.
"""
from __future__ import annotations

import json
import time
from typing import Iterator
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pandas as pd

COINBASE_EXCHANGE = "https://api.exchange.coinbase.com"
DEFAULT_PRODUCT = "BTC-USD"
PAGE = 1000
_MIN_GAP_S = 0.2          # 5 requests per second, under the public limit of 10
_TRIES = 8


def fetch_page(product_id: str = DEFAULT_PRODUCT, after: int | None = None) -> list[dict]:
    """One page of trades, newest first. Retries network errors and HTTP 429 / 5xx."""
    url = f"{COINBASE_EXCHANGE}/products/{product_id}/trades?limit={PAGE}"
    if after is not None:
        url += f"&after={after}"
    for k in range(_TRIES):
        try:
            with urlopen(Request(url, headers={"User-Agent": "ohlcv-feed/1.0"}), timeout=15) as resp:
                return json.loads(resp.read())
        except HTTPError as e:
            if e.code != 429 and e.code < 500:
                raise
        except (URLError, TimeoutError, ConnectionError, json.JSONDecodeError):
            pass
        time.sleep(min(30, 2 ** k))
    raise RuntimeError(f"Coinbase trades: gave up after {_TRIES} tries (after={after})")


def to_frame(rows: list[dict]) -> pd.DataFrame:
    """trade_id, ts_us, price, size; sorted by trade_id, duplicates dropped."""
    if not rows:
        return pd.DataFrame({"trade_id": pd.Series(dtype="int64"), "ts_us": pd.Series(dtype="int64"),
                             "price": pd.Series(dtype="float64"), "size": pd.Series(dtype="float64")})
    d = pd.DataFrame(rows)
    ts = pd.to_datetime(d["time"], format="ISO8601", utc=True)
    out = pd.DataFrame({"trade_id": d["trade_id"].astype("int64"),
                        "ts_us": ts.astype("datetime64[us, UTC]").astype("int64"),
                        "price": d["price"].astype("float64"), "size": d["size"].astype("float64")})
    return out.drop_duplicates("trade_id").sort_values("trade_id").reset_index(drop=True)


def pages_down(
    stop_id: int | None = None,
    stop_us: int | None = None,
    start_after: int | None = None,
    product_id: str = DEFAULT_PRODUCT,
    fetch=fetch_page,
) -> Iterator[pd.DataFrame]:
    """Yield pages from the newest trade (or below `start_after`) down to the first page that reaches
    trade id <= stop_id or trade time < stop_us. Rows past the stop are dropped."""
    after, last_call = start_after, 0.0
    while True:
        wait = _MIN_GAP_S - (time.monotonic() - last_call)
        if wait > 0:
            time.sleep(wait)
        last_call = time.monotonic()
        page = to_frame(fetch(product_id=product_id, after=after))
        if page.empty:
            return
        done = False
        if stop_id is not None and page["trade_id"].iloc[0] <= stop_id:
            page, done = page[page["trade_id"] > stop_id], True
        if stop_us is not None and not page.empty and page["ts_us"].iloc[0] < stop_us:
            page, done = page[page["ts_us"] >= stop_us], True
        if not page.empty:
            yield page
        if done:
            return
        after = int(page["trade_id"].iloc[0])


def seconds(trades: pd.DataFrame) -> pd.DataFrame:
    """1 s bars: sec, open, high, low, close, volume, trades, last_ts_ms, first_trade_id, last_trade_id.
    Trades in id order inside each second (research 27 layout plus the id range)."""
    d = trades.sort_values("trade_id")
    sec = d["ts_us"] // 1_000_000
    g = d.groupby(sec, sort=True)
    out = pd.DataFrame({"open": g["price"].first(), "high": g["price"].max(), "low": g["price"].min(),
                        "close": g["price"].last(), "volume": g["size"].sum(), "trades": g.size(),
                        "last_ts_ms": (g["ts_us"].max() // 1000), "first_trade_id": g["trade_id"].min(),
                        "last_trade_id": g["trade_id"].max()})
    return out.rename_axis("sec").reset_index()
