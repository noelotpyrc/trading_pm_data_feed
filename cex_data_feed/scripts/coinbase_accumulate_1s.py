#!/usr/bin/env python3
"""
Coinbase BTC-USD 1 s bars from the public trades endpoint.

Run-and-exit, for cron. Each run pages the trades endpoint down from the newest trade to
the DB's highest stored trade id, builds 1 s bars and merges them into the DB in one
transaction. Missing trade ids inside the fetched range are counted in the log line.

--backfill-days N (first run, or to extend history): pages down from below the DB's lowest
stored id (or from the newest trade when the DB is empty) until N days before now,
committing every --batch pages so an interrupted backfill resumes where it stopped.

Usage:
  python -m cex_data_feed.scripts.coinbase_accumulate_1s --db data/btcusd_coinbase_1s.sqlite [--backfill-days 9]

Suggested cron entry (every minute):
  * * * * * cd /path/to/trading_pm_data_feed && .venv/bin/python -m cex_data_feed.scripts.coinbase_accumulate_1s \\
    --db data/btcusd_coinbase_1s.sqlite >> data/coinbase_accumulate_1s.log 2>&1
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

if __name__ == "__main__":
    project_root = Path(__file__).resolve().parent.parent.parent
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

from cex_data_feed.pipeline_1s_coinbase.sqlite_db import connect, ensure_table, id_range, upsert_seconds
from cex_data_feed.pipeline_1s_coinbase.trades import DEFAULT_PRODUCT, pages_down, seconds


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _missing(ids: np.ndarray) -> int:
    return int((np.diff(np.sort(ids)) - 1).clip(min=0).sum()) if ids.size > 1 else 0


def accumulate(db_path: Path, product_id: str = DEFAULT_PRODUCT, fetch=None) -> int:
    ensure_table(db_path)
    with connect(db_path) as con:
        rng = id_range(con)
        if rng is None:
            print("[ERROR] DB is empty — run with --backfill-days first", file=sys.stderr)
            return 1
        kw = {"fetch": fetch} if fetch else {}
        pages = list(pages_down(stop_id=rng[1], product_id=product_id, **kw))
        if not pages:
            print(f"[{_now()}] no new trades above id {rng[1]}")
            return 0
        t = pd.concat(pages, ignore_index=True)
        n = upsert_seconds(con, seconds(t))
        ids = np.concatenate([[rng[1]], t["trade_id"].to_numpy()])
        newest = pd.to_datetime(int(t["ts_us"].max()), unit="us")
    print(f"[{_now()}] trades={len(t)} seconds={n} missing_ids={_missing(ids)} "
          f"newest_trade={newest} max_id={int(t['trade_id'].max())}")
    return 0


def backfill(db_path: Path, days: float, batch: int = 50, product_id: str = DEFAULT_PRODUCT, fetch=None) -> int:
    ensure_table(db_path)
    stop_us = int((time.time() - days * 86400) * 1e6)
    with connect(db_path) as con:
        rng = id_range(con)
    kw = {"fetch": fetch} if fetch else {}
    buf, total, missing = [], 0, 0
    with connect(db_path) as con:
        for page in pages_down(stop_us=stop_us, start_after=rng[0] if rng else None, product_id=product_id, **kw):
            buf.append(page)
            if len(buf) >= batch:
                t = pd.concat(buf, ignore_index=True)
                upsert_seconds(con, seconds(t))
                con.commit()
                total, missing, buf = total + len(t), missing + _missing(t["trade_id"].to_numpy()), []
                print(f"[{_now()}] backfill trades={total} down to {pd.to_datetime(int(t['ts_us'].min()), unit='us')}",
                      flush=True)
        if buf:
            t = pd.concat(buf, ignore_index=True)
            upsert_seconds(con, seconds(t))
            total, missing = total + len(t), missing + _missing(t["trade_id"].to_numpy())
    print(f"[{_now()}] backfill done: trades={total} missing_ids_within_batches={missing}")
    return 0


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Coinbase BTC-USD 1 s bars from public trades",
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    p.add_argument("--db", type=Path, required=True, help="Path to SQLite file (created if absent)")
    p.add_argument("--product", default=DEFAULT_PRODUCT, help=f"Coinbase product (default: {DEFAULT_PRODUCT})")
    p.add_argument("--backfill-days", type=float, default=None, help="Page back to this many days before now")
    p.add_argument("--batch", type=int, default=50, help="Pages per commit during backfill (default: 50)")
    return p.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    a = parse_args(argv)
    try:
        if a.backfill_days is not None:
            return backfill(a.db, a.backfill_days, a.batch, a.product)
        return accumulate(a.db, a.product)
    except Exception as e:
        print(f"[ERROR] {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
