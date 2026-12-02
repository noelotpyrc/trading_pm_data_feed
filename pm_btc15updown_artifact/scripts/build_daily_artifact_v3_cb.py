#!/usr/bin/env python3
"""
Build the daily V3 artifact on Coinbase BTC-USD with the 60 s TWAP z-pool (vol_signal_artifacts_v3_cb).

Inputs: the Coinbase 1 m DB (coinbase_accumulate_1m) and the Coinbase 1 s DB (coinbase_accumulate_1s).
Output: <out-dir>/<score date>/ model.json, z_pool.npy, metadata.json (same files and loader as V3).

The 1 s DB must reach the score date's midnight (the last pool windows settle then); otherwise the run
fails and retries.

Usage:
  python -m pm_btc15updown_artifact.scripts.build_daily_artifact_v3_cb \\
    --db data/btcusd_coinbase_1m.sqlite --sec-db data/btcusd_coinbase_1s.sqlite \\
    --out-dir data/artifacts_v3_cb [--date 2026-12-02] [--end-date 2026-12-05] [--retry 3]

Suggested cron entry (after the 00:02 Coinbase 1 m catch-up and the Binance build at 00:05):
  7 0 * * * cd /path/to/trading_pm_data_feed && .venv/bin/python -m pm_btc15updown_artifact.scripts.build_daily_artifact_v3_cb \\
    --db data/btcusd_coinbase_1m.sqlite --sec-db data/btcusd_coinbase_1s.sqlite --out-dir data/artifacts_v3_cb \\
    >> data/build_artifact_v3_cb.log 2>&1
"""
from __future__ import annotations

import argparse
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import pandas as pd

if __name__ == "__main__":
    project_root = Path(__file__).resolve().parent.parent.parent
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

from cex_data_feed.pipeline_1m_coinbase.sqlite_db import TABLE as CB_1M_TABLE
from cex_data_feed.pipeline_1s_coinbase.sqlite_db import SecondPrices, read_seconds
from pm_btc15updown_artifact.scripts.build_daily_artifact_v3 import _load_and_check
from pm_btc15updown_artifact.vol_signal_artifacts_v3 import VolSignalBuildConfigV3
from pm_btc15updown_artifact.vol_signal_artifacts_v3_cb import build_daily_signal_artifact_cb

SEED_S = 600   # 1 s history loaded before the pool window, to carry the first close forward


def load_prices(sec_db: Path, score_date: pd.Timestamp, config: VolSignalBuildConfigV3) -> tuple[SecondPrices, dict]:
    hi = int(score_date.timestamp())
    lo = int((score_date - timedelta(days=config.z_pool_lookback_days)).timestamp()) - SEED_S
    bars = read_seconds(sec_db, lo, hi + 600)
    if bars.empty:
        raise ValueError(f"no Coinbase 1 s data in {lo} .. {hi}")
    if int(bars["sec"].max()) < hi:   # a trade after midnight shows the accumulator has passed it
        raise ValueError(f"Coinbase 1 s data ends at {pd.to_datetime(int(bars['sec'].max()), unit='s')}, "
                         f"before {score_date}")
    bars = bars[bars["sec"] < hi]
    gap = int(bars["sec"].diff().max()) if len(bars) > 1 else 0
    return SecondPrices(bars, lo, hi + 1), {"sec_rows": int(len(bars)), "sec_largest_gap_s": gap,
                                            "sec_first": int(bars["sec"].min()), "sec_last": int(bars["sec"].max())}


def build_once(db: Path, sec_db: Path, out_dir: Path, score_date: pd.Timestamp, debug: bool = False) -> Path:
    config = VolSignalBuildConfigV3()
    ohlcv, quality = _load_and_check(db, score_date, config, table=CB_1M_TABLE, debug=debug)
    prices, sec_stats = load_prices(sec_db, score_date, config)
    art = build_daily_signal_artifact_cb(ohlcv, prices, score_date, config, extra_metadata={**quality, **sec_stats})
    path = art.save(out_dir / score_date.strftime("%Y-%m-%d"))
    print(f"[OK] score_date={art.score_date}  z_pool_size={art.z_pool.size}  "
          f"models={len(art.models)}  output={path}")
    return path


def run(db: Path, sec_db: Path, out_dir: Path, score_date: pd.Timestamp, retries: int = 3, debug: bool = False) -> int:
    for attempt in range(1, retries + 1):
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        try:
            build_once(db, sec_db, out_dir, score_date, debug)
            return 0
        except Exception as e:
            print(f"[{now}] [ERROR] {score_date.date()} attempt {attempt}/{retries}: {e}", file=sys.stderr)
            if debug:
                traceback.print_exc()
            if attempt < retries:
                time.sleep(60 * attempt)   # data may still be catching up
    return 1


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Build the Coinbase TWAP V3 artifact",
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    p.add_argument("--db", type=Path, required=True, help="Coinbase 1 m SQLite")
    p.add_argument("--sec-db", type=Path, required=True, help="Coinbase 1 s SQLite")
    p.add_argument("--out-dir", type=Path, default=Path("data/artifacts_v3_cb"))
    p.add_argument("--date", default=None, help="Score date (YYYY-MM-DD, default: today UTC)")
    p.add_argument("--end-date", default=None, help="Build every date from --date to this one (inclusive)")
    p.add_argument("--retry", type=int, default=3)
    p.add_argument("--debug", action="store_true")
    return p.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    a = parse_args(argv)
    start = pd.Timestamp(a.date).normalize() if a.date else pd.Timestamp(datetime.now(timezone.utc).date())
    end = pd.Timestamp(a.end_date).normalize() if a.end_date else start
    print(f"[{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC] build v3_cb {start.date()} .. {end.date()}")
    code = 0
    for d in pd.date_range(start, end, freq="D"):
        code |= run(a.db, a.sec_db, a.out_dir, d, a.retry if a.end_date is None else 1, a.debug)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
