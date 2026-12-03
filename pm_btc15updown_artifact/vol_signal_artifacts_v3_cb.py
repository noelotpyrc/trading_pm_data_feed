"""
V3 artifact on Coinbase BTC-USD under PM's 60 s TWAP settlement rule (research variant v2_cb_cb).

Same per-TTL MAR models as vol_signal_artifacts_v3, fit on Coinbase 1 m bars. The z-pool follows
research `vol_signal_v3_second_taker/scripts/16_second_prob_v2.py`: for each bar of days d - 7 .. d - 1
(close c_b, ttl k, s_m = sqrt(pi / 2) x mar_per_ttl as scored by that day's own model),
z = ln(TWAP(T1) / price(c_b)) / (s_m sqrt(k - 2/3)), T1 = c_b + 60 k the window end, prices from
Coinbase 1 s closes. Bars whose window ends after the score date's midnight are left out (their
settle price is unknown when the artifact is built); research kept them.

1 m bars are first put on a full minute grid with holes of up to 5 minutes filled flat (research 25).
"""
from __future__ import annotations

import math
from datetime import timedelta

import numpy as np
import pandas as pd

from cex_data_feed.pipeline_1s_coinbase.sqlite_db import SecondPrices
from pm_btc15updown_artifact.vol_signal_artifacts_v3 import (
    DailySignalArtifactV3,
    VolSignalBuildConfigV3,
    _train_models_for_score_date,
    attach_signal_columns,
    normalize_score_date,
    prepare_feature_frame,
    score_date_range_for_history,
    validate_ohlcv_frame,
)

MAX_FLAT_GAP_MIN = 5
TTL_OFFSET_MIN = 2.0 / 3.0   # the 60 s average carries 1/3 of its minute's variance


def grid_fill_1m(df: pd.DataFrame, max_gap: int = MAX_FLAT_GAP_MIN, end: pd.Timestamp | None = None) -> pd.DataFrame:
    """Full minute grid from the first bar to `end` (default: the last bar); holes of <= max_gap minutes
    become flat bars (OHLC = previous close, volume 0), longer holes stay NaN (research 25)."""
    d = validate_ohlcv_frame(df).set_index("datetime_utc")
    grid = pd.date_range(d.index.min(), d.index.max() if end is None else end, freq="1min")
    d = d.reindex(grid)
    hole = d["close"].isna()
    run = hole.groupby((~hole).cumsum()).transform("sum")
    fill = hole & (run <= max_gap)
    prev = d["close"].ffill()
    for c in ("open", "high", "low", "close"):
        d.loc[fill, c] = prev[fill]
    d.loc[fill, "volume"] = 0.0
    return d.rename_axis("datetime_utc").reset_index()


def bar_close_epoch(datetime_utc: pd.Series) -> np.ndarray:
    return datetime_utc.astype("datetime64[s]").astype("int64").to_numpy() + 60


def twap_z_pool(
    scored: pd.DataFrame,
    prices: SecondPrices,
    score_date: pd.Timestamp,
    config: VolSignalBuildConfigV3,
) -> tuple[np.ndarray, dict[str, int]]:
    """Sorted z-pool and the z count per pool day. Raises if a pool day has none."""
    score_date = normalize_score_date(score_date)
    days = [(score_date - timedelta(days=i)).date().isoformat() for i in range(config.z_pool_lookback_days, 0, -1)]
    h = scored[(scored["datetime_utc"] >= score_date - timedelta(days=config.z_pool_lookback_days))
               & (scored["datetime_utc"] < score_date)]
    mar, k = h["mar_per_ttl"].to_numpy(float), h["ttl"].to_numpy(float)
    ok = np.isfinite(mar) & (mar > 0) & (k >= 1) & (k <= config.group_minutes)
    c_b = bar_close_epoch(h["datetime_utc"])
    t1 = c_b + 60 * k.astype(np.int64)
    ok &= t1 <= int(score_date.timestamp())
    s_m = math.sqrt(math.pi / 2) * mar
    with np.errstate(invalid="ignore", divide="ignore"):
        z = np.log(prices.twap(t1) / prices.at(c_b)) / (s_m * np.sqrt(k - TTL_OFFSET_MIN))
    ok &= np.isfinite(z)
    day = h["datetime_utc"].dt.strftime("%Y-%m-%d").to_numpy()
    counts = {d: int((ok & (day == d)).sum()) for d in days}
    empty = [d for d, n in counts.items() if n == 0]
    if empty:
        raise ValueError(f"no valid z-scores on pool day(s) {empty}")
    pool = np.sort(z[ok])
    if pool.size < config.min_z_pool_size:
        raise ValueError(f"z-pool too small: {pool.size} < {config.min_z_pool_size}")
    return pool, counts


def build_daily_signal_artifact_cb(
    ohlcv_df: pd.DataFrame,
    prices: SecondPrices,
    score_date: str | pd.Timestamp,
    config: VolSignalBuildConfigV3 | None = None,
    extra_metadata: dict | None = None,
) -> DailySignalArtifactV3:
    config = config or VolSignalBuildConfigV3()
    score_date = normalize_score_date(score_date)
    # history only: bars of the score day are left out, and the grid ends at 23:59 of the day before
    # (the node checks raw_max_datetime == score_date - 1 min)
    ohlcv_df = ohlcv_df[pd.to_datetime(ohlcv_df["datetime_utc"]) < score_date]
    raw = grid_fill_1m(ohlcv_df, end=score_date - timedelta(minutes=1))
    need = score_date - timedelta(days=config.min_required_history_days)
    if raw["datetime_utc"].min() > need:
        raise ValueError(f"insufficient 1 m history; need data from {need.isoformat()}")
    feat = prepare_feature_frame(raw, config)
    scored = score_date_range_for_history(feat, score_date - timedelta(days=config.z_pool_lookback_days),
                                          score_date - timedelta(days=1), config)
    scored = attach_signal_columns(scored, config)
    pool, counts = twap_z_pool(scored, prices, score_date, config)
    models = _train_models_for_score_date(feat, score_date, config)
    metadata = {
        "score_date": score_date.date().isoformat(),
        "artifact_version": 3,
        "price_source": "coinbase_btcusd",
        "settle_rule": "twap60",
        "sigma_ttl_offset_min": TTL_OFFSET_MIN,
        "grid_fill_max_gap_min": MAX_FLAT_GAP_MIN,
        "raw_min_datetime": raw["datetime_utc"].min().isoformat(),
        "raw_max_datetime": raw["datetime_utc"].max().isoformat(),
        "grid_rows": int(len(raw)),
        "grid_rows_empty": int(raw["close"].isna().sum()),
        "history_scored_rows": int(len(scored)),
        "z_per_pool_day": counts,
        "training_lookback_days": config.training_lookback_days,
        "z_pool_lookback_days": config.z_pool_lookback_days,
        "min_required_history_days": config.min_required_history_days,
        **(extra_metadata or {}),
    }
    return DailySignalArtifactV3(score_date=score_date.date().isoformat(), config=config, models=models,
                                 z_pool=pool, metadata=metadata)
