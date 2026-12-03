"""Tests for the Coinbase TWAP V3 artifact (grid fill and z-pool)."""
import math

import numpy as np
import pandas as pd
import pytest

from cex_data_feed.pipeline_1s_coinbase.sqlite_db import SecondPrices
from pm_btc15updown_artifact.vol_signal_artifacts_v3 import VolSignalBuildConfigV3
from pm_btc15updown_artifact.vol_signal_artifacts_v3_cb import grid_fill_1m, twap_z_pool

DAY = pd.Timestamp("2026-11-20")


def bars(times, close):
    return pd.DataFrame({"datetime_utc": pd.to_datetime(times), "open": close, "high": close,
                         "low": close, "close": close, "volume": 1.0})


def test_grid_fill_short_hole_flat_long_hole_nan():
    t = pd.date_range("2026-11-20 00:00", periods=20, freq="1min")
    keep = [0, 1, 5, 6, 13, 14]          # holes of 3 (filled) and 6 (left NaN) minutes
    d = bars(t[keep], np.arange(len(keep), dtype=float) + 100)
    g = grid_fill_1m(d)
    assert len(g) == 15
    assert (g.loc[2:4, "close"] == 101.0).all() and (g.loc[2:4, "volume"] == 0).all()
    assert g.loc[7:12, "close"].isna().all()


def test_grid_fill_extends_to_end():
    t = pd.date_range("2026-11-20 23:50", periods=8, freq="1min")   # last bar 23:57
    g = grid_fill_1m(bars(t, 100.0), end=pd.Timestamp("2026-11-20 23:59"))
    assert g["datetime_utc"].iloc[-1] == pd.Timestamp("2026-11-20 23:59") and (g["close"].tail(2) == 100.0).all()


def pool_inputs(days=7, mar=1e-4):
    t = pd.date_range(DAY - pd.Timedelta(days=days), DAY - pd.Timedelta(minutes=1), freq="1min")
    el = (t.minute % 15).to_numpy()
    scored = pd.DataFrame({"datetime_utc": t, "ttl": ((13 - el) % 15) + 1, "mar_per_ttl": mar})
    lo = int((DAY - pd.Timedelta(days=days)).timestamp()) - 600
    hi = int(DAY.timestamp()) + 1
    sec = np.arange(lo, hi)
    price = 100_000 * np.exp(1e-5 * np.sin(sec / 300.0))
    prices = SecondPrices(pd.DataFrame({"sec": sec, "close": price}), lo, hi)
    return scored, prices


def test_twap_pool_matches_formula_and_drops_unsettled():
    cfg = VolSignalBuildConfigV3()
    scored, prices = pool_inputs()
    pool, counts = twap_z_pool(scored, prices, DAY, cfg)
    assert sum(counts.values()) == pool.size == len(scored) - 1   # 23:59 bar of the last day settles after midnight
    r = scored.iloc[100]
    c_b = int(r["datetime_utc"].timestamp()) + 60
    k = int(r["ttl"])
    z = math.log(prices.twap(c_b + 60 * k) / prices.at(c_b)) / (math.sqrt(math.pi / 2) * 1e-4 * math.sqrt(k - 2 / 3))
    assert np.isclose(pool, z).any()


def test_twap_pool_fails_on_empty_day():
    cfg = VolSignalBuildConfigV3()
    scored, prices = pool_inputs()
    day3 = scored["datetime_utc"].dt.date == (DAY - pd.Timedelta(days=3)).date()
    scored.loc[day3, "mar_per_ttl"] = np.nan
    with pytest.raises(ValueError, match="no valid z-scores"):
        twap_z_pool(scored, prices, DAY, cfg)
