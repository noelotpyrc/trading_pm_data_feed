# Coinbase V3 artifact (TWAP rule) — spec and build notes

Status: deployed on vps-madrid 2026-12-02. 1 s backfill from 2026-11-23 20:30 (10.15M trades, 0 missing ids);
both crons live; first artifact (2026-12-02) built by hand: pool 10,075, 15 models.

Consumer: the vol_signal anchored-taker dry run in `trading_polymarket_nautilus`
(`docs/private_strategy_notes/vol_signal_anchor_taker_cb_spec.md`), research variant v2_cb_cb in
`data_analysis/vol_signal_v3_second_taker` (scripts 25, 03, 16, 27).

## What it is

A Coinbase copy of the Binance V3 artifact (`artifact_pipeline.md`), in the same file layout, so the node loads it
with the existing V3 loader.

| part | Binance V3 (`build_daily_artifact_v3`) | Coinbase V3 (`build_daily_artifact_v3_cb`) |
|---|---|---|
| 1 m bars | `btcusdt_perp_1m.sqlite` as stored | `btcusd_coinbase_1m.sqlite`, put on a full minute grid; holes of ≤ 5 min filled flat (OHLC = previous close, volume 0), longer holes left empty |
| models | per-TTL MAR, 15 linear models, 7-day fit | same code |
| z-pool | forward return / (σ_1m √ttl) at bar closes, days d − 7 … d − 1 | ln(TWAP60(T1) / price(c_b)) / (σ_1m √(ttl − 2/3)), T1 = window end, prices from Coinbase 1 s closes; same days |
| output | `data/artifacts_v3/<date>/` | `data/artifacts_v3_cb/<date>/` (model.json, z_pool.npy, metadata.json) |

- σ_1m = √(π/2) × `mar_per_ttl`, each pool bar scored by its own day's models (as V3).
- price(T) = close of Coinbase second T − 1; TWAP60(T) = mean close of seconds [T − 60, T); seconds with no
  trades carry the last close forward.
- Bars whose window ends after the score date's midnight are left out (only the 23:59 bar of day d − 1). Research
  kept that bar; leaving it out moves p by at most one pool step (≈ 1e-4).
- A pool day with no valid z fails the build (research skips such days).
- History ends at 23:59 of day d − 1: score-day bars are left out and the grid runs to 23:59 (a missing last bar is
  filled flat), so `raw_max_datetime` = d − 1 min, which the node's artifact check requires. Fixed 2026-12-03
  (`f583066`); the 12-02 and 12-03 artifacts were rebuilt (pool and models unchanged up to float rounding).
- metadata.json adds `price_source` `coinbase_btcusd`, `settle_rule` `twap60`, `sigma_ttl_offset_min` 0.6667,
  `grid_fill_max_gap_min` 5, z count per pool day, and 1 s coverage (rows, largest gap).

**For the consumer.** The node must score live Coinbase 1 m bars the same way: full minute grid, holes of ≤ 5 min
filled flat, σ over the time left with √(τ − 2/3), strike = TWAP60 at window start.

## Coinbase 1 s bars

`cex_data_feed/scripts/coinbase_accumulate_1s.py` → `data/btcusd_coinbase_1s.sqlite`, table
`ohlcv_btcusd_coinbase_1s` (sec, open, high, low, close, volume, trades, last_ts_ms, first_trade_id,
last_trade_id), seconds with trades only.

- Source: public `GET /products/BTC-USD/trades` (1000 per page, paged down by trade id; research 27 used the same
  endpoint). About 1.1M trades a day (late 2026), so a once-a-minute run needs one or two pages.
- Each run fetches ids above the stored maximum and merges seconds by trade id in one transaction; a re-run cannot
  double count. Missing ids in the fetched range are counted in the log line.
- `--backfill-days N` pages back from below the stored minimum (or the newest trade) to N days ago, committing
  every 50 pages; an interrupted backfill resumes. About one page a second in practice: 9 days took 2 h 25 min.
- Size: about 4 MB a day.

## Build timing

1. `coinbase_accumulate_1s`: every minute.
2. `coinbase_accumulate_1m`: existing, `2-57/5` (the 00:02 run brings the 23:59 bar).
3. `build_daily_artifact_v3_cb`: 00:07 UTC. It fails (and retries after 1 and 2 minutes) until the 1 s DB has a
   trade after midnight. The node waits for the day's artifact until 00:30.

```
* * * * *   coinbase_accumulate_1s    → data/coinbase_accumulate_1s.log
7 0 * * *   build_daily_artifact_v3_cb → data/build_artifact_v3_cb.log
```

## Parity with research (2026-12-02)

Built from the raw Coinbase 1 m export and research's `btc_1s_cb` files, for score dates 2026-09-15, 10-20, 11-25:

| check | result |
|---|---|
| `mar_per_ttl` of day d's 1,440 bars vs research `minute_signal_cb` | max relative diff 8e-13; same ttl; same empty bars |
| per-second p (τ ≥ 1, 80,736 seconds a day) vs research `second_prob_v2_cb_cb` | max \|Δp\| 2.0e-4, mean 4e-5 (pool 10,079 vs 10,080) |
| same, with the left-out 23:59 bar added back (10-20) | 80,598 seconds equal; 138 differ by one pool step (9.9e-5) |

## Deploy steps (done 2026-12-02)

1. Pull the commit on vps-madrid (`/root/trading_pm_data_feed`); no new packages.
2. `coinbase_accumulate_1s --backfill-days 9` (the pool needs days d − 7 … d − 1 plus a 10-minute seed).
3. Add the two cron lines; build today's artifact by hand once and check `metadata.json`.
4. Update `ops_memo.md` (cron table, data streams) and the ops repo's `processes/vps-cron.md` checks.

## Files

- `cex_data_feed/pipeline_1s_coinbase/{trades,sqlite_db}.py`, `cex_data_feed/scripts/coinbase_accumulate_1s.py`
- `pm_btc15updown_artifact/vol_signal_artifacts_v3_cb.py`, `pm_btc15updown_artifact/scripts/build_daily_artifact_v3_cb.py`
- Tests: `tests/pipeline_1s_coinbase/test_pipeline_1s.py`, `tests/test_vol_signal_artifacts_v3_cb.py`
