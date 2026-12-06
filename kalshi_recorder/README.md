# Kalshi 15m crypto book recording

Records the full order book and public trades of Kalshi's BTC and ETH 15-minute up/down markets (`KXBTC15M`,
`KXETH15M`) from the signed websocket. No orders, no signals. Analysis lives in `data_analysis/` (not yet created).

```sh
PY=/Users/noel/projects/venvs/production/bin/python
$PY -m kalshi_recorder --rules kalshi_recorder/rules.json --check
$PY -m kalshi_recorder --rules kalshi_recorder/rules.json --run-id smoke --data-dir /tmp/kalshi_smoke --seconds 120
$PY -m kalshi_recorder --rules kalshi_recorder/rules.json --run-id kalshi-15m-v1 --data-dir ~/services/kalshi/recordings
```

- Key: `--key-dir` (default `~/services/kalshi`, mode 700) holds `key_id` and `kalshi_key.pem` (Ed25519 or RSA, files
  mode 600). Only the websocket upgrade is signed: `KALSHI-ACCESS-KEY`, `KALSHI-ACCESS-TIMESTAMP` (ms) and
  `KALSHI-ACCESS-SIGNATURE` (base64 signature of timestamp + `GET` + `/trade-api/ws/v2`). REST calls are public.
- Discovery every `discovery_s`: `GET /markets?series_ticker=…&min_close_ts=now&max_close_ts=now+lookahead_s`. Kalshi
  lists each window about 31 h ahead (`initialized`, target price TBD until the open).
- One websocket per market, from `open_time − pre_open_s` to `close_time + post_close_s`; it subscribes the market's
  `channels` (`orderbook_delta`: snapshot then every change, no batching; `trade`: public prints with taker side).
  A gap in the book `seq` closes the connection and a new one starts with a fresh snapshot; trade `seq` gaps are only
  logged. Errors reconnect with backoff 1, 2, 4 … 30 s.
- Settlement: from close + 10 s, `GET /markets/{ticker}` every `settle_poll_s` until `status` is `finalized` with a
  `result`, for at most `settle_give_up_h`.

Each run freezes `rules.json` bytes and the package code hash in `run.json`; changing either needs a new run id.

```text
<data-dir>/<run_id>/
  rules.json  run.json
  sessions/<UTC timestamp>-<suffix>/
    run.json
    raw/<series>/YYYY-MM-DD/HH.jsonl.gz   one line per websocket message: {"recv_ms", "market", "msg": <as received>};
                                          UTC hour of recv_ms; read with storage.read_raw (works on open files)
    markets/YYYY-MM-DD.jsonl              market JSON whenever status, floor_strike (target price) or result changes
    settlement/YYYY-MM-DD.jsonl           final market JSON (result, expiration_value, floor_strike)
    conn/YYYY-MM-DD.jsonl                 connect, gap, ws_error, closed_by_server, ws_message (errors, unknown types),
                                          http_error, settle_give_up, done
    health/YYYY-MM-DD.jsonl               per minute: connections, markets, seconds since each live market's last
                                          message, message counts per series and type, gaps, connects, errors
```

`recv_ms` is the studio clock. Kalshi's own times are inside `msg`: `clock` (exchange sequence clock), `ts_ms` and
`sending_ts_ms`.
