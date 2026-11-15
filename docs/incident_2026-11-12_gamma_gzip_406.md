# Incident: Gamma HTTP 406 breaks market discovery on m1max recorders

**Status:** resolved. The tested fix was deployed to the soccer, NFL and NBA
primary recorders on m1max with explicit user approval on 2026-11-15.
All three completed discovery and resumed recording. Last verified at
2026-11-15 18:36:25 UTC. Written 2026-11-15 from the ops daily checks.

## Fix and verification — 2026-11-15

Implemented Option 1 in all three recorders: `GAMMA_PAGE_LIMIT = 50`. Soccer keeps
following keyset cursors. NFL and NBA use the same constant for the request limit,
short-page termination and offset increment, so the smaller pages do not truncate
discovery or skip events.

Regression tests enforce the uncompressed 50-event limit. NFL/NBA pagination tests
cover 0, 49, 50, 51, 100 and 101 events across the three weekly windows, including
deduplication and empty terminal pages. Soccer's existing cursor/tag-dedup test
now checks every request's limit. Validation:

```sh
/Users/noel/projects/venvs/production/bin/python -m pytest \
  tests/test_nfl_dryrun.py tests/test_nba_dryrun.py \
  tests/test_soccer_dryrun.py tests/test_soccer_http.py \
  tests/test_soccer_book_capture.py -q
```

Result: **250 passed**. `git diff --check` also passed.

Read-only live verification:

- On m1max, EPL `/events/keyset` with `limit=100` reproduced HTTP 406 and the
  `gzip_required` response below; `limit=50` returned HTTP 200 and 50 events.
- The fixed local soccer client fetched 50 events and a next cursor.
- The fixed NFL client read offsets 0 and 50 successfully (41 and 0 events).
- The fixed NBA client read offsets 0 and 50 successfully (50 and 10 events),
  confirming that the second page remains accessible.
- All three deployed source files matched the pre-fix local code; the prepared
  deployment changes only their Gamma page-size definitions and paging logic.

The deployment handoff is under
`data/incident-20261112-gamma-406/`: `preflight.json` (read-only host snapshots and
source hashes), `api-check.json`, before/after source files, and `deploy.py`.
It checks expected source hashes and service arguments, preserves old files and
manifests, updates existing deployment pins, and requests a graceful SIGTERM of
the NFL and NBA primary recorders. Soccer's immutable run manifest also pins the
source hash: its primary job was gracefully unloaded, its previous recording root
archived intact, then the same job configuration was loaded to create a fresh
root at the normal live path. Rules and score workers were unchanged, and no
recordings were deleted.

Automatic approval review initially blocked the deployment under the ops
read-only policy. The user then explicitly approved the deployment and restarts
with “go”. Deployment and restarts completed between **18:34:47 and 18:34:50 UTC**.
The earlier blocked attempt made no remote changes.

### Post-deployment verification

| Recorder | PID | Discovery completed | Recording check |
|---|---|---|---|
| soccer | 46934 | 83 matches at 18:35:23 UTC | market websocket connected with 6 tokens; market data and score polls writing |
| NFL | 46944 | 46 games at 18:34:57 UTC | seven current games mapped to ESPN; book files growing (~10.8 MB at final check), 49 successful summary polls |
| NBA | 46950 | 150 games at 18:34:59 UTC | IND–PHI mapped to ESPN; book file growing (~1.7 MB at final check), 7 successful summary polls |

As of **18:36:25 UTC**, every job was running with the expected new PID and source
hash. There were **zero new HTTP 406 or Gamma discovery errors** in the new
sessions, and no soccer metadata-maintenance errors. NFL/NBA previous sessions
recorded graceful `session_stop` markers and their deployment manifests pin the
new source hashes. Rules hashes were preserved for NFL/NBA; soccer's old and new
run manifests match in every field except the expected code hash.

Soccer's former primary recording root is preserved on m1max at:

```text
/Users/leon/services/pm-soccer/recordings/primary-before-gamma-page50-20261115T183447Z
```

Each service has rollback sources and a deployment receipt under
`~/services/pm-<sport>/deployments/gamma-page50-20261115T183447Z/`.
Local deployment output is `data/incident-20261112-gamma-406/deploy-result.jsonl`;
`verification.json` records the first successful discovery checks. NBA's omission
from the separate ops inventory is still a follow-up, not a discovery failure.
Historical collection gaps cannot be repaired by this fix.

## Summary

Since 2026-11-12 ~12:40 UTC, Gamma answers HTTP 406 to `/events` and `/events/keyset` requests that ask for
more than 50 results without `Accept-Encoding: gzip`. The soccer, NFL and NBA dry recorders on `m1max` all
page with `limit=100` through plain `urllib`, which sends no such header. Their market discovery has failed
on every attempt since then. The processes stay up, websockets and score polling keep running, and
already-subscribed markets keep recording; new markets are not found.

## Evidence

Gamma's own error body (any User-Agent):

```
{"error":"gzip_required","hint":"send the header Accept-Encoding: gzip. /events and /events/keyset pages with limit above 50 are served compressed only."}
```

Requests tested 2026-11-15 from the ops Mac:

| Request | No gzip header | `Accept-Encoding: gzip` |
|---|---|---|
| `/events/keyset?tag_slug=epl&closed=false&limit=100` | 406 | 200 |
| `/events/keyset?tag_slug=epl&closed=false&limit=50` | 200 | — |
| `/events?tag_id=450&closed=false&limit=100` | 406 | 200 |
| `/events?tag_id=450&closed=false&limit=50` | 200 | — |
| `/events/keyset?slug=epl` (slug lookup, no `limit`) | 200 | — |

First error and daily counts on `m1max`:

| Recorder | Service | First 406 (UTC) | Errors per day | Where |
|---|---|---|---|---|
| soccer | `com.leon.pm-soccer-primary` | 2026-11-12 13:01:17 | 2,262 / 2,861 / 2,860 / 1,229 (11-12 … 11-15, PST dates, to 10:13) | `~/services/pm-soccer/logs/primary.stderr.log`, "Metadata maintenance failed", retry every 30 s |
| NFL | `com.leon.pm-nfl-primary` | 2026-11-12 12:40:37 | 677 / 1,433 / 1,433 / 1,093 (11-12 … 11-15 UTC) | health `*.jsonl`, `kind=poll_error`, `source=gamma_discovery` |
| NBA | `com.leon.pm-nba-primary` | 2026-11-12 13:25:08 | 632 / 1,433 / 1,433 / 1,093 (11-12 … 11-15 UTC) | same as NFL |

Zero errors of this kind on 11-11 and earlier for all three. NBA `games_subscribed` in the daily health
line stayed at 2 from 11-12 to 11-14; NFL was 0 every day from 11-09 to 11-14.

## Affected code

| File | Call |
|---|---|
| `pm_soccer_dryrun/sources.py:145–148` | `GammaClient.discover()`: `/events/keyset`, `limit=100`, `urllib` with only a User-Agent header (`get()` at line 134) |
| `pm_nfl_dryrun/sources.py:76–77` | `/events`, `limit=100`, offset paging |
| `pm_nba_dryrun/sources.py:76–77` | same as NFL |

Not affected:
- `pm_metadata/fetcher.py` (`PAGE_LIMIT = 100`) uses `httpx`, which sends `Accept-Encoding: gzip` and
  decodes the reply by default.
- Slug lookups (`collect_pm_btcupdown.py:332`, `collect_pm_dual.py:83`, `fetch_pm_trades.py:30`,
  `pm_shock_signal/scripts/resolve_outcomes.py:35`) pass no `limit`; tested 200 without gzip.
- `pm_soccer_dryrun/service.py:120` (`/events/<id>`) fetches one event.

## Suggested fix

**Option 1 (suggested): page with `limit=50`.** Smallest change; discovery makes twice as many requests.
- `pm_soccer_dryrun/sources.py:145`: `limit=100` → `limit=50`.
- `pm_nfl_dryrun/sources.py` and `pm_nba_dryrun/sources.py`: change all three uses of 100 together,
  best as one page-size constant: `limit=100` (line 77), `if len(events) < 100: break` (line 89) and
  `offset += 100` (line 91). Changing only `limit` would stop after the first page of 50 and silently
  miss the rest.
- Tests that pin the old value: `tests/test_nfl_dryrun.py:174` and `tests/test_nba_dryrun.py:173`
  (`p["limit"] == 100`).

**Option 2: keep `limit=100` and accept gzip.** Send `Accept-Encoding: gzip` and decompress when the reply
has `Content-Encoding: gzip` (`urllib` does neither). A few lines in each `get()`. Fewer requests, but more
code in three clients.

Either way, add a test that the discovery request never asks for more than 50 results without gzip, so a
later edit does not bring the 406 back.

## Deploy notes for whoever makes the change

- `pm_nfl_dryrun/` is not tracked in git (`git status` shows it untracked); commit it with the fix or the
  m1max copy cannot be traced to a commit.
- `m1max:~/services/pm-nfl/deployment_sha256.txt` pins the deployed files. Follow each recorder's README
  (`pm_soccer_dryrun/README.md` § Deployment and tests; `pm_nfl_dryrun/README.md`,
  `pm_nba_dryrun/README.md`) to redeploy and restart the LaunchAgents.
- After restart, check: no new `gamma_discovery` 406 in the health files, no "Metadata maintenance
  failed" in the soccer log, and `games_subscribed` / soccer discovery picking up new events.
- The NBA recorder runs on `m1max` but is not in the ops inventory (`ops/RUNBOOK.md`), so the ops daily
  check does not cover it.
