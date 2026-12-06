"""Frozen rules and code hash per run, fresh session per process, hourly gzip raw files and small JSONL side files."""
from __future__ import annotations

import contextlib
import fcntl
import gzip
import hashlib
import json
import re
import socket
import sys
import time
import uuid
import zlib
from datetime import datetime, timezone
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent
CHANNELS = {"orderbook_delta", "trade", "ticker"}
POSITIVE = ("window_s", "pre_open_s","post_close_s", "discovery_s", "lookahead_s", "settle_poll_s", "settle_give_up_h")


def now_ms():
    return time.time_ns() // 1_000_000


def utc(ms, fmt):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime(fmt)


def validate_rules(r):
    if not isinstance(r, dict) or r.get("schema_version") != 1:
        raise ValueError("rules must be an object with schema_version 1")
    if not r.get("series") or not all(isinstance(s, str) and re.fullmatch(r"KX[A-Z0-9]+", s) for s in r["series"]):
        raise ValueError("series must be a non-empty list of KX… series tickers")
    ch = r.get("channels")
    if not isinstance(ch, list) or "orderbook_delta" not in ch or not set(ch) <= CHANNELS:
        raise ValueError(f"channels must include orderbook_delta and be a subset of {sorted(CHANNELS)}")
    for k in POSITIVE:
        if not isinstance(r.get(k), (int, float)) or isinstance(r.get(k), bool) or r[k] <= 0:
            raise ValueError(f"missing or non-positive rule: {k}")
    if r["lookahead_s"] < r["window_s"] + r["pre_open_s"] + r["discovery_s"]:
        raise ValueError("lookahead_s < window_s + pre_open_s + discovery_s: the next market would be found too late")
    json.dumps(r, allow_nan=False)


def code_sha256():
    h = hashlib.sha256()
    for p in sorted(PACKAGE.glob("*.py")):
        h.update(p.name.encode() + b"\0" + p.read_bytes())
    return h.hexdigest()


@contextlib.contextmanager
def process_lock(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".kalshi.lock").open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"another recorder owns {root}") from exc
        yield


class Store:
    """raw/<series>/<date>/<HH>.jsonl.gz: one line per websocket message, {"recv_ms", "market", "msg": <message as received>}.
    Files are keyed by the UTC hour of recv_ms, flushed (zlib sync flush) by flush() and closed after 120 s idle."""

    def __init__(self, root):
        self.root = Path(root)
        self.files = {}                                    # path -> [GzipFile, last write ms]

    def raw(self, series, recv, market, text):
        p = self.root / "raw" / series / utc(recv, "%Y-%m-%d") / f"{utc(recv, '%H')}.jsonl.gz"
        h = self.files.get(p)
        if h is None:
            p.parent.mkdir(parents=True, exist_ok=True)
            h = self.files[p] = [gzip.open(p, "ab", compresslevel=5), recv]
        h[0].write(f'{{"recv_ms":{recv},"market":"{market}","msg":{text.replace(chr(10), " ")}}}\n'.encode())
        h[1] = recv

    def append(self, kind, row):
        p = self.root / kind / f"{utc(row['recv_ms'], '%Y-%m-%d')}.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a") as f:
            f.write(json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n")

    def flush(self, ms):
        for p, h in list(self.files.items()):
            if ms - h[1] > 120_000:
                h[0].close()
                del self.files[p]
            else:
                h[0].flush()

    def close(self):
        for h in self.files.values():
            h[0].close()
        self.files.clear()


def read_raw(path):
    """Lines of a raw file, also while it is still open (no gzip trailer yet) or after a crash; several gzip members
    (one per reopen) are joined; a cut last line is dropped."""
    data, out = Path(path).read_bytes(), b""
    while data:
        d = zlib.decompressobj(31)
        out += d.decompress(data)
        data = d.unused_data
        if not d.eof:
            break
    lines = out.decode().split("\n")
    return [json.loads(l) for l in lines[:-1]]


def open_session(root, run_id, rules_path):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", run_id):
        raise ValueError("run-id must be a plain directory name")
    raw = Path(rules_path).read_bytes()
    rules = json.loads(raw)
    validate_rules(rules)
    digest, code = hashlib.sha256(raw).hexdigest(), code_sha256()
    run = Path(root).resolve() / run_id
    run.mkdir(parents=True, exist_ok=True)
    frozen = run / "rules.json"
    if frozen.exists():
        manifest = json.loads((run / "run.json").read_bytes())
        if frozen.read_bytes() != raw or manifest.get("rules_sha256") != digest:
            raise ValueError("rules changed: choose a new run-id; runs must never be pooled")
        if manifest.get("code_sha256") != code:
            raise ValueError("code changed: choose a new run-id; runs must never be pooled")
    else:
        if any(run.iterdir()):
            raise ValueError("existing run has no frozen rules")
        frozen.write_bytes(raw)
    session_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:12]
    session = run / "sessions" / session_id
    session.mkdir(parents=True)
    meta = {"run_id": run_id, "session_id": session_id, "started_ms": now_ms(), "rules_sha256": digest, "code_sha256": code,
            "host": socket.gethostname(), "python": sys.version, "mode": "record_only", "schema_version": 1}
    if not (run / "run.json").exists():
        (run / "run.json").write_text(json.dumps(meta, indent=2) + "\n")
    (session / "run.json").write_text(json.dumps(meta, indent=2) + "\n")
    return Store(session), rules, meta
