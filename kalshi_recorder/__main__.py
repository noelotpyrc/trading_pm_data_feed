"""CLI: validate rules, a timed smoke run, or the recorder."""
import argparse
import json
import logging
import signal
from pathlib import Path

from .service import Service, Signer
from .storage import open_session, process_lock, validate_rules


def main(argv=None):
    parser = argparse.ArgumentParser(description="Kalshi 15m crypto order-book recorder (signed websocket); no orders or signals")
    parser.add_argument("--rules", type=Path, required=True)
    parser.add_argument("--run-id")
    parser.add_argument("--data-dir", type=Path, default=Path("data/kalshi_recorder"))
    parser.add_argument("--key-dir", type=Path, default=Path("~/services/kalshi"), help="holds key_id and kalshi_key.pem")
    parser.add_argument("--check", action="store_true", help="validate rules without a session or the network")
    parser.add_argument("--seconds", type=int, help="stop after SECONDS (smoke run)")
    args = parser.parse_args(argv)
    try:
        validate_rules(json.loads(args.rules.read_bytes()))
    except (OSError, ValueError, TypeError) as exc:
        parser.error(str(exc))
    if args.check:
        print("Kalshi rules valid")
        return
    if not args.run_id:
        parser.error("--run-id is required to record")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with process_lock(args.data_dir):
        store, rules, meta = open_session(args.data_dir, args.run_id, args.rules)
        service = Service(store, rules, signer=Signer(args.key_dir))
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: service.stop.set())
        logging.info("Kalshi recording session %s", meta)
        service.run(args.seconds)


if __name__ == "__main__":
    main()
