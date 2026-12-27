"""Publish only the prepared chronological batches of SmartEnergy AI."""

import argparse
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
import time


def publish(source, inbox):
    payload = source.read_bytes()
    destination = inbox / source.name
    # A hidden staging name on the same filesystem is invisible to Spark.
    staging_path = None
    try:
        with NamedTemporaryFile(dir=inbox, prefix=".replay-", delete=False) as staging:
            staging_path = Path(staging.name)
            staging.write(payload)
            staging.flush()
            os.fsync(staging.fileno())
        # Atomic publication without replacing an existing input or its mtime.
        try:
            os.link(staging_path, destination)
        except FileExistsError:
            if destination.read_bytes() != payload:
                raise ValueError(f"Le lot existant diffère de la source : {destination}")
            return False
        return True
    finally:
        if staging_path is not None:
            staging_path.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, default=Path("/data/prepared"))
    parser.add_argument("--inbox", type=Path, default=Path("/data/inbox"))
    parser.add_argument("--first", type=int, default=1)
    parser.add_argument("--last", type=int, default=5)
    parser.add_argument("--interval", type=float, default=4.0)
    args = parser.parse_args()
    manifest = json.loads((args.prepared / "manifest.json").read_text(encoding="utf-8"))
    periods = manifest["replay_periods"]
    if not 1 <= args.first <= args.last <= len(periods) or args.interval < 0:
        parser.error("Plage de lots ou intervalle invalide.")

    args.inbox.mkdir(parents=True, exist_ok=True)
    for index in range(args.first, args.last + 1):
        source = args.prepared / "replay" / f"period-{index:02d}.jsonl"
        records = [json.loads(line) for line in source.read_text(encoding="utf-8").splitlines()]
        if len(records) != manifest["records_per_period"] or any(
            r["period"] != periods[index - 1] or r["period_order"] != index
            or r["period_type"] != "observation"
            or not re.fullmatch(r"r\d{2}", r["indicator_id"]) for r in records
        ) or len({r["indicator_id"] for r in records}) != len(records):
            raise ValueError(f"Lot préparé invalide : {source}")
        created = publish(source, args.inbox)
        print(json.dumps({"project": "SmartEnergy AI", "file": source.name,
                          "period": periods[index - 1], "input_rows": len(records),
                          "published": created}), flush=True)
        if created and index < args.last:
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
