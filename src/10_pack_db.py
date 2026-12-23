"""
nih-reporter-harvest, stage 10 -- compresses data/nih_harvester.db between
weekly runs (~55 GB -> ~9 GB), or restores it. See _db_pack.py for how each
step is checked.

6_run_weekly_refresh.py restores the database itself at the start of a run,
so nothing needs to run this before the weekly job. Packing is not part of
6_: anything that reads the database after a run (a job watching
logs/last_success.json, say) has to finish first. Run this when those
readers are done, by hand or as the last step of the reader.

Refuses while the weekly job holds logs/weekly_refresh.lock.

Usage:
    ../.venv/bin/python3 10_pack_db.py            # pack (does nothing if already packed)
    ../.venv/bin/python3 10_pack_db.py --unpack   # restore, e.g. to query it
    ../.venv/bin/python3 10_pack_db.py --status
"""

import argparse
import sys

import _db_pack


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--unpack", action="store_true", help="restore nih_harvester.db from the .zst")
    group.add_argument("--status", action="store_true", help="print packed / unpacked / both / missing")
    args = parser.parse_args()

    if args.status:
        print(_db_pack.state())
        for p in _db_pack.partials():
            print(f"leftover: {p.name} ({p.stat().st_size / 1e9:.2f} GB) -- removed by the next pack or unpack")
        return
    try:
        lock = _db_pack.hold_lock()  # noqa: F841 -- held until exit
        if args.unpack:
            _db_pack.unpack()
        elif _db_pack.state() == "packed":
            print("Already packed; nothing to do.")
        else:
            _db_pack.pack()
    except _db_pack.PackError as e:
        sys.exit(f"!! {e}")


if __name__ == "__main__":
    main()
