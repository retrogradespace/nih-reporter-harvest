"""
nih-reporter-harvest, stage 9 -- frees disk by deleting local files that are
safely on Hugging Face AND in Box. Run by hand; it lists what it would
delete unless given --delete.

What can go:
    data/raw/fy*.jsonl              the initial harvest (~20 GB). Nothing in the
                                    weekly job reads them once
                                    data/state/pull_hints.json exists.
    data/weekly/delta_*.jsonl.gz    except the newest KEEP_LOCAL_DELTAS (4)
What always stays: the database, every manifest (6_ reads the weekly ones to
decide when a full sweep is due), the .done markers, data/state/.

A file is deleted only when all of these hold, checked just before deleting:
  * the Hugging Face copy matches (the Hub's own sha256 or git blob id);
  * the Box copy (BOX_BACKUP_DIR in ~/.config/nih_harvester/backup.env)
    exists and its sha256 matches: read back, or, for a file Box Drive has
    made online-only, the same size and an entry with that sha256 in the hash
    list 8_copy_to_box.py keeps (data/state/box_verified.json);
  * data/state/pull_hints.json exists;
  * no weekly refresh is running (logs/weekly_refresh.lock is free, and held
    while deleting so one can't start).
Anything that fails a check is kept and listed.

Box Drive caveat: the Box check reads Box Drive's local cache, so it can't
tell whether Box has finished uploading. Before --delete, check that Box
Drive's menu-bar icon shows no uploads in progress. The cached copies
themselves also take disk until Box Drive evicts them: in Finder, right-click
the Box folder and choose "Remove Download" to free that space.

Writes logs/offload_<local time>.log.

Usage:
    ../.venv/bin/python3 9_offload_local.py            # list what would be deleted
    ../.venv/bin/python3 9_offload_local.py --delete   # delete it
"""

import argparse
import fcntl
import sys
from datetime import datetime

from _offsite import (KEEP_LOCAL_DELTAS, LOG_DIR, PULL_HINTS, RAW_DIR, WEEKLY_DIR, BoxHashList,
                      HashCache, box_check, box_dir, hf_api, hf_matches, hf_remote_files)


def candidates():
    """[(local path, path in the copies)] that may be deleted if both copies match."""
    out = [(p, f"raw/{p.name}") for p in sorted(RAW_DIR.glob("fy*.jsonl"))]
    deltas = sorted(WEEKLY_DIR.glob("delta_*.jsonl.gz"))  # run ids sort by time
    out += [(p, f"weekly/{p.name}") for p in deltas[:-KEEP_LOCAL_DELTAS] if KEEP_LOCAL_DELTAS]
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--delete", action="store_true", help="delete the files that pass every check")
    args = parser.parse_args()

    if not PULL_HINTS.exists():
        raise SystemExit(f"{PULL_HINTS} is missing: the next weekly pull would rebuild it from raw/. Nothing deleted.")
    box = box_dir()
    if box is None or not box.is_dir():
        raise SystemExit("BOX_BACKUP_DIR isn't set in ~/.config/nih_harvester/backup.env, or the folder isn't "
                         "there (Box Drive signed out?). Nothing deleted.")

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    lock = (LOG_DIR / "weekly_refresh.lock").open("w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit("A weekly refresh is running (logs/weekly_refresh.lock is held). Nothing deleted.")

    log = (LOG_DIR / f"offload_{datetime.now():%Y-%m-%dT%H%M%S}.log").open("a")

    def say(msg):
        print(msg, flush=True)
        log.write(msg + "\n")
        log.flush()

    say(f"started {datetime.now():%Y-%m-%d %H:%M:%S}" + ("" if args.delete else " (list only)"))
    cache = HashCache()
    hashes = BoxHashList()
    box_reasons = {"missing": "not in Box", "different": "Box copy different",
                   "unchecked": "Box copy online-only and not in the hash list "
                                "(run 8_copy_to_box.py --verify-online)"}
    try:
        remote = hf_remote_files(hf_api())
        ok, kept = [], []
        for local, rel in candidates():
            reasons = []
            if not hf_matches(remote, rel, local, cache):
                reasons.append("Hugging Face copy missing or different")
            try:
                status = box_check(box / rel, rel, local, cache.sha256(local), hashes)
                if status in box_reasons:
                    reasons.append(box_reasons[status])
            except OSError as e:
                reasons.append(f"Box copy unreadable: {e}")
            (kept if reasons else ok).append((local, rel, reasons))
    finally:
        cache.save()
        hashes.save()

    gb = sum(local.stat().st_size for local, _, _ in ok) / 1e9
    say(f"\n{len(ok)} file(s), {gb:.2f} GB, are on Hugging Face and in Box:")
    for local, rel, _ in ok:
        say(f"  {rel}  {local.stat().st_size / 1e9:.2f} GB")
    if kept:
        say(f"\n{len(kept)} file(s) kept:")
        for _, rel, reasons in kept:
            say(f"  {rel}: {'; '.join(reasons)}")

    if not args.delete:
        say("\nNothing deleted (list only). Rerun with --delete.")
        return 0
    freed = 0
    for local, rel, _ in ok:
        size = local.stat().st_size
        local.unlink()
        freed += size
        say(f"deleted {rel}")
    say(f"\nDeleted {len(ok)} file(s), {freed / 1e9:.2f} GB. finished {datetime.now():%Y-%m-%d %H:%M:%S}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
