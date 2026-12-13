"""
nih-reporter-harvest, stage 3 -- uploads the local dataset to the Hugging Face
dataset repo retrogradespace/nih-reporter-harvest and checks every file
against the Hub's own hash. 6_ runs it after each successful weekly refresh;
it can also be run by hand at any time.

Uploads (see _offsite.py for the full list):
    data/nih_harvester.db                     -> nih_harvester.db
    data/raw/fy*.jsonl, fy*manifest.json      -> raw/
    data/weekly/*.manifest.json, delta_*.gz   -> weekly/
    src/dataset_card.md, filled in            -> README.md
Only raw/ and weekly/ files whose content differs from the Hub's copy are
sent. The database goes up every week; with hf_xet installed only its
changed chunks are transferred. Files no longer on this machine (raw/ after
9_offload_local.py) are left as they are on the Hub, never deleted there.

Before the database goes up it's checkpointed and switched from WAL to
DELETE journal mode, so the published file is self-contained: no -wal/-shm
sidecars, and it opens read-only in any SQLite build (Apple's
/usr/bin/sqlite3 can't open a WAL db read-only once its -wal file is gone).
_sqlite_landing.connect() switches it back to WAL on the next local write.

The dataset card's figures come from the database: the run it's current
through, the current record count and fiscal years, and a History row per
nih_refresh_runs row. Current records per run are a running total from the
initial harvest (+ new - removed); nothing is uploaded if that total doesn't
equal the database's current count.

Every run writes logs/hf_upload_<local time>.log, ending "exit=<code>". The
Utah pipeline's _national_db.py won't read the database while the newest
such log has no exit= line, because the prep step writes to it.

Exit 0 when every local file matches the Hub; 1 otherwise (a failed check,
upload or prep). Nothing goes up if the prep or the card check fails.

Credentials: HF_TOKEN in ~/.config/nih_harvester/hf.env, outside the repo.
The repo is created private if it doesn't exist; making it public is done on
huggingface.co, not here.

Usage:
    ../.venv/bin/python3 3_upload_to_huggingface.py                # upload what changed, then check
    ../.venv/bin/python3 3_upload_to_huggingface.py --verify-only  # check only, upload nothing
"""

import argparse
import sqlite3
import sys
import traceback
from datetime import datetime
from string import Template

from _offsite import (BASE, DB_PATH, LOG_DIR, REPO_ID, REPO_TYPE, HashCache, backup_files,
                      hf_api, hf_matches, hf_remote_files)

CARD_TEMPLATE = BASE / "dataset_card.md"

# The initial harvest (stages 1, 1b, 1c), loaded 2026-10-18; every later
# current count is this plus each run's new minus removed.
INITIAL_LOAD = ("Initial harvest (stages 1, 1b, 1c)", "2026-10-18", 2_983_341)


def prepare_db_for_upload(db_path):
    """Fold the WAL into the main file and leave it in DELETE journal mode.

    Aborts (rather than uploading a partial or WAL-dependent file) if
    another process still has the db open, or if quick_check fails.
    """
    conn = sqlite3.connect(db_path)
    try:
        busy, _, _ = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if busy:
            raise SystemExit(f"{db_path.name} is in use by another process (checkpoint blocked) -- close it and rerun.")
        mode = conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
        if mode != "delete":
            raise SystemExit(f"Could not switch {db_path.name} to DELETE journal mode (still '{mode}') -- is it open elsewhere?")
        print(f"Running quick_check on {db_path.name} (a few minutes at full size)...")
        result = conn.execute("PRAGMA quick_check").fetchone()[0]
        if result != "ok":
            raise SystemExit(f"quick_check failed on {db_path.name}: {result}")
    except sqlite3.OperationalError as e:
        raise SystemExit(f"Could not prepare {db_path.name} for upload: {e}")
    finally:
        conn.close()

    for suffix in ("-wal", "-shm"):
        sidecar = db_path.with_name(db_path.name + suffix)
        if sidecar.exists():
            raise SystemExit(f"{sidecar.name} still present after switching to DELETE mode -- is the db open elsewhere?")
    print(f"  {db_path.name} checkpointed, DELETE journal mode, quick_check ok")


def build_card(db_path):
    """The dataset card, filled in from the database (read-only)."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        current, first_fy, last_fy, years = conn.execute(
            "SELECT count(*), min(fiscal_year), max(fiscal_year), count(DISTINCT fiscal_year) "
            "FROM nih_raw_projects WHERE is_current = 1").fetchone()
        runs = conn.execute("SELECT run_id, substr(loaded_at, 1, 10), new_count, changed_count, removed_count "
                            "FROM nih_refresh_runs ORDER BY run_id").fetchall()
    finally:
        conn.close()
    if not runs:
        raise SystemExit("nih_refresh_runs is empty; nothing uploaded.")

    label, day, running = INITIAL_LOAD
    rows = [f"| {label} | {day} | {running:,} | | | {running:,} |"]
    for run_id, loaded, new, changed, removed in runs:
        running += new - removed
        rows.append(f"| Weekly refresh `{run_id}` | {loaded} | {new:,} | {changed:,} | {removed:,} | {running:,} |")
    if running != current:
        raise SystemExit(f"Card check failed: the running total from nih_refresh_runs is {running:,}, but the "
                         f"database has {current:,} current records. Nothing uploaded.")

    return Template(CARD_TEMPLATE.read_text()).substitute(
        current_records=f"{current:,}", fiscal_year_count=years, first_fy=first_fy, last_fy=last_fy,
        as_of_run=runs[-1][0], history_rows="\n".join(rows),
        db_gb=round(db_path.stat().st_size / 1e9))


def mismatches(api, cache, with_db):
    """[(local, repo path)] whose content differs from the Hub's copy, each printed."""
    remote = hf_remote_files(api)
    files = backup_files() + ([(DB_PATH, DB_PATH.name)] if with_db else [])
    bad = [(local, path) for local, path in files if not hf_matches(remote, path, local, cache)]
    for local, path in bad:
        print(f"  differs from the Hub: {path}" + ("" if path in remote else " (not on the Hub)"))
    return bad


def upload(api, cache, card):
    from huggingface_hub import CommitOperationAdd

    api.create_repo(repo_id=REPO_ID, repo_type=REPO_TYPE, private=True, exist_ok=True)

    print("Comparing raw/ and weekly/ with the Hub (hashing new or changed local files)...")
    pending = mismatches(api, cache, with_db=False)
    if pending:
        gb = sum(local.stat().st_size for local, _ in pending) / 1e9
        print(f"Uploading {len(pending)} file(s), {gb:.2f} GB...")
        api.create_commit(
            repo_id=REPO_ID, repo_type=REPO_TYPE,
            operations=[CommitOperationAdd(path_in_repo=path, path_or_fileobj=str(local)) for local, path in pending],
            commit_message=f"Add or update {len(pending)} raw/weekly file(s)")
        print("  done")
    else:
        print("  raw/ and weekly/ already match the Hub.")

    print(f"Uploading {DB_PATH.name} ({DB_PATH.stat().st_size / 1e9:.2f} GB; only changed chunks are sent)...")
    api.upload_file(path_or_fileobj=str(DB_PATH), path_in_repo=DB_PATH.name,
                    repo_id=REPO_ID, repo_type=REPO_TYPE, commit_message="Update database")
    print("  done")

    api.upload_file(path_or_fileobj=card.encode(), path_in_repo="README.md",
                    repo_id=REPO_ID, repo_type=REPO_TYPE, commit_message="Update dataset card")
    print("Uploaded dataset card (README.md)")


def run(verify_only):
    if not DB_PATH.exists():
        raise SystemExit(f"{DB_PATH} not found.")
    cache = HashCache()
    try:
        api = hf_api()
        if not verify_only:
            # Before anything touches the network, so a failed check uploads nothing.
            prepare_db_for_upload(DB_PATH)
            card = build_card(DB_PATH)
            upload(api, cache, card)

        print("Checking every local file against the Hub's hash (the database takes a few minutes)...")
        bad = mismatches(api, cache, with_db=True)
    finally:
        cache.save()
    if bad:
        print(f"FAILED: {len(bad)} file(s) don't match the Hub.")
        return 1
    print(f"All {len(backup_files()) + 1} local files match the Hub: https://huggingface.co/datasets/{REPO_ID}")
    return 0


class Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)
            st.flush()

    def flush(self):
        for st in self.streams:
            st.flush()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify-only", action="store_true", help="check the Hub against local files; upload nothing")
    args = parser.parse_args()

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = LOG_DIR / f"hf_upload_{datetime.now().strftime('%Y-%m-%dT%H%M%S')}.log"
    with log_path.open("a") as log:
        out, err = sys.stdout, sys.stderr
        sys.stdout, sys.stderr = Tee(out, log), Tee(err, log)
        code = 1
        try:
            print(f"started {datetime.now():%Y-%m-%d %H:%M:%S}" + (" (verify only)" if args.verify_only else ""))
            code = run(args.verify_only)
        except SystemExit as e:
            if isinstance(e.code, str):
                print(e.code)
            code = e.code if isinstance(e.code, int) else 1
        except Exception:  # logged, so the exit= line below is always written
            traceback.print_exc()
            code = 1
        finally:
            print(f"exit={code} finished {datetime.now():%Y-%m-%d %H:%M:%S}")
            sys.stdout, sys.stderr = out, err
    sys.exit(code)


if __name__ == "__main__":
    main()
