"""
Keeps data/nih_harvester.db compressed on disk between weekly runs.

The database is ~55 GB; zstd brings it to ~9 GB (2026-12-23: 55.29 GB ->
9.12 GB, 4 min to compress, 3.5 min to check). SQLite can't read the
compressed file, so:

    pack()    nih_harvester.db -> nih_harvester.db.zst (+ .zst.json)
    unpack()  nih_harvester.db.zst -> nih_harvester.db

pack() checkpoints the WAL and switches the database to DELETE journal mode
first (as 3_ does), so the compressed file is the whole database. It writes
nih_harvester.db.zst.partial, decompresses that to a stream and compares
its sha256 with the database's, and only then renames it and deletes the
database. unpack() decompresses to nih_harvester.db.partial, checks the
sha256 recorded by pack(), renames it and deletes the .zst. Either can be
killed at any point: the original stays until its replacement is checked.

Neither runs while the weekly job holds logs/weekly_refresh.lock. 6_ calls
unpack() itself (it already holds the lock); 10_pack_db.py takes the lock.

Needs the zstd command (Homebrew: brew install zstd).
"""

import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import threading
from datetime import datetime
from pathlib import Path

from _offsite import DB_PATH, LOG_DIR

ZST_PATH = DB_PATH.with_name(DB_PATH.name + ".zst")
META_PATH = ZST_PATH.with_name(ZST_PATH.name + ".json")
LOCK_FILE = LOG_DIR / "weekly_refresh.lock"  # the same lock 6_ holds
ZSTD_ARGS = ["-T0", "-6", "--long=27", "-q", "-f"]  # --long=27 is zstd's default decode window: no flag needed to restore
CHUNK = 8 * 1024 * 1024


class PackError(Exception):
    pass


def zstd():
    found = shutil.which("zstd") or next(
        (p for p in ("/opt/homebrew/bin/zstd", "/usr/local/bin/zstd") if os.path.exists(p)), None)
    if not found:
        raise PackError("zstd not found (brew install zstd)")
    return found


def partials(db=DB_PATH):
    """Leftovers of a pack or unpack that was killed: db.partial (~55 GB) or db.zst.partial (~9 GB)."""
    return [p for p in (db.with_name(db.name + ".partial"), db.with_name(db.name + ".zst.partial")) if p.exists()]


def clean_partials(db=DB_PATH, say=print):
    """Delete leftovers. Only call while holding the lock: an unfinished pack
    or unpack in another process would otherwise lose its output."""
    for p in partials(db):
        say(f"Removing {p.name} ({p.stat().st_size / 1e9:.2f} GB), left by an interrupted pack or unpack")
        p.unlink()


def state(db=DB_PATH):
    """'unpacked', 'packed', 'both' (an interrupted pack or unpack) or 'missing'."""
    zst = db.with_name(db.name + ".zst")
    return {(True, False): "unpacked", (False, True): "packed",
            (True, True): "both", (False, False): "missing"}[(db.exists(), zst.exists())]


def hold_lock():
    """The weekly job's lock, or PackError if a run holds it."""
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    f = LOCK_FILE.open("w")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        f.close()
        raise PackError("the weekly refresh is running (logs/weekly_refresh.lock is held)")
    return f


def _sha256_stream(stream):
    h = hashlib.sha256()
    size = 0
    while chunk := stream.read(CHUNK):
        h.update(chunk)
        size += len(chunk)
    return h.hexdigest(), size


def _sha256_file(path):
    with open(path, "rb") as f:
        return _sha256_stream(f)


def _decompressed_sha256(zst_path):
    proc = subprocess.Popen([zstd(), "-dc", "--long=27", str(zst_path)], stdout=subprocess.PIPE)
    digest, size = _sha256_stream(proc.stdout)
    if proc.wait() != 0:
        raise PackError(f"zstd could not decompress {zst_path.name}")
    return digest, size


def _checkpoint(db):
    """Fold any WAL into the file and switch to DELETE mode, so the file alone is the database."""
    conn = sqlite3.connect(db)
    try:
        busy, _, _ = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if busy:
            raise PackError(f"{db.name} is in use by another process (checkpoint blocked)")
        if conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0] != "delete":
            raise PackError(f"could not switch {db.name} to DELETE journal mode -- is it open elsewhere?")
    except sqlite3.OperationalError as e:
        raise PackError(f"could not checkpoint {db.name}: {e}")
    finally:
        conn.close()
    for suffix in ("-wal", "-shm", "-journal"):
        if db.with_name(db.name + suffix).exists():
            raise PackError(f"{db.name}{suffix} still present -- is the database open elsewhere?")


def pack(db=DB_PATH, say=print):
    """Compress db to db.zst, check it, then delete db. Caller holds the lock."""
    zst = db.with_name(db.name + ".zst")
    meta = zst.with_name(zst.name + ".json")
    partial = zst.with_name(zst.name + ".partial")
    if not db.exists():
        raise PackError(f"{db} not found")
    clean_partials(db, say)

    _checkpoint(db)
    st = db.stat()
    say(f"Packing {db.name} ({st.st_size / 1e9:.2f} GB)...")

    # Hash the database while zstd reads it.
    result = {}
    hasher = threading.Thread(target=lambda: result.update(sha=_sha256_file(db)))
    hasher.start()
    rc = subprocess.run([zstd(), *ZSTD_ARGS, str(db), "-o", str(partial)]).returncode
    hasher.join()
    if rc != 0:
        partial.unlink(missing_ok=True)
        raise PackError(f"zstd failed (exit {rc})")
    db_sha, db_size = result["sha"]
    if (st.st_size, st.st_mtime_ns) != ((s := db.stat()).st_size, s.st_mtime_ns) or db_size != st.st_size:
        partial.unlink(missing_ok=True)
        raise PackError(f"{db.name} changed while it was being compressed")

    say(f"  compressed to {partial.stat().st_size / 1e9:.2f} GB; checking it decompresses to the same file...")
    rt_sha, rt_size = _decompressed_sha256(partial)
    if (rt_sha, rt_size) != (db_sha, db_size):
        partial.unlink(missing_ok=True)
        raise PackError(f"round trip mismatch: {rt_sha} ({rt_size} bytes) vs {db_sha} ({db_size} bytes)")

    tmp = meta.with_suffix(".tmp")
    tmp.write_text(json.dumps({"db_sha256": db_sha, "db_size": db_size, "db_mtime_ns": st.st_mtime_ns,
                               "zst_size": partial.stat().st_size,
                               "packed_at": datetime.now().astimezone().isoformat(timespec="seconds")},
                              indent=1) + "\n")
    os.replace(tmp, meta)
    os.replace(partial, zst)
    db.unlink()
    say(f"  packed: {zst.name}, sha256 of the database {db_sha[:12]}..., {db.name} deleted")


def unpack(db=DB_PATH, say=print):
    """Restore db from db.zst, check it, then delete db.zst. Caller holds the lock.
    Does nothing if db is already there and no .zst is."""
    zst = db.with_name(db.name + ".zst")
    meta = zst.with_name(zst.name + ".json")
    partial = db.with_name(db.name + ".partial")
    s = state(db)
    if s == "unpacked":
        return
    if s == "missing":
        raise PackError(f"neither {db.name} nor {zst.name} is in {db.parent}")
    if s == "both":
        # pack() deletes db only after renaming the .zst into place, and unpack()
        # deletes the .zst only after renaming db into place: so db is always
        # complete here. Its .zst is a stale or finished copy; keep db.
        say(f"Both {db.name} and {zst.name} exist (an interrupted pack or unpack); keeping {db.name}.")
        zst.unlink()
        meta.unlink(missing_ok=True)
        return
    if not meta.exists():
        raise PackError(f"{meta.name} is missing: no sha256 to check {zst.name} against")
    clean_partials(db, say)
    want = json.loads(meta.read_text())

    say(f"Unpacking {zst.name} ({zst.stat().st_size / 1e9:.2f} GB -> {want['db_size'] / 1e9:.2f} GB)...")
    if shutil.disk_usage(db.parent).free < want["db_size"] + 2 * 1024**3:
        raise PackError(f"not enough free disk for {want['db_size'] / 1e9:.1f} GB plus 2 GB headroom")
    rc = subprocess.run([zstd(), "-d", "--long=27", "-q", "-f", str(zst), "-o", str(partial)]).returncode
    if rc != 0:
        partial.unlink(missing_ok=True)
        raise PackError(f"zstd failed (exit {rc})")
    got = _sha256_file(partial)
    if got != (want["db_sha256"], want["db_size"]):
        partial.unlink(missing_ok=True)
        raise PackError(f"unpacked file doesn't match: {got} vs {want['db_sha256']} ({want['db_size']} bytes)")
    os.utime(partial, ns=(want["db_mtime_ns"], want["db_mtime_ns"]))  # keeps 3_'s hash cache valid
    os.replace(partial, db)
    zst.unlink()
    meta.unlink()
    say(f"  unpacked {db.name}, sha256 checked")
