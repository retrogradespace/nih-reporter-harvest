"""
Shared pieces for the off-machine copies: 3_upload_to_huggingface.py (Hugging
Face), 8_copy_to_box.py (a Box Drive folder, optional) and 9_offload_local.py
(deletes local files once both copies are checked).

What leaves this machine, and where it goes on Hugging Face and in Box:

    data/nih_harvester.db                     HF only (one file, ~35 GB; too
                                              large to copy through Box Drive
                                              every week)
    data/raw/fy*.jsonl, fy*manifest.json      raw/     (initial harvest; never changes)
    data/weekly/*.manifest.json               weekly/  (one per pull)
    data/weekly/delta_*.jsonl.gz              weekly/  (one per load)

Settings live outside the repo, in ~/.config/nih_harvester/:
    hf.env       HF_TOKEN=...                 (3_)
    backup.env   BOX_BACKUP_DIR=<folder>      (8_, 9_; optional. No quotes.)

Checks: a Hugging Face file is checked against the server's own hash (the
LFS sha256 for large files, the git blob sha1 for small ones), not against
what was sent. A Box file is checked by reading it back through Box Drive,
which reads its local cache: that proves the copy is intact, not that Box
Drive has finished uploading it. Each Box file that passes that read-back
goes into a hash list, data/state/box_verified.json ({path in Box: sha256,
size}).

Box Drive later evicts files to online-only (macOS marks them "dataless").
Reading one means downloading it, and Box Drive refuses that to a launchd
job ("[Errno 11] Resource deadlock avoided"). So an online-only Box file is
not read: it matches when its size equals the local file's and the hash
list has it with the local file's sha256. Online-only with no entry in the
list is "not checked" (8_copy_to_box.py --verify-online, run by hand from
Terminal, downloads and checks them). A different size is "different"
either way.

Local sha256s are cached in data/state/offsite_hashes.json by (size, mtime),
so the 20 GB of raw files aren't re-read every week.
"""

import hashlib
import json
import os
import stat
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("NIH_HARVEST_DATA_DIR") or BASE.parent / "data")
LOG_DIR = Path(os.environ.get("NIH_HARVEST_LOG_DIR") or BASE.parent / "logs")
CONFIG_DIR = Path(os.environ.get("NIH_HARVEST_CONFIG_DIR") or Path.home() / ".config" / "nih_harvester")
RAW_DIR = DATA_DIR / "raw"
WEEKLY_DIR = DATA_DIR / "weekly"
DB_PATH = DATA_DIR / "nih_harvester.db"
HASH_CACHE = DATA_DIR / "state" / "offsite_hashes.json"
BOX_VERIFIED = DATA_DIR / "state" / "box_verified.json"
PULL_HINTS = DATA_DIR / "state" / "pull_hints.json"

REPO_ID = "retrogradespace/nih-reporter-harvest"
REPO_TYPE = "dataset"

# Weekly delta files kept locally by 9_offload_local.py, newest first.
KEEP_LOCAL_DELTAS = 4


def load_env(path):
    env = {}
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        env[k.strip()] = v.strip()
    return env


def box_dir():
    """BOX_BACKUP_DIR from backup.env as a Path, or None when it isn't set."""
    path = CONFIG_DIR / "backup.env"
    if not path.exists():
        return None
    value = load_env(path).get("BOX_BACKUP_DIR")
    return Path(value).expanduser() if value else None


def backup_files():
    """[(local path, path in the copy)] for everything except the database,
    in a fixed order. Only files that exist locally are listed."""
    files = [(p, f"raw/{p.name}") for p in sorted(RAW_DIR.glob("fy*.jsonl"))]
    files += [(p, f"raw/{p.name}") for p in sorted(RAW_DIR.glob("fy*manifest.json"))]
    files += [(p, f"weekly/{p.name}") for p in sorted(WEEKLY_DIR.glob("*.manifest.json"))]
    files += [(p, f"weekly/{p.name}") for p in sorted(WEEKLY_DIR.glob("delta_*.jsonl.gz"))]
    return files


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def git_blob_sha1(path):
    """The id git (and the Hub) gives a small, non-LFS file."""
    h = hashlib.sha1()
    h.update(f"blob {Path(path).stat().st_size}\0".encode())
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class HashCache:
    """Local sha256s keyed by path, valid while size and mtime are unchanged."""

    def __init__(self, path=HASH_CACHE):
        self.path = path
        self.data = json.loads(path.read_text()) if path.exists() else {}

    def sha256(self, file):
        file = Path(file)
        st = file.stat()
        key = str(file.resolve())
        hit = self.data.get(key)
        if hit and hit["size"] == st.st_size and hit["mtime_ns"] == st.st_mtime_ns:
            return hit["sha256"]
        digest = sha256_file(file)
        self.data[key] = {"size": st.st_size, "mtime_ns": st.st_mtime_ns, "sha256": digest}
        return digest

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=1, sort_keys=True) + "\n")
        os.replace(tmp, self.path)


# macOS st_flags bit for a File Provider file whose content is online only.
SF_DATALESS = getattr(stat, "SF_DATALESS", 0x40000000)


def is_online_only(st):
    return bool(getattr(st, "st_flags", 0) & SF_DATALESS)


class BoxHashList:
    """sha256 and size of each Box file this machine has read back and verified,
    keyed by its path in the copy (raw/..., weekly/...)."""

    def __init__(self, path=BOX_VERIFIED):
        self.path = path
        self.data = json.loads(path.read_text()) if path.exists() else {}

    def note(self, rel, sha256, size):
        self.data[rel] = {"sha256": sha256, "size": size,
                          "verified_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=1, sort_keys=True) + "\n")
        os.replace(tmp, self.path)


def box_check(dest, rel, local, want, hashes, read_online=False):
    """Compares the Box copy dest with the local file (sha256 want). Returns:
      "missing"    not in Box
      "match"      read back and sha256 matches, or online-only with the same
                   size and a hash-list entry with the same sha256
      "listed"     same as match, but from the hash list (not read this time)
      "different"  size or sha256 differs
      "unchecked"  online-only, same size, no matching hash-list entry
    A read that matches is added to the hash list. read_online=True reads
    online-only files too (downloads them; fails under launchd)."""
    try:
        st = dest.stat()
    except FileNotFoundError:
        return "missing"
    size = Path(local).stat().st_size
    if st.st_size != size:
        return "different"
    if is_online_only(st) and not read_online:
        hit = hashes.data.get(rel)
        if hit and hit["sha256"] == want and hit["size"] == size:
            return "listed"
        return "unchecked"
    if sha256_file(dest) != want:
        return "different"
    hashes.note(rel, want, size)
    return "match"


def hf_api():
    """An HfApi with the token from hf.env (import kept here so 8_ and the tests don't need it)."""
    from huggingface_hub import HfApi
    env_file = CONFIG_DIR / "hf.env"
    if not env_file.exists():
        raise SystemExit(f"No hf.env at {env_file}. Create it with HF_TOKEN=... first.")
    return HfApi(token=load_env(env_file)["HF_TOKEN"])


def hf_remote_files(api):
    """{path in repo: (size, lfs sha256 or None, git blob id)} for every file on the Hub."""
    out = {}
    for item in api.list_repo_tree(REPO_ID, repo_type=REPO_TYPE, recursive=True, expand=True):
        if not hasattr(item, "size"):  # a folder
            continue
        lfs = getattr(item, "lfs", None)
        out[item.path] = (item.size, lfs.sha256 if lfs else None, item.blob_id)
    return out


def hf_matches(remote, repo_path, local, cache):
    """True when the Hub's copy of repo_path has the same content as the local file."""
    entry = remote.get(repo_path)
    if entry is None:
        return False
    size, lfs_sha256, blob_id = entry
    if size != Path(local).stat().st_size:
        return False
    if lfs_sha256:
        return lfs_sha256 == cache.sha256(local)
    return blob_id == git_blob_sha1(local)
