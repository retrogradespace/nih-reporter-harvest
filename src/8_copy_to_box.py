"""
nih-reporter-harvest, stage 8 -- copies raw/ and weekly/ to a Box Drive folder,
a second off-machine copy beside Hugging Face. Optional: it does nothing
unless ~/.config/nih_harvester/backup.env sets BOX_BACKUP_DIR (no quotes):

    BOX_BACKUP_DIR=~/Library/CloudStorage/Box-Box/NIH_Backup/National

The folder must already exist; nothing above it is created, so a signed-out
Box Drive fails instead of quietly filling an unsynced folder. Inside it
the files go to raw/ and weekly/, as on Hugging Face (_offsite.py lists
them). The database is not copied: it is ~35 GB, changes every week, and
Box Drive would hold a second local copy of it until each upload finished.
Hugging Face has it.

Each file is copied as <name>.partial, read back, and renamed only when its
sha256 matches the local file; its sha256 and size then go into the hash
list (data/state/box_verified.json). A file already in Box with the same
sha256 is left alone; one with different content stops the run for that
file (moved aside by hand, not overwritten). Nothing in Box is ever deleted.

Files Box Drive has made online-only aren't read (that would download them,
and Box Drive refuses it to launchd): they pass when the size matches and
the hash list has the local file's sha256 (_offsite.py, "Checks"). One with
no hash-list entry is reported as not checked, which doesn't fail the run;
9_offload_local.py won't delete its local file until it is checked. To check
them, run by hand from Terminal with --verify-online, which downloads each
one through Box Drive (they take disk until Box Drive evicts them again).

The check reads through Box Drive, which serves its local cache: it proves
the copy is intact, not that Box Drive has finished uploading. Box Drive's
menu-bar icon shows when uploads are done; 9_offload_local.py also needs
the Hugging Face copy before it deletes anything locally.

When run by launchd, writing under ~/Library/CloudStorage needs Full Disk
Access for the real Python binary (README, "Off-machine copies").

Exit 0 when every file is in Box and matches or is not checked (or Box
isn't set up), 1 if any copy failed or differs.

Usage:
    ../.venv/bin/python3 8_copy_to_box.py [--verify-online]
"""

import argparse
import shutil
import sys

from _offsite import BoxHashList, HashCache, backup_files, box_check, box_dir, sha256_file


def copy_all(dest_root, cache, hashes, read_online=False):
    """Returns the number of files that failed."""
    failed = copied = present = listed = 0
    unchecked = []
    for local, rel in backup_files():
        dest = dest_root / rel
        want = cache.sha256(local)
        try:
            status = box_check(dest, rel, local, want, hashes, read_online)
            if status == "match":
                present += 1
                continue
            if status == "listed":
                listed += 1
                continue
            if status == "unchecked":
                unchecked.append(rel)
                continue
            if status == "different":
                print(f"  {rel}: already in Box with DIFFERENT content -- move it aside by hand, then rerun.")
                failed += 1
                continue
            dest.parent.mkdir(exist_ok=True)
            partial = dest.with_name(dest.name + ".partial")
            shutil.copyfile(local, partial)
            if sha256_file(partial) != want:
                print(f"  {rel}: copy doesn't match its sha256; left as {partial.name}.")
                failed += 1
                continue
            partial.rename(dest)
            hashes.note(rel, want, local.stat().st_size)
            copied += 1
            print(f"  copied {rel} ({local.stat().st_size / 1e6:,.1f} MB), verified")
        except OSError as e:
            print(f"  {rel}: {e}")
            failed += 1
    if unchecked:
        print(f"  {len(unchecked)} online-only file(s) have the right size but aren't in the hash list, so "
              f"their content isn't checked (e.g. {unchecked[0]}). Run 8_copy_to_box.py --verify-online "
              f"by hand to check them.")
    print(f"Box: {copied} copied, {present} already there and verified, {listed} online-only and matched "
          f"by hash list and size, {len(unchecked)} online-only and not checked, {failed} failed.")
    return failed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify-online", action="store_true",
                        help="also read online-only Box files (downloads them; run by hand, not from launchd)")
    args = parser.parse_args()
    dest_root = box_dir()
    if dest_root is None:
        print("BOX_BACKUP_DIR isn't set in ~/.config/nih_harvester/backup.env; no Box copy made.")
        return 0
    if not dest_root.is_dir():
        print(f"Box folder {dest_root} doesn't exist (is Box Drive running and signed in?); no copy made.")
        return 1
    print(f"Copying raw/ and weekly/ to {dest_root} ...")
    cache = HashCache()
    hashes = BoxHashList()
    try:
        failed = copy_all(dest_root, cache, hashes, args.verify_online)
    finally:
        cache.save()
        hashes.save()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
