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
sha256 matches the local file. A file already in Box with the same sha256 is
left alone; one with different content stops the run for that file (moved
aside by hand, not overwritten). Nothing in Box is ever deleted.

The check reads through Box Drive, which serves its local cache: it proves
the copy is intact, not that Box Drive has finished uploading. Box Drive's
menu-bar icon shows when uploads are done; 9_offload_local.py also needs
the Hugging Face copy before it deletes anything locally.

When run by launchd, writing under ~/Library/CloudStorage needs Full Disk
Access for the real Python binary (README, "Off-machine copies").

Exit 0 when every file is in Box and matches (or Box isn't set up), 1 if
any copy failed.

Usage:
    ../.venv/bin/python3 8_copy_to_box.py
"""

import shutil
import sys

from _offsite import HashCache, backup_files, box_dir, sha256_file


def copy_all(dest_root, cache):
    """Returns the number of files that failed."""
    failed = copied = present = 0
    for local, rel in backup_files():
        dest = dest_root / rel
        want = cache.sha256(local)
        try:
            if dest.exists():
                if sha256_file(dest) == want:
                    present += 1
                    continue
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
            copied += 1
            print(f"  copied {rel} ({local.stat().st_size / 1e6:,.1f} MB), verified")
        except OSError as e:
            print(f"  {rel}: {e}")
            failed += 1
    print(f"Box: {copied} copied, {present} already there and verified, {failed} failed.")
    return failed


def main():
    dest_root = box_dir()
    if dest_root is None:
        print("BOX_BACKUP_DIR isn't set in ~/.config/nih_harvester/backup.env; no Box copy made.")
        return 0
    if not dest_root.is_dir():
        print(f"Box folder {dest_root} doesn't exist (is Box Drive running and signed in?); no copy made.")
        return 1
    print(f"Copying raw/ and weekly/ to {dest_root} ...")
    cache = HashCache()
    try:
        failed = copy_all(dest_root, cache)
    finally:
        cache.save()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
