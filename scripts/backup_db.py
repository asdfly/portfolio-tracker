"""SQLite database backup utility."""

import argparse
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import DATABASE_PATH, BACKUP_DIR
from data_loader import get_db_connection

# Hard upper bound on retained backups. Combined with the age rule, this prevents
# unbounded storage growth when backups are taken more frequently than max_age_days
# (production saw 15 copies / ~2.0GB). Tune here.
# 丹哥拍板的保留策略（2026-09-22）：data/backups/ 顶层只留最近 7 个（≈0.93GB），
# 由 10 下调为 7。仅改条数上限，与年龄判据取交集的 keep_min 保护逻辑不变。
MAX_BACKUP_COUNT = 7


def get_backup_dir() -> Path:
    """Get or create backup directory."""
    backup = Path(BACKUP_DIR)
    backup.mkdir(parents=True, exist_ok=True)
    return backup


def backup_database(db_path=None, backup_dir=None) -> Path:
    """Create a timestamped backup using SQLite online backup API."""
    db = Path(db_path or DATABASE_PATH)
    bak_dir = get_backup_dir() if backup_dir is None else Path(backup_dir)
    bak_dir.mkdir(parents=True, exist_ok=True)
    if not db.exists():
        raise FileNotFoundError(f"Database not found: {db}")
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_path = bak_dir / f"{db.stem}_{timestamp}.db"
    source = get_db_connection(db)
    dest = get_db_connection(backup_path)
    try:
        source.backup(dest)
    finally:
        source.close()
        dest.close()
    size_mb = backup_path.stat().st_size / (1024 * 1024)
    print(f"Backup created: {backup_path} ({size_mb:.1f} MB)")
    return backup_path


def cleanup_old_backups(backup_dir=None, max_age_days=7, keep_min=3):
    """Delete backup files older than max_age_days, keeping at least keep_min.

    In addition to the age rule, a hard cap (MAX_BACKUP_COUNT) ensures the total
    number of retained backups never exceeds N most-recent copies. keep_min is
    always honored: the count cap never deletes backups within the newest keep_min,
    and backups younger than max_age_days are only removed when over the count cap.
    """
    bak_dir = Path(backup_dir or BACKUP_DIR) if backup_dir else get_backup_dir()
    if not bak_dir.exists():
        return
    cutoff = datetime.now() - timedelta(days=max_age_days)
    # Newest first.
    backups = sorted(bak_dir.glob("*.db"), key=lambda p: p.stat().st_mtime, reverse=True)
    deleted = 0

    # Phase 1 — age-based deletion (newest keep_min always protected).
    for i, bp in enumerate(backups):
        if i < keep_min:
            continue
        mtime = datetime.fromtimestamp(bp.stat().st_mtime)
        if mtime < cutoff:
            bp.unlink()
            deleted += 1
            print(f"Deleted old backup (age): {bp.name}")

    # Phase 2 — count cap. Re-enumerate retained backups (newest first) and trim
    # the oldest extras down to MAX_BACKUP_COUNT, never deleting below keep_min.
    remaining = sorted(
        bak_dir.glob("*.db"), key=lambda p: p.stat().st_mtime, reverse=True
    )
    protected = set(remaining[:keep_min])
    excess = len(remaining) - MAX_BACKUP_COUNT
    for bp in reversed(remaining):  # oldest first
        if excess <= 0:
            break
        if bp in protected:
            continue
        bp.unlink()
        deleted += 1
        excess -= 1
        print(f"Deleted old backup (count cap): {bp.name}")

    retained = len(list(bak_dir.glob("*.db")))
    print(f"Cleanup: {deleted} old backups removed, {retained} retained")


# ---- Tag-suffixed DB backup governance (docs/handover/22_, 2026-12-21) ----------
# B1 rolling: portfolio.db.bak_<YYYYMMDD>_<HHMM>_<source>  (e.g. ..._akshare_sina)
# B2 event:   portfolio.db.<tag>_<YYYYMMDD>.bak            (e.g. .pre_c1_20261209.bak)
# B1 naming escapes glob("*.db") used by cleanup_old_backups -> unbounded growth.
# B1 is cleaned BY SOURCE GROUP (each group gets max_count/keep_min/age rule); B2 is
# identified only, never auto-deleted. A source whose chain has stopped ages out
# naturally to the keep_min floor (e.g. westock -> 3 retained).
B1_PREFIX = "portfolio.db.bak_"
B2_SUFFIX = ".bak"
B1_SOURCE_RE = re.compile(r"^portfolio\.db\.bak_\d{8}_\d{4}_(.+)$")
B1_MAX_COUNT = 7       # per source group, aligned with MAX_BACKUP_COUNT
B1_KEEP_MIN = 3        # newest N always protected within a source group
B1_MAX_AGE_DAYS = 7    # aligned with A-class age rule


def _classify_tag_backup(name: str):
    """Return 'B1' / 'B2' / None for a file name in the backup dir."""
    if name.endswith("-shm") or name.endswith("-wal"):
        return None
    if name.startswith(B1_PREFIX) and not name.endswith(B2_SUFFIX):
        return "B1"
    if name.endswith(B2_SUFFIX):
        return "B2"
    return None


def _b1_source(name: str) -> str:
    """Extract source token from a B1 name; 'unknown' if unparsable."""
    m = B1_SOURCE_RE.match(name)
    return m.group(1) if m else "unknown"


def compute_tag_backup_cleanup(backup_dir=None, max_count=B1_MAX_COUNT,
                               max_age_days=B1_MAX_AGE_DAYS, keep_min=B1_KEEP_MIN,
                               now=None):
    """Compute B1 cleanup plan BY SOURCE GROUP (pure, no deletion).

    Returns dict with per-source groups (all/delete/keep, deleted_by_age/count),
    flat 'delete_all'/'keep_all' lists, 'b2' (identified only), 'total_delete'.
    B2 event backups are never placed in any delete list.
    """
    bak_dir = Path(backup_dir or BACKUP_DIR) if backup_dir else get_backup_dir()
    result = {"b2": [], "groups": {}, "delete_all": [], "keep_all": [],
              "total_delete": 0}
    if not bak_dir.exists():
        return result
    cutoff = (now or datetime.now()) - timedelta(days=max_age_days)

    groups = {}
    for entry in bak_dir.iterdir():
        if not entry.is_file():
            continue
        cls = _classify_tag_backup(entry.name)
        if cls == "B2":
            result["b2"].append(entry)
        elif cls == "B1":
            groups.setdefault(_b1_source(entry.name), []).append(entry)
        # None -> ignored (A-class *.db, evidence anchors, companions, dirs)

    for src in sorted(groups):
        items = sorted(groups[src], key=lambda p: p.stat().st_mtime, reverse=True)
        keep = []
        delete = []
        deleted_by_age = deleted_by_count = 0
        # Phase 1 — age rule, newest keep_min always protected.
        for i, p in enumerate(items):
            if i < keep_min:
                keep.append(p)
                continue
            mtime = datetime.fromtimestamp(p.stat().st_mtime)
            if mtime < cutoff:
                delete.append(p)
                deleted_by_age += 1
            else:
                keep.append(p)
        # Phase 2 — count cap within surviving set, never below keep_min.
        keep = sorted(keep, key=lambda p: p.stat().st_mtime, reverse=True)
        protected = set(keep[:keep_min])
        excess = len(keep) - max_count
        if excess > 0:
            for p in reversed(keep):  # oldest first
                if excess <= 0:
                    break
                if p in protected:
                    continue
                keep.remove(p)
                delete.append(p)
                deleted_by_count += 1
                excess -= 1
        result["groups"][src] = {
            "all": items, "delete": delete, "keep": keep,
            "deleted_by_age": deleted_by_age, "deleted_by_count": deleted_by_count,
        }
        result["delete_all"].extend(delete)
        result["keep_all"].extend(keep)
    result["total_delete"] = len(result["delete_all"])
    return result


def recycle_delete(path: Path):
    """Move a single file to the Windows Recycle Bin (FOF_ALLOWUNDO).
    Returns (rc, gone). Caller MUST verify 'gone' per file (rc=2 may be a single failure).
    """
    import ctypes
    from ctypes import wintypes

    class SHFILEOPSTRUCTW(ctypes.Structure):
        _fields_ = [
            ("hwnd", wintypes.HWND),
            ("wFunc", wintypes.UINT),
            ("pFrom", wintypes.LPCWSTR),
            ("pTo", wintypes.LPCWSTR),
            ("fFlags", ctypes.c_ushort),
            ("fAnyOperationsAborted", wintypes.BOOL),
            ("hNameMappings", ctypes.c_void_p),
            ("lpszProgressTitle", wintypes.LPCWSTR),
        ]

    FO_DELETE = 3
    FOF_ALLOWUNDO = 0x0040
    FOF_NOCONFIRMATION = 0x0010
    FOF_SILENT = 0x0004
    FOF_NOERRORUI = 0x0400
    op = SHFILEOPSTRUCTW()
    op.hwnd = None
    op.wFunc = FO_DELETE
    op.pFrom = str(path) + "\0\0"   # double-null terminated
    op.pTo = None
    op.fFlags = FOF_ALLOWUNDO | FOF_NOCONFIRMATION | FOF_SILENT | FOF_NOERRORUI
    rc = ctypes.windll.shell32.SHFileOperationW(ctypes.byref(op))
    gone = not path.exists()
    return rc, gone


def cleanup_tag_backups(backup_dir=None, max_count=B1_MAX_COUNT,
                        max_age_days=B1_MAX_AGE_DAYS, keep_min=B1_KEEP_MIN,
                        dry_run=False, delete_fn=None, now=None):
    """Execute B1 cleanup from compute_tag_backup_cleanup plan.

    delete_fn(path) -> (rc, gone); defaults to recycle_delete (Recycle Bin).
    Tests inject a fake deleter. Dry-run prints plan only, deletes nothing.
    Returns the plan dict augmented with 'deleted' / 'failed' lists.
    """
    plan = compute_tag_backup_cleanup(backup_dir, max_count, max_age_days, keep_min, now)
    plan["deleted"], plan["failed"] = [], []
    if dry_run:
        for src, g in plan["groups"].items():
            print(f"[TAG][DRY-RUN] {src}: keep={len(g['keep'])} delete={len(g['delete'])} "
                  f"(age={g['deleted_by_age']}, count={g['deleted_by_count']})")
        for p in plan["delete_all"]:
            print(f"[TAG][DRY-RUN] would delete: {p.name}")
        print(f"[TAG][DRY-RUN] B2 untouched={len(plan['b2'])}, total_delete={plan['total_delete']}")
        return plan
    deleter = delete_fn or recycle_delete
    for p in plan["delete_all"]:        # exact file list, one by one
        rc, gone = deleter(p)
        if gone:
            plan["deleted"].append(p.name)
            print(f"Deleted B1 tag backup (recycle): {p.name} (rc={rc})")
        else:
            plan["failed"].append((p.name, rc))
            print(f"ERROR: failed to delete {p.name} (rc={rc})", file=sys.stderr)
    print(f"Tag cleanup: {len(plan['deleted'])}/{plan['total_delete']} B1 deleted, "
          f"B2 untouched={len(plan['b2'])}")
    return plan


def list_backups(backup_dir=None):
    """List all backup files with size and age."""
    bak_dir = Path(backup_dir or BACKUP_DIR) if backup_dir else get_backup_dir()
    if not bak_dir.exists():
        print("No backup directory found.")
        return
    backups = sorted(bak_dir.glob("*.db"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not backups:
        print("No backups found.")
        return
    print(f'Backup File{" "*30} Size       Age')
    print("-" * 60)
    for bp in backups:
        size_mb = bp.stat().st_size / (1024 * 1024)
        age = datetime.now() - datetime.fromtimestamp(bp.stat().st_mtime)
        print(f"  {bp.name:<40} {size_mb:>7.1f} MB  {age.days:>5} days ago")
    print(f"Total: {len(backups)} backups")


def main():
    parser = argparse.ArgumentParser(description="SQLite database backup")
    parser.add_argument("--max-age", type=int, default=7)
    parser.add_argument("--keep-min", type=int, default=3)
    parser.add_argument("--no-cleanup", action="store_true")
    parser.add_argument("--no-tag-cleanup", action="store_true")
    parser.add_argument("--tag-cleanup-dry-run", action="store_true")
    parser.add_argument("--list", action="store_true")
    args = parser.parse_args()
    if args.list:
        list_backups()
        return
    try:
        backup_database()
        if not args.no_cleanup:
            cleanup_old_backups(max_age_days=args.max_age, keep_min=args.keep_min)
        if not args.no_tag_cleanup:
            cleanup_tag_backups(dry_run=args.tag_cleanup_dry_run)
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()