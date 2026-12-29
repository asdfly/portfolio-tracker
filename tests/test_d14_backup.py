"""D14 tests: Database backup utility validation."""

import sqlite3
import os
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BACKUP_SCRIPT = PROJECT_ROOT / "scripts" / "backup_db.py"


class TestBackupScriptExists:
    def test_backup_script_exists(self):
        assert BACKUP_SCRIPT.exists()

    def test_backup_dir_in_settings(self):
        from config.settings import BACKUP_DIR
        assert "backups" in str(BACKUP_DIR)


class TestBackupFunction:
    def _make_db(self, tmp_path):
        db = tmp_path / "test.db"
        conn = sqlite3.connect(str(db))
        conn.execute('CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)')
        conn.execute('INSERT INTO t1 VALUES(1, ?)', ('hello',))
        conn.commit()
        conn.close()
        return db

    def test_backup_creates_file(self, tmp_path):
        db = self._make_db(tmp_path)
        bak_dir = tmp_path / "backups"
        from scripts.backup_db import backup_database
        result = backup_database(str(db), str(bak_dir))
        assert result.exists()
        assert result.suffix == '.db'

    def test_backup_preserves_data(self, tmp_path):
        db = self._make_db(tmp_path)
        bak_dir = tmp_path / "backups"
        from scripts.backup_db import backup_database
        result = backup_database(str(db), str(bak_dir))
        conn = sqlite3.connect(str(result))
        rows = conn.execute('SELECT * FROM t1').fetchall()
        conn.close()
        assert rows == [(1, 'hello')]

    def test_backup_raises_on_missing(self, tmp_path):
        import pytest
        from scripts.backup_db import backup_database
        with pytest.raises(FileNotFoundError):
            backup_database(str(tmp_path / 'no.db'), str(tmp_path / 'bak'))


class TestCleanupFunction:
    def _make_backups(self, tmp_path, count=5):
        bak_dir = tmp_path / "backups"
        bak_dir.mkdir()
        for i in range(count):
            p = bak_dir / f"bak_{i}.db"
            p.write_text("fake")
            mtime = (datetime.now() - timedelta(days=i)).timestamp()
            os.utime(str(p), (mtime, mtime))
        return bak_dir

    def test_keep_min_respected(self, tmp_path):
        bak_dir = self._make_backups(tmp_path, count=5)
        from scripts.backup_db import cleanup_old_backups
        cleanup_old_backups(str(bak_dir), max_age_days=1, keep_min=3)
        assert len(list(bak_dir.glob('*.db'))) == 3

    def test_no_cleanup_when_recent(self, tmp_path):
        bak_dir = self._make_backups(tmp_path, count=3)
        from scripts.backup_db import cleanup_old_backups
        cleanup_old_backups(str(bak_dir), max_age_days=30, keep_min=1)
        assert len(list(bak_dir.glob('*.db'))) == 3

    def test_cleanup_removes_old(self, tmp_path):
        bak_dir = self._make_backups(tmp_path, count=5)
        from scripts.backup_db import cleanup_old_backups
        cleanup_old_backups(str(bak_dir), max_age_days=1, keep_min=1)
        assert len(list(bak_dir.glob('*.db'))) <= 2


class TestTagBackupClassification:
    """B1/B2 classification and source parsing (docs/handover/22_)."""

    def test_classify_b1_rolling(self):
        from scripts.backup_db import _classify_tag_backup
        assert _classify_tag_backup("portfolio.db.bak_20261220_1600_akshare_sina") == "B1"
        assert _classify_tag_backup("portfolio.db.bak_20261202_1603_westock") == "B1"

    def test_classify_b2_event(self):
        from scripts.backup_db import _classify_tag_backup
        assert _classify_tag_backup("portfolio.db.pre_c1_20261209.bak") == "B2"
        assert _classify_tag_backup("portfolio.db.systemcheck_20261209.bak") == "B2"

    def test_classify_excludes_a_class_companions_and_evidence(self):
        from scripts.backup_db import _classify_tag_backup
        assert _classify_tag_backup("portfolio_20261220_214100.db") is None
        assert _classify_tag_backup("portfolio.db.bak_20261220_1600_akshare_sina-wal") is None
        assert _classify_tag_backup("portfolio.db.bak_20261220_1600_akshare_sina-shm") is None
        assert _classify_tag_backup("sidecar_20261220.json") is None

    def test_b1_source_parsing(self):
        from scripts.backup_db import _b1_source
        assert _b1_source("portfolio.db.bak_20261220_1600_akshare_sina") == "akshare_sina"
        assert _b1_source("portfolio.db.bak_20261202_1603_westock") == "westock"
        assert _b1_source("portfolio.db.pre_c1_20261209.bak") == "unknown"


class TestTagBackupCleanupPlan:
    """Per-source cleanup plan computation (`compute_tag_backup_cleanup`)."""

    def _make_b1(self, bak_dir, source, days_ago, hhmm="1600", size=1024):
        from datetime import datetime as dt
        p = bak_dir / f"portfolio.db.bak_{days_ago:%Y%m%d}_{hhmm}_{source}"
        p.write_bytes(b"x" * size)
        mt = days_ago.replace(hour=16, minute=0, second=0).timestamp()
        os.utime(str(p), (mt, mt))
        return p

    def test_grouped_by_source_count_cap_and_age(self, tmp_path):
        """akshare_sina 26 -> keep7/del19; westock 7 (all aged) -> keep3/del4."""
        from scripts.backup_db import compute_tag_backup_cleanup
        bak = tmp_path / "backups"
        bak.mkdir()
        now = datetime(2026, 12, 21, 11, 0, 0)
        # 26 akshare_sina backups: 7 within 7 days, 19 older.
        for i in range(26):
            d = now - timedelta(days=(i // 2))  # 2/day -> days 0..12
            self._make_b1(bak, "akshare_sina", d, hhmm="1600" if i % 2 == 0 else "2105")
        # 7 westock backups: all > 7 days old (days 18..24).
        for i in range(7):
            d = now - timedelta(days=18 + i)
            self._make_b1(bak, "westock", d)
        plan = compute_tag_backup_cleanup(str(bak), now=now)
        g = plan["groups"]
        assert g["akshare_sina"]["keep"].__len__() == 7
        assert g["akshare_sina"]["delete"].__len__() == 19
        assert g["westock"]["keep"].__len__() == 3
        assert g["westock"]["delete"].__len__() == 4
        assert plan["total_delete"] == 23

    def test_b2_never_in_delete_plan(self, tmp_path):
        from scripts.backup_db import compute_tag_backup_cleanup
        bak = tmp_path / "backups"
        bak.mkdir()
        now = datetime(2026, 12, 21, 11, 0, 0)
        for i in range(10):
            self._make_b1(bak, "akshare_sina", now - timedelta(days=i))
        b2a = bak / "portfolio.db.pre_c1_20261209.bak"
        b2b = bak / "portfolio.db.systemcheck_20261209.bak"
        b2a.write_bytes(b"x"); b2b.write_bytes(b"x")
        plan = compute_tag_backup_cleanup(str(bak), now=now)
        assert len(plan["b2"]) == 2
        assert b2a not in plan["delete_all"] and b2b not in plan["delete_all"]
        assert all(b2 not in plan["delete_all"] for b2 in plan["b2"])

    def test_keep_min_protected_under_age_rule(self, tmp_path):
        from scripts.backup_db import compute_tag_backup_cleanup
        bak = tmp_path / "backups"
        bak.mkdir()
        now = datetime(2026, 12, 21, 11, 0, 0)
        # All 6 aged > 7 days; keep_min=3 must survive despite age rule.
        for i in range(6):
            self._make_b1(bak, "westock", now - timedelta(days=30 + i))
        plan = compute_tag_backup_cleanup(str(bak), max_age_days=7, keep_min=3, now=now)
        assert len(plan["groups"]["westock"]["keep"]) == 3
        assert len(plan["groups"]["westock"]["delete"]) == 3


class TestTagBackupCleanupExecution:
    """Execution uses injected deleter; dry_run deletes nothing."""

    def _make_b1(self, bak_dir, source, days_ago, now):
        p = bak_dir / f"portfolio.db.bak_{days_ago:%Y%m%d}_1600_{source}"
        p.write_bytes(b"x")
        mt = days_ago.replace(hour=16, minute=0, second=0).timestamp()
        os.utime(str(p), (mt, mt))
        return p

    def test_dry_run_deletes_nothing(self, tmp_path):
        from scripts.backup_db import cleanup_tag_backups
        bak = tmp_path / "backups"
        bak.mkdir()
        now = datetime(2026, 12, 21, 11, 0, 0)
        for i in range(12):
            self._make_b1(bak, "akshare_sina", now - timedelta(days=i), now)
        before = set(p.name for p in bak.iterdir())
        cleanup_tag_backups(str(bak), dry_run=True, now=now)
        after = set(p.name for p in bak.iterdir())
        assert before == after

    def test_injected_deleter_called_exactly_on_plan(self, tmp_path):
        from scripts.backup_db import cleanup_tag_backups
        bak = tmp_path / "backups"
        bak.mkdir()
        now = datetime(2026, 12, 21, 11, 0, 0)
        for i in range(12):
            self._make_b1(bak, "akshare_sina", now - timedelta(days=i), now)
        calls = []
        def fake_delete(p):
            calls.append(p.name)
            os.remove(str(p))
            return 0, True
        plan = cleanup_tag_backups(str(bak), delete_fn=fake_delete, now=now)
        assert len(calls) == plan["total_delete"]
        assert set(calls) == set(p.name for p in plan["delete_all"])
        assert len(plan["deleted"]) == plan["total_delete"]
        assert plan["failed"] == []

    def test_failed_delete_is_recorded(self, tmp_path):
        from scripts.backup_db import cleanup_tag_backups
        bak = tmp_path / "backups"
        bak.mkdir()
        now = datetime(2026, 12, 21, 11, 0, 0)
        for i in range(12):
            self._make_b1(bak, "akshare_sina", now - timedelta(days=i), now)
        def fake_delete(p):
            return 2, False  # simulate rc=2 single failure, file still present
        plan = cleanup_tag_backups(str(bak), delete_fn=fake_delete, now=now)
        assert plan["deleted"] == []
        assert len(plan["failed"]) == plan["total_delete"]


class TestRunAnalysisStage0Integration:
    """run_analysis 阶段零须并列调用 cleanup_tag_backups 且失败不中断主流程。"""

    def _fake_logger(self):
        class L:
            def __init__(self):
                self.warnings = []
                self.infos = []
            def warning(self, msg):
                self.warnings.append(msg)
            def info(self, msg):
                self.infos.append(msg)
        return L()

    def test_tag_cleanup_failure_does_not_break_stage0(self, monkeypatch):
        import run_analysis as ra
        import scripts.backup_db as bd
        sentinel = object()

        monkeypatch.setattr(bd, "backup_database", lambda: sentinel)
        monkeypatch.setattr(bd, "cleanup_old_backups", lambda **k: None)
        calls = {"tag": 0}
        def boom():
            calls["tag"] += 1
            raise RuntimeError("tag cleanup exploded")
        monkeypatch.setattr(bd, "cleanup_tag_backups", boom)

        logger = self._fake_logger()
        result = ra.run_database_backup(logger)
        assert result is sentinel          # backup path returned despite tag failure
        assert calls["tag"] == 1           # tag cleanup was called exactly once
        assert any("tag" in w for w in logger.warnings)  # failure logged as warning

    def test_tag_cleanup_called_on_success(self, monkeypatch):
        import run_analysis as ra
        import scripts.backup_db as bd
        sentinel = object()
        monkeypatch.setattr(bd, "backup_database", lambda: sentinel)
        monkeypatch.setattr(bd, "cleanup_old_backups", lambda **k: None)
        calls = {"tag": 0}
        monkeypatch.setattr(bd, "cleanup_tag_backups", lambda: calls.__setitem__("tag", 1))
        logger = self._fake_logger()
        result = ra.run_database_backup(logger)
        assert result is sentinel
        assert calls["tag"] == 1
        assert logger.warnings == []