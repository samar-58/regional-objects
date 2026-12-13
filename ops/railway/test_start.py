"""Exercise upgrade backups with committed WAL data and an interrupted restart."""
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest

from start import backup_legacy_pair


class BackupTest(unittest.TestCase):
    def test_backup_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pair = (root / "authority.sqlite", root / "artifacts.sqlite")
            with closing(sqlite3.connect(pair[0])) as owner, closing(sqlite3.connect(pair[1])) as files:
                for db in (owner, files):
                    db.executescript("PRAGMA journal_mode=WAL; CREATE TABLE v(n); INSERT INTO v VALUES(1);")
                backup_legacy_pair(*pair)
                owner.executescript("UPDATE v SET n=2;")
                backup_legacy_pair(*pair)
                for path in pair:
                    with closing(sqlite3.connect(root / "before-workspace-api" / path.name)) as copy:
                        self.assertEqual(copy.execute("SELECT n FROM v").fetchone(), (1,))

    def test_current_schema_does_not_need_a_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pair = (root / "authority.sqlite", root / "artifacts.sqlite")
            pair[0].touch()
            with closing(sqlite3.connect(pair[1])) as db:
                db.execute("CREATE TABLE workspace_uploads(id)")
            backup_legacy_pair(*pair)
            self.assertFalse((root / "before-workspace-api").exists())


if __name__ == "__main__":
    unittest.main()
