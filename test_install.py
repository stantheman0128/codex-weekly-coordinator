import tempfile
import unittest
from pathlib import Path

from install import FILES, START, edit_rules, install


class InstallTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name) / "Codex home"
        self.home.mkdir()
        self.dest = Path(temp.name) / "Local" / "CodexWeeklyCoordinator"
        self.path = self.home / "AGENTS.md"

    def test_fresh_setup(self):
        install(self.dest, self.home)
        self.assertEqual(set(FILES), {f.name for f in self.dest.iterdir()})
        self.assertIn("/acquire", self.path.read_text(encoding="utf-8"))
        edit_rules(self.home, remove=True)
        self.assertEqual(self.path.read_bytes(), b"")

    def test_preserve_existing_rules_on_repeat_and_remove(self):
        original = "# 自訂規則\r\n不要覆寫".encode("utf-8-sig")
        self.path.write_bytes(original)
        install(self.dest, self.home)
        install(self.dest, self.home)
        self.assertTrue(self.path.read_bytes().startswith(original))
        self.assertEqual(self.path.read_bytes().count(START.encode()), 1)
        backups = list(self.home.glob("AGENTS.md.before-weekly-*"))
        self.assertEqual(len(backups), 1)
        self.assertEqual(backups[0].read_bytes(), original)
        edit_rules(self.home, remove=True)
        self.assertEqual(self.path.read_bytes(), original)

    def test_skip_and_manual(self):
        install(self.dest, self.home, rules=False)
        self.assertFalse(self.path.exists())
        original = b"manual setup http://127.0.0.1:48761"
        self.path.write_bytes(original)
        install(self.dest, self.home)
        edit_rules(self.home, remove=True)
        self.assertEqual(self.path.read_bytes(), original)

    def test_no_replacement_of_user_changes(self):
        self.path.write_text(START + " modified", encoding="utf-8")
        with self.assertRaises(ValueError):
            edit_rules(self.home, remove=True)
        self.dest.mkdir(parents=True)
        (self.dest / "live.html").write_bytes(b"custom")
        with self.assertRaises(ValueError):
            install(self.dest, self.home)
        self.assertEqual([x.name for x in self.dest.iterdir()], ["live.html"])
