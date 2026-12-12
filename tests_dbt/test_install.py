"""Project installs must be complete and must preserve local edits."""

import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from dataautopsy_dbt.__main__ import main

ROOT = Path(__file__).resolve().parents[1]
SKILL = Path(".agents/skills/dbt-incremental-parity")


class InstallTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="skill project ")
        self.addCleanup(temp.cleanup)
        self.project = Path(temp.name)
        self.target = self.project / SKILL

    def invoke(self, project):
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            return main(["install-skill", "--project", str(project)])

    def test_installs_exact_payload_and_preserves_edits(self):
        self.assertEqual((ROOT / SKILL / "LICENSE").read_bytes(), (ROOT / "LICENSE").read_bytes())
        self.assertEqual(self.invoke(self.project), 0)
        files = {
            "LICENSE": ROOT / "LICENSE",
            "SKILL.md": ROOT / SKILL / "SKILL.md",
            "references/orders.json": ROOT / "examples/dbt/cases/orders.json",
            "references/cases.md": ROOT / SKILL / "references/cases.md",
            "scripts/verify.py": ROOT / SKILL / "scripts/verify.py",
        }
        installed = {
            f.relative_to(self.target).as_posix(): f.read_bytes()
            for f in self.target.rglob("*")
            if f.is_file()
        }
        self.assertEqual(installed, {name: path.read_bytes() for name, path in files.items()})
        local = self.target / "SKILL.md"
        local.write_bytes(b"edited")
        self.assertEqual(self.invoke(self.project), 2)
        self.assertEqual(local.read_bytes(), b"edited")

    def test_project_has_one_discoverable_skill(self):
        # Some hosts also treat a file named skill.md as a skill on Windows.
        docs = ROOT / "docs"
        self.assertFalse(any(f.name.lower() == "skill.md" for f in docs.rglob("*")))
        location = ROOT / SKILL / "SKILL.md"
        frontmatter = location.read_text(encoding="utf-8").split("---", 2)[1]
        self.assertIn(f"name: {SKILL.name}\n", frontmatter)
        self.assertRegex(frontmatter, r"\ndescription: \S")

    def test_missing_project_is_never_created(self):
        missing = self.project / "typo"
        self.assertEqual(self.invoke(missing), 2)
        self.assertFalse(missing.exists())

    def test_refuses_linked_parents(self):
        for method in ("is_symlink", "is_junction"):
            with self.subTest(method=method), patch.object(Path, method, return_value=True):
                self.assertEqual(self.invoke(self.project), 2)
                self.assertFalse(self.target.exists())

    def test_interrupted_write_can_be_retried(self):
        original = Path.open

        def fail_license(path, *args, **kwargs):
            if path.name == "LICENSE" and args == ("xb",):
                raise OSError("disk full")
            return original(path, *args, **kwargs)

        with patch.object(Path, "open", fail_license):
            self.assertEqual(self.invoke(self.project), 2)
        self.assertFalse(self.target.exists())
        self.assertEqual(self.invoke(self.project), 0)
