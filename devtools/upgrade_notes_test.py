# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests of devtools/upgrade-notes.

Each test writes notes, a manual and a Cargo.toml to a temporary directory,
except the last, which checks the repository's own notes and manual.

    python3 -m unittest discover -s devtools -p '*_test.py'
"""
import contextlib
import io
import subprocess
import sys
import tempfile
import unittest
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).resolve().parent / "upgrade-notes"
_loader = SourceFileLoader("upgrade_notes", str(SCRIPT))
_spec = spec_from_loader("upgrade_notes", _loader)
un = module_from_spec(_spec)
_loader.exec_module(un)

MANUAL = """\
# Upgrade Manual

## Behavior Changes by Release

The intro.

### v1.1.0: an old change

The old body.

## License
"""
# A `#### ` heading is allowed in a body.
NOTE = "### A change\n\nThe body.\n\n#### Details\n\n- An item.\n"


class UpgradeNotesTest(unittest.TestCase):
    def tree(self, notes, manual=MANUAL):
        """A repository root with these notes, a README.md, this manual and a Cargo.toml."""
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        (root / un.NOTES).mkdir(parents=True)
        # Not a note: its name and its first line would fail the check.
        (root / un.NOTES / "README.md").write_text("# Notes\n\n### The file\n", encoding="utf-8")
        for name, text in notes.items():
            (root / un.NOTES / name).write_text(text, encoding="utf-8")
        (root / un.MANUAL).write_text(manual, encoding="utf-8")
        (root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.1.0"\n', encoding="utf-8")
        return root

    def test_check_refuses_each_malformed_note(self):
        cases = {
            "1043.md": (NOTE, "the file name"),
            "fix-1043.md": (NOTE, "the file name"),
            "0143-update.md": (NOTE, "the file name"),
            "1043-Update.md": (NOTE, "the file name"),
            "1043-update-.md": (NOTE, "the file name"),
            "1043-update.MD": (NOTE, "the file name"),
            "1043-a.md": ("A change\n\nThe body.\n", "the first line"),
            "1043-b.md": ("####  A change\n\nThe body.\n", "the first line"),
            "1043-c.md": ("###  \n\nThe body.\n", "the first line"),
            "1043-d.md": ("### v1.2.0: A change\n\nThe body.\n", "the title starts with a version"),
            "1043-e.md": ("### 1.2.0 A change\n\nThe body.\n", "the title starts with a version"),
            "1043-f.md": (NOTE + "\n## Another section\n\nMore.\n", "a `#`, `##` or `###` heading"),
            "1043-g.md": (NOTE.rstrip("\n"), "the file does not end with one newline"),
            "1043-h.md": (NOTE + "\n", "the file does not end with one newline"),
            "1043-i.md": ("### A change\n \n", "the body is empty"),
        }
        for name, (text, reason) in cases.items():
            with self.subTest(name=name):
                _, problems = un.read_notes(self.tree({name: text}))
                self.assertEqual(len(problems), 1, problems)
                self.assertTrue(problems[0].startswith(f"{un.NOTES / name}: {reason}"), problems)

    def test_main_prints_one_fail_line_per_problem(self):
        root = self.tree({"1043-a.md": "A change"})
        stdout, stderr = io.StringIO(), io.StringIO()
        with mock.patch.object(un, "ROOT", root), contextlib.redirect_stdout(stdout), \
                contextlib.redirect_stderr(stderr):
            self.assertEqual(un.main(["check"]), 1)
        lines = stderr.getvalue().splitlines()
        self.assertEqual(len(lines), 3, lines)
        self.assertTrue(all(line.startswith("FAIL: ") for line in lines), lines)
        self.assertEqual(stdout.getvalue(), "")

    def test_check_refuses_a_manual_entry_above_the_workspace_version(self):
        manual = MANUAL.replace("### v1.1.0:", "### v1.2.0: a change\n\nA body.\n\n### v1.1.0:")
        stderr = io.StringIO()
        with mock.patch.object(un, "ROOT", self.tree({"1087-first.md": NOTE}, manual)), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(stderr):
            self.assertEqual(un.main(["check"]), 1)
        self.assertEqual(stderr.getvalue(), (
            f"FAIL: {un.MANUAL}:7: the v1.2.0 entry is above the workspace version 1.1.0; "
            f"move it into a note file in {un.NOTES}\n"
        ))

    def run_check(self, root):
        stderr = io.StringIO()
        with mock.patch.object(un, "ROOT", root), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(stderr):
            code = un.main(["check"])
        return code, stderr.getvalue().splitlines()

    def assembled_tree(self, notes, entries, assembled, workspace="1.1.0"):
        """A tree whose manual has these `### v...:` entry versions above v1.1.0."""
        manual = MANUAL.replace(
            "### v1.1.0:", "".join(f"### v{v}: a change\n\nA body.\n\n" for v in entries) + "### v1.1.0:"
        )
        root = self.tree(notes, manual)
        (root / "Cargo.toml").write_text(f'[workspace.package]\nversion = "{workspace}"\n', encoding="utf-8")
        if assembled is not None:
            (root / un.ASSEMBLED).write_text(assembled, encoding="utf-8")
        return root

    def test_check_accepts_the_entries_of_the_assembled_version_when_no_note_is_left(self):
        # A maintainer's PR assembles the release's notes before the release
        # PR bumps the workspace version; assemble deletes every note file.
        self.assertEqual(self.run_check(self.assembled_tree({}, ["1.2.0", "1.2.0"], "1.2.0\n")), (0, []))

    def test_check_refuses_an_entry_of_another_version_than_the_assembled_one(self):
        cases = [
            # A hand-written entry after the release of 1.2.0.
            (["1.3.0"], "1.2.0\n", "1.2.0"),
            # No assemble has run.
            (["1.2.0"], None, "1.1.0"),
            # The entries of a redo that assemble did not rename.
            (["1.2.0"], "2.0.0\n", "1.1.0"),
            (["1.3.0", "1.2.0"], "1.2.0\n", "1.1.0"),
        ]
        for entries, assembled, workspace in cases:
            with self.subTest(entries=entries, assembled=assembled):
                code, lines = self.run_check(self.assembled_tree({}, entries, assembled, workspace))
                self.assertEqual(code, 1)
                self.assertEqual(len(lines), len(entries), lines)
                for line, version in zip(lines, entries):
                    self.assertRegex(line, rf"^FAIL: {un.MANUAL}:[0-9]+: the v{version} entry is above "
                                     rf"the workspace version {workspace}; move it into a note file in {un.NOTES}$")

    def test_check_without_the_file_refuses_every_entry_above_the_workspace_version(self):
        # MANUAL's own v1.1.0 entry, with the workspace at 1.0.0 and no assemble run.
        code, lines = self.run_check(self.assembled_tree({}, [], None, "1.0.0"))
        self.assertEqual((code, len(lines)), (1, 1), lines)
        self.assertIn("the v1.1.0 entry is above the workspace version 1.0.0", lines[0])

    def test_check_tells_a_note_pr_to_merge_after_the_release_pr(self):
        root = self.assembled_tree({"1500-third.md": NOTE}, ["1.2.0", "1.2.0", "1.2.0"], "1.2.0\n")
        self.assertEqual(self.run_check(root), (1, [
            f"FAIL: {un.MANUAL}: the v1.2.0 entries are the release being assembled, above the "
            "workspace version 1.1.0; merge this PR after the release PR for v1.2.0"
        ]))

    def test_check_refuses_a_malformed_assembled_version_file(self):
        for text in ["1.2.0", "1.2.01", "1.2.0\n\n", "v1.2.0\n", "1.2\n", ""]:
            with self.subTest(text=text):
                code, lines = self.run_check(self.assembled_tree({}, [], text))
                self.assertEqual((code, lines), (1, [f"FAIL: {un.ASSEMBLED}: the file is not one "
                                                     "MAJOR.MINOR.PATCH line"]))

    def test_assemble_refuses_a_malformed_assembled_version_file(self):
        root = self.assembled_tree({"1087-first.md": NOTE}, [], "v1.1.0\n")
        manual = (root / un.MANUAL).read_text(encoding="utf-8")
        _, problems = un.assemble(root, "1.2.0")
        self.assertEqual(problems, [f"{un.ASSEMBLED}: the file is not one MAJOR.MINOR.PATCH line"])
        self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), manual)
        self.assertTrue((root / un.NOTES / "1087-first.md").exists())

    def test_assemble_refuses_a_version_that_is_not_above_the_workspace_version(self):
        # A release by hand assembles before the commit that bumps the
        # workspace version, so an earlier assembled version still counts.
        for workspace, version in [("1.2.0", "1.2.0"), ("1.2.0", "1.1.5")]:
            with self.subTest(workspace=workspace, version=version):
                root = self.assembled_tree({"1087-first.md": NOTE}, [], "1.1.0\n", workspace)
                manual = (root / un.MANUAL).read_text(encoding="utf-8")
                _, problems = un.assemble(root, version)
                self.assertEqual(problems, [
                    f"v{version} is not above the workspace version {workspace}; "
                    "run assemble before the commit that bumps the workspace version"
                ])
                self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), manual)
                self.assertEqual((root / un.ASSEMBLED).read_text(encoding="utf-8"), "1.1.0\n")

    def test_assemble_after_a_release_that_skipped_it(self):
        # The file names a version below the workspace version: no unreleased
        # entries, so the next version assembles.
        root = self.assembled_tree({"1087-first.md": NOTE}, [], "1.2.0\n", "1.3.0")
        self.assertEqual(un.assemble(root, "1.4.0")[1], [])
        self.assertEqual((root / un.ASSEMBLED).read_text(encoding="utf-8"), "1.4.0\n")

    def test_assemble_records_the_version_for_check(self):
        root = self.tree({"1087-first.md": "### First\n\nA.\n"})
        self.assertEqual(un.assemble(root, "1.2.0")[1], [])
        self.assertEqual((root / un.ASSEMBLED).read_text(encoding="utf-8"), "1.2.0\n")
        self.assertEqual(self.run_check(root), (0, []))

    def test_assemble_refuses_another_version_while_the_assembled_one_is_unreleased(self):
        root = self.assembled_tree({"1500-third.md": NOTE}, ["1.2.0"], "1.2.0\n")
        manual = (root / un.MANUAL).read_text(encoding="utf-8")
        _, problems = un.assemble(root, "2.0.0")
        self.assertEqual(problems, [
            f"{un.ASSEMBLED} names v1.2.0, which is above the workspace version 1.1.0, so the manual "
            f"holds its entries; to release v2.0.0 instead, rename them and write v2.0.0 into "
            f"{un.ASSEMBLED} (packaging/README.md, \"The release PR\")"
        ])
        self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), manual)
        self.assertEqual((root / un.ASSEMBLED).read_text(encoding="utf-8"), "1.2.0\n")
        self.assertTrue((root / un.NOTES / "1500-third.md").exists())

        # The same version is refused once, for its entries.
        _, problems = un.assemble(root, "1.2.0")
        self.assertEqual(problems, [f"{un.MANUAL} already has `### v1.2.0:` entries"])

        # Once 1.2.0 is released, the next version assembles.
        (root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.2.0"\n', encoding="utf-8")
        self.assertEqual(un.assemble(root, "1.3.0")[1], [])
        self.assertEqual((root / un.ASSEMBLED).read_text(encoding="utf-8"), "1.3.0\n")

    def test_assemble_inserts_the_notes_and_deletes_them_once(self):
        root = self.tree({"1446-second.md": "### Second\n\nB.\n", "1087-first.md": "### First\n\nA.\n"})
        notes, problems = un.assemble(root, "1.2.0")
        self.assertEqual(problems, [])
        self.assertEqual(len(notes), 2)
        assembled = MANUAL.replace(
            "### v1.1.0:", "### v1.2.0: First\n\nA.\n\n### v1.2.0: Second\n\nB.\n\n### v1.1.0:"
        )
        self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), assembled)
        self.assertEqual([path.name for path in (root / un.NOTES).iterdir()], ["README.md"])

        # A second assemble of the same version is refused and writes nothing.
        (root / un.NOTES / "1500-third.md").write_text("### Third\n\nC.\n", encoding="utf-8")
        _, problems = un.assemble(root, "1.2.0")
        self.assertEqual(problems, [f"{un.MANUAL} already has `### v1.2.0:` entries"])
        self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), assembled)
        self.assertTrue((root / un.NOTES / "1500-third.md").exists())

    def test_assemble_refuses_and_writes_nothing(self):
        no_entry = "# Upgrade Manual\n\n## Behavior Changes by Release\n\nThe intro.\n\n## License\n"
        note = {"1087-first.md": NOTE}
        cases = [
            ("1.2", note, MANUAL, "'1.2' is not MAJOR.MINOR.PATCH"),
            ("v1.2.0", note, MANUAL, "'v1.2.0' is not MAJOR.MINOR.PATCH"),
            ("1.2.0-rc.1", note, MANUAL, "'1.2.0-rc.1' is not MAJOR.MINOR.PATCH"),
            ("1.2.0.1", note, MANUAL, "'1.2.0.1' is not MAJOR.MINOR.PATCH"),
            ("1.1.0", note, MANUAL, f"{un.MANUAL} already has `### v1.1.0:` entries"),
            ("1.2.0", {"1087.md": NOTE}, MANUAL, f"{un.NOTES / '1087.md'}: the file name"),
            ("1.2.0", note, no_entry, f"{un.MANUAL} has no `### v` entry under"),
            ("1.2.0", note, "# Upgrade Manual\n\n### v1.1.0: x\n", f"{un.MANUAL} has no `### v` entry under"),
        ]
        for version, notes, manual, reason in cases:
            with self.subTest(version=version, reason=reason):
                root = self.tree(notes, manual)
                _, problems = un.assemble(root, version)
                self.assertEqual(len(problems), 1, problems)
                self.assertTrue(problems[0].startswith(reason), problems)
                self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), manual)
                self.assertEqual(
                    sorted(path.name for path in (root / un.NOTES).iterdir()),
                    sorted([*notes, "README.md"]),
                )

    def test_the_repository_notes_pass_the_check(self):
        # The Scripts test workflow checks out devtools, the notes, and the files
        # directly under docs/manuals and the root, the manual and Cargo.toml among them.
        self.assertTrue((un.ROOT / un.NOTES / "README.md").is_file(), f"{un.NOTES} is not checked out")
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "check"], capture_output=True, text=True, check=False
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout.startswith("ok: "), result.stdout)


if __name__ == "__main__":
    unittest.main()
