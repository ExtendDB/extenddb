# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests of devtools/upgrade-notes.

Each test writes notes, a manual and a Cargo.toml to a temporary directory,
except the last, which checks the repository's own notes and manual.

    python3 -m unittest discover -s devtools -p '*_test.py'
"""
import contextlib
import io
import re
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
# The second edit changes text that the first wrote.
EDITS = """\
[[edit]]
old = 'The intro.'
new = '''
The intro, edited.

A paragraph that names v1.2.0.'''

[[edit]]
old = 'edited'
new = 'changed'
"""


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

    def test_check_refuses_an_entry_or_an_assembled_version_above_the_workspace_version(self):
        # The release PR adds the release's entries and writes its version
        # after the commit that bumps the workspace version, so check accepts
        # neither above it, whatever made them.
        cases = [
            # (notes, entries added above v1.1.0, the assembled version file, the workspace version)
            # An assembly merged on main before its release, as for 1.2.0.
            ({}, ["1.2.0", "1.2.0"], "1.2.0\n", "1.1.0"),
            # A note merged on main after that assembly.
            ({"1500-third.md": NOTE}, ["1.2.0", "1.2.0", "1.2.0"], "1.2.0\n", "1.1.0"),
            # An assembly of a release with no note.
            ({}, [], "1.2.0\n", "1.1.0"),
            # A hand-written entry after the release of 1.2.0.
            ({}, ["1.3.0"], "1.2.0\n", "1.2.0"),
            ({}, ["1.2.0"], None, "1.1.0"),
            ({}, ["1.2.0"], "2.0.0\n", "1.1.0"),
            ({}, ["1.3.0", "1.2.0"], "1.2.0\n", "1.1.0"),
            # MANUAL's own v1.1.0 entry.
            ({}, [], None, "1.0.0"),
        ]
        for notes, entries, assembled, workspace in cases:
            with self.subTest(notes=notes, entries=entries, assembled=assembled, workspace=workspace):
                code, lines = self.run_check(self.assembled_tree(notes, entries, assembled, workspace))
                want = [
                    rf"{un.MANUAL}:[0-9]+: the v{v} entry is above the workspace version {workspace}; "
                    rf"move it into a note file in {un.NOTES}"
                    for v in [*entries, "1.1.0"] if un.numbers(v) > un.numbers(workspace)
                ]
                if assembled and un.numbers(assembled.strip()) > un.numbers(workspace):
                    want.insert(0, re.escape(f"{un.ASSEMBLED}: v{assembled.strip()} is above the workspace "
                                             f"version {workspace}; the release PR assembles the notes"))
                self.assertEqual((code, len(lines)), (1, len(want)), lines)
                for line, pattern in zip(lines, want):
                    self.assertRegex(line, f"^FAIL: {pattern}$")

    def test_assemble_refuses_while_the_assembled_version_is_above_the_workspace_version(self):
        # An assembly merged on main leaves this state. assemble refuses that
        # version and every other until the workspace version is bumped.
        for version in ["1.2.0", "1.3.0", "2.0.0"]:
            with self.subTest(version=version):
                root = self.assembled_tree({"1500-third.md": NOTE}, [], "1.2.0\n")
                manual = (root / un.MANUAL).read_text(encoding="utf-8")
                _, problems = un.assemble(root, version)
                self.assertEqual(problems, [f"{un.ASSEMBLED}: v1.2.0 is above the workspace version 1.1.0; "
                                            "the release PR assembles the notes"])
                self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), manual)
                self.assertEqual((root / un.ASSEMBLED).read_text(encoding="utf-8"), "1.2.0\n")
                self.assertTrue((root / un.NOTES / "1500-third.md").exists())

    def test_check_refuses_an_edit_that_assemble_or_the_release_pr_would_refuse(self):
        # check makes the edits and checks the result as assemble does, for
        # any version above the workspace version.
        edited = f"{re.escape(str(un.MANUAL))} with the edits of {re.escape(str(un.EDITS))}"
        no_entry = f"{edited} has no `### v` entry under `## Behavior Changes by Release`"
        cases = [
            # An entry of the next release, or of a later one, written in an edit.
            ("## Behavior Changes by Release\n", "## Behavior Changes by Release\n\n### v1.2.0: x\n\nA body.\n",
             rf"{edited}:[0-9]+: the v1.2.0 entry is above the workspace version 1.1.0; move it into a note file"),
            ("## Behavior Changes by Release\n", "## Behavior Changes by Release\n\n### v9.9.9: x\n\nA body.\n",
             rf"{edited}:[0-9]+: the v9.9.9 entry is above the workspace version 1.1.0; move it into a note file"),
            # No place left to add the notes.
            ("## Behavior Changes by Release\n", "## Behaviour Changes by Release\n", no_entry),
            ("### v1.1.0: an old change\n\nThe old body.\n\n", "", no_entry),
        ]
        for old, new, pattern in cases:
            with self.subTest(new=new):
                root = self.tree({"1087-first.md": NOTE})
                (root / un.EDITS).write_text(f"[[edit]]\nold = '''{old}'''\nnew = '''{new}'''\n", encoding="utf-8")
                code, lines = self.run_check(root)
                self.assertEqual((code, len(lines)), (1, 1), lines)
                self.assertRegex(lines[0], f"^FAIL: {pattern}")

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

    def test_check_accepts_the_assembled_entries_once_the_workspace_version_is_the_release(self):
        # The release PR: assemble-notes assembles on main, and release-please's
        # commit bumps the workspace version.
        root = self.tree({"1087-first.md": "### First\n\nA.\n"})
        self.assertEqual(un.assemble(root, "1.2.0")[1], [])
        self.assertEqual((root / un.ASSEMBLED).read_text(encoding="utf-8"), "1.2.0\n")
        code, lines = self.run_check(root)
        self.assertEqual((code, len(lines)), (1, 2), lines)
        self.assertIn(f"{un.ASSEMBLED}: v1.2.0 is above the workspace version 1.1.0", lines[0])
        self.assertIn("the v1.2.0 entry is above the workspace version 1.1.0", lines[1])
        (root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.2.0"\n', encoding="utf-8")
        self.assertEqual(self.run_check(root), (0, []))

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
        self.assertEqual(problems, [
            f"{un.ASSEMBLED}: v1.2.0 is above the workspace version 1.1.0; the release PR assembles the notes",
            f"{un.MANUAL} already has `### v1.2.0:` entries",
        ])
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

    def test_assemble_makes_the_edits_in_order_then_adds_the_notes(self):
        root = self.tree({"1087-first.md": "### First\n\nA.\n"})
        (root / un.EDITS).write_text(EDITS, encoding="utf-8")
        self.assertEqual(self.run_check(root), (0, []))
        self.assertEqual(un.assemble(root, "1.2.0")[1], [])
        self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), MANUAL.replace(
            "The intro.", "The intro, changed.\n\nA paragraph that names v1.2.0."
        ).replace("### v1.1.0:", "### v1.2.0: First\n\nA.\n\n### v1.1.0:"))
        self.assertEqual([path.name for path in (root / un.NOTES).iterdir()], ["README.md"])

    def test_check_and_assemble_refuse_each_malformed_edit(self):
        tables = "the file is not one or more `[[edit]]` tables"
        shape = "edit 1 does not hold exactly an `old` text, which is not empty, and a `new` text"
        cases = [
            (b"[[edit]\n", "Expected"),
            (b"[[edit]]\nold = '\xff'\nnew = ''\n", "'utf-8' codec can't decode"),
            (b"", tables),
            (b"old = 'The intro.'\nnew = ''\n", tables),
            (b"[edit]\nold = 'The intro.'\nnew = ''\n", tables),
            (b"why = ''\n\n[[edit]]\nold = 'The intro.'\nnew = ''\n", tables),
            (b"edit = []\n", tables),
            (b"edit = [1]\n", shape),
            (b"[[edit]]\nold = 'The intro.'\n", shape),
            (b"[[edit]]\nold = 'The intro.'\nnew = ''\nwhy = ''\n", shape),
            (b"[[edit]]\nold = ''\nnew = 'x'\n", shape),
            (b"[[edit]]\nold = 1\nnew = 'x'\n", shape),
            (b"[[edit]]\nold = 'Not there.'\nnew = ''\n", f"the `old` text of edit 1 is not in {un.MANUAL}"),
            (b"[[edit]]\nold = 'old '\nnew = ''\n",
             f"the `old` text of edit 1 occurs more than once in {un.MANUAL}"),
            # The second edit reads the text that the first one left.
            (b"[[edit]]\nold = 'The intro.'\nnew = 'x'\n\n[[edit]]\nold = 'The intro.'\nnew = 'y'\n",
             f"the `old` text of edit 2 is not in {un.MANUAL}"),
            # Two places that overlap, which str.count counts once.
            (b"[[edit]]\nold = 'The intro.'\nnew = 'aaa'\n\n[[edit]]\nold = 'aa'\nnew = 'b'\n",
             f"the `old` text of edit 2 occurs more than once in {un.MANUAL}"),
        ]
        for text, reason in cases:
            with self.subTest(text=text):
                root = self.tree({"1087-first.md": NOTE})
                (root / un.EDITS).write_bytes(text)
                code, lines = self.run_check(root)
                self.assertEqual((code, len(lines)), (1, 1), lines)
                self.assertTrue(lines[0].startswith(f"FAIL: {un.EDITS}: {reason}"), lines)
                _, problems = un.assemble(root, "1.2.0")
                self.assertEqual(problems, [lines[0].removeprefix("FAIL: ")])
                self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), MANUAL)
                self.assertEqual(sorted(path.name for path in (root / un.NOTES).iterdir()),
                                 ["1087-first.md", "README.md", un.EDITS.name])
                self.assertFalse((root / un.ASSEMBLED).exists())

    def test_check_and_assemble_refuse_a_note_or_edits_file_that_is_not_a_regular_file(self):
        # release-pr.yml accepts the deletion of a regular file in either mode.
        cases = {
            "1500-link.md": lambda path: path.symlink_to("1087-first.md"),
            "1501-dangling.md": lambda path: path.symlink_to("missing.md"),
            un.EDITS.name: lambda path: path.symlink_to("1087-first.md"),
            "1502-directory.md": lambda path: path.mkdir(),
        }
        for name, make in cases.items():
            with self.subTest(name=name):
                root = self.tree({"1087-first.md": NOTE})
                make(root / un.NOTES / name)
                code, lines = self.run_check(root)
                self.assertEqual((code, lines), (1, [
                    f"FAIL: {un.NOTES / name}: the file is a symlink or not a regular file"
                ]))
                _, problems = un.assemble(root, "1.2.0")
                self.assertEqual(problems, [lines[0].removeprefix("FAIL: ")])
                self.assertEqual((root / un.MANUAL).read_text(encoding="utf-8"), MANUAL)
                self.assertTrue((root / un.NOTES / "1087-first.md").exists())

    def test_assemble_moves_an_executable_note(self):
        root = self.tree({"1087-first.md": "### First\n\nA.\n"})
        (root / un.NOTES / "1087-first.md").chmod(0o755)
        self.assertEqual(self.run_check(root), (0, []))
        self.assertEqual(un.assemble(root, "1.2.0")[1], [])
        self.assertIn("### v1.2.0: First\n", (root / un.MANUAL).read_text(encoding="utf-8"))
        self.assertEqual([path.name for path in (root / un.NOTES).iterdir()], ["README.md"])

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
