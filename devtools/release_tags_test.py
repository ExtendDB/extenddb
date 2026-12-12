# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests of devtools/release-tags.

    python3 -m unittest discover -s devtools -p '*_test.py'
"""
import contextlib
import io
import os
import subprocess
import tempfile
import unittest
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).resolve().parent / "release-tags"
_loader = SourceFileLoader("release_tags", str(SCRIPT))
_spec = spec_from_loader("release_tags", _loader)
rt = module_from_spec(_spec)
_loader.exec_module(rt)


def run(*argv):
    err = io.StringIO()
    out = io.StringIO()
    with contextlib.redirect_stderr(err), contextlib.redirect_stdout(out):
        code = rt.main(["release-tags", *argv])
    return code, out.getvalue(), err.getvalue()


class ShapeTest(unittest.TestCase):
    def test_accepts_release_versions_and_tags(self):
        for version in ("0.0.0", "1.1.0", "1.10.0", "10.0.1", "2.0.0"):
            with self.subTest(version=version):
                self.assertTrue(rt.parse_version(version))
                self.assertEqual(run("check-tag", f"v{version}")[0], 0)

    def test_refuses_other_shapes(self):
        for version in ("1.02.0", "01.1.0", "1.1.00", "1.1", "1.1.0.0", "1.1.0-rc1", "1.1.0 ",
                        " 1.1.0", "1.1.0\n", "v1.1.0", "", "a.b.c", "1.1.٣"):
            with self.subTest(version=version):
                # check_next refuses the shape before it reads any tag.
                self.assertEqual(rt.check_next(version, "unused"),
                                 f"'{version}' is not MAJOR.MINOR.PATCH without leading zeros")
        for tag in ("1.1.0", "V1.1.0", "vv1.1.0", "v1.02.0", "v1.1", "v1.1.0-rc1", "v"):
            with self.subTest(tag=tag):
                self.assertEqual(run("check-tag", tag)[0], 1)

    def test_refuses_an_unknown_command(self):
        self.assertEqual(run("check")[0], 2)
        self.assertEqual(run("check-version", "1.1.0")[0], 2)
        self.assertEqual(run("check-next")[0], 2)
        self.assertEqual(run("highest", "a", "b")[0], 2)


class GitRepoTest(unittest.TestCase):
    """A scratch repository with one commit on main."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cwd = os.getcwd()
        os.chdir(self.tmp.name)
        self.addCleanup(os.chdir, self.cwd)
        env = mock.patch.dict(os.environ, {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull})
        env.start()
        self.addCleanup(env.stop)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "t@example.com")
        self.git("config", "user.name", "t")
        self.commit("base")

    def git(self, *args):
        return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, message):
        self.git("commit", "-q", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")


class HighestTest(GitRepoTest):
    def highest(self, ref="main"):
        code, out, err = run("highest", ref)
        self.assertEqual(code, 0, err)
        return out.strip()

    def test_prints_nothing_without_a_release_tag(self):
        self.git("tag", "v1.02.0")
        self.git("tag", "other")
        self.assertEqual(self.highest(), "")

    def test_orders_by_number_not_by_text(self):
        for tag in ("v1.9.0", "v1.10.0", "v1.2.0"):
            self.commit(tag)
            self.git("tag", tag)
        self.assertEqual(self.highest(), "v1.10.0")

    def test_counts_annotated_and_lightweight_tags(self):
        self.commit("one")
        self.git("tag", "-a", "-m", "v1.0.0", "v1.0.0")
        self.assertEqual(self.highest(), "v1.0.0")
        self.commit("two")
        self.git("tag", "v1.1.0")
        self.assertEqual(self.highest(), "v1.1.0")

    def test_skips_a_tag_off_the_branch_and_a_tag_of_another_shape(self):
        self.commit("one")
        self.git("tag", "v1.1.0")
        self.git("checkout", "-q", "-b", "side")
        self.commit("side")
        self.git("tag", "v9.0.0")
        self.git("checkout", "-q", "main")
        self.commit("two")
        self.git("tag", "v2.00.0")
        self.git("tag", "v3.0.0-rc1")
        self.assertEqual(self.highest(), "v1.1.0")
        self.assertEqual(self.highest("side"), "v9.0.0")

    def test_fails_on_a_tag_whose_object_is_not_a_commit(self):
        # git merge-base exits 128 on a tag of a blob; that is an error, not
        # "not an ancestor".
        self.commit("one")
        self.git("tag", "v1.0.0")
        blob = subprocess.run(["git", "hash-object", "-w", "--stdin"], input="x", check=True,
                              capture_output=True, text=True).stdout.strip()
        self.git("tag", "v2.0.0", blob)
        code, out, err = run("highest", "main")
        self.assertEqual(code, 1)
        self.assertEqual(out, "")
        self.assertIn("cannot read the release tags on main", err)

    def test_fails_on_a_ref_that_does_not_exist(self):
        code, out, err = run("highest", "origin/main")
        self.assertEqual(code, 1)
        self.assertEqual(out, "")
        self.assertIn("cannot read the release tags on origin/main", err)


class CheckNextTest(GitRepoTest):
    """check-next on a history with v1.1.0 released."""

    def setUp(self):
        super().setUp()
        self.git("tag", "v1.1.0")

    def footer(self, line, older=0):
        """A commit whose message ends with this line, above `older` commits of 32 KB each."""
        for i in range(older):
            self.commit(f"fix: filler {i}\n\n" + ("x" * 79 + "\n") * 400)
        subprocess.run(["git", "commit", "-q", "--allow-empty", "--cleanup=verbatim", "-F", "-"],
                       input=f"fix: thing\n\n{line}\n", check=True, capture_output=True, text=True)

    def check(self, version):
        return run("check-next", version, "main")

    def assert_verdicts(self, accepted, refused):
        for version in accepted:
            with self.subTest(version=version):
                code, _, err = self.check(version)
                self.assertEqual(code, 0, err)
        for version in refused:
            with self.subTest(version=version):
                code, _, err = self.check(version)
                self.assertEqual(code, 1)
                self.assertTrue(err, version)

    def test_accepts_only_the_next_minor_version_without_a_footer(self):
        self.commit("fix: thing")
        self.assert_verdicts(["1.2.0"], ["1.1.1", "2.0.0", "1.1.10", "1.1.0", "1.0.5", "1.3.0", "1.02.0"])

    def test_the_next_minor_version_after_a_patch_release_has_patch_0(self):
        self.commit("fix: one")
        self.git("tag", "v1.1.1")
        self.commit("fix: two")
        self.assert_verdicts(["1.2.0"], ["1.2.1", "1.1.2", "1.1.1"])

    def test_accepts_the_version_a_footer_names(self):
        self.footer("Release-As: 1.1.1")
        self.assert_verdicts(["1.2.0", "1.1.1"], ["2.0.0", "1.1.10", "1.1.0", "1.0.5"])

    def test_reads_a_footer_above_more_than_a_pipe_buffer_of_messages(self):
        # A footer above 1.28 MB of older messages: a pipe into grep -q would
        # end early, and git log would exit on SIGPIPE.
        self.footer("Release-As: 1.1.1", older=40)
        self.assert_verdicts(["1.1.1"], ["1.1.10"])

    def test_reads_a_footer_with_a_carriage_return_a_v_or_other_case(self):
        for line in ("Release-As: 1.1.1\r", "release-as: v1.1.1", "Release-As:1.1.1  "):
            with self.subTest(line=line):
                self.git("reset", "-q", "--hard", "v1.1.0")
                self.footer(line)
                self.assert_verdicts(["1.1.1"], ["1.1.10"])

    def test_ignores_a_footer_on_or_below_the_highest_tag(self):
        self.git("tag", "-d", "v1.1.0")
        self.footer("Release-As: 1.1.1")
        self.git("tag", "v1.1.0")
        self.commit("fix: after")
        self.assert_verdicts(["1.2.0"], ["1.1.1"])

    def test_refuses_a_footer_that_names_a_version_at_or_below_the_highest_tag(self):
        # A release from main is never a back-line release, footer or not.
        for line in ("Release-As: 1.0.5", "Release-As: 1.1.0"):
            with self.subTest(line=line):
                self.git("reset", "-q", "--hard", "v1.1.0")
                self.footer(line)
                self.assert_verdicts([], [line.split()[-1]])

    def test_ignores_a_footer_that_names_a_longer_version(self):
        self.footer("Release-As: 1.1.10")
        self.assert_verdicts(["1.1.10"], ["1.1.1"])

    def test_a_carriage_return_inside_a_line_does_not_start_a_footer(self):
        self.footer("See the notes\rRelease-As: 1.1.1")
        self.assert_verdicts([], ["1.1.1"])

    def test_fails_on_a_ref_or_a_tag_that_git_cannot_read(self):
        code, _, err = run("check-next", "1.2.0", "origin/main")
        self.assertEqual(code, 1)
        self.assertIn("cannot read the release tags on origin/main", err)
        blob = subprocess.run(["git", "hash-object", "-w", "--stdin"], input="x", check=True,
                              capture_output=True, text=True).stdout.strip()
        self.git("tag", "v2.0.0", blob)
        code, _, err = self.check("1.2.0")
        self.assertEqual(code, 1)
        self.assertIn("cannot read the release tags on main", err)

    def test_ignores_a_footer_that_is_not_the_whole_line(self):
        self.footer("See Release-As: 1.1.1")
        self.assert_verdicts([], ["1.1.1"])

    def test_accepts_any_release_version_with_no_release_tag(self):
        self.git("tag", "-d", "v1.1.0")
        self.assert_verdicts(["0.1.0", "5.0.0"], ["1.2", "01.0.0"])


if __name__ == "__main__":
    unittest.main()
