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
                self.assertEqual(run("check-version", version)[0], 0)
                self.assertEqual(run("check-tag", f"v{version}")[0], 0)

    def test_refuses_other_shapes(self):
        for version in ("1.02.0", "01.1.0", "1.1.00", "1.1", "1.1.0.0", "1.1.0-rc1", "1.1.0 ",
                        " 1.1.0", "1.1.0\n", "v1.1.0", "", "a.b.c", "1.1.٣"):
            with self.subTest(version=version):
                code, _, err = run("check-version", version)
                self.assertEqual(code, 1)
                self.assertIn("is not MAJOR.MINOR.PATCH", err)
        for tag in ("1.1.0", "V1.1.0", "vv1.1.0", "v1.02.0", "v1.1", "v1.1.0-rc1", "v"):
            with self.subTest(tag=tag):
                self.assertEqual(run("check-tag", tag)[0], 1)

    def test_refuses_an_unknown_command(self):
        self.assertEqual(run("check")[0], 2)
        self.assertEqual(run("check-version")[0], 2)
        self.assertEqual(run("highest", "a", "b")[0], 2)


class HighestTest(unittest.TestCase):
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

    def test_fails_on_a_ref_that_does_not_exist(self):
        code, out, err = run("highest", "origin/main")
        self.assertEqual(code, 1)
        self.assertEqual(out, "")
        self.assertIn("cannot read the release tags on origin/main", err)


if __name__ == "__main__":
    unittest.main()
