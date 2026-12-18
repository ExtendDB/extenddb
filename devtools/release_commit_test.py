# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
"""Tests of devtools/release-commit.

Each test builds a scratch origin (a bare repository) and a clone of it, and
runs the commands in the clone, as the workflows run them in a checkout.

    python3 -m unittest discover -s devtools -p '*_test.py'
"""
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).resolve().parent / "release-commit"
_loader = SourceFileLoader("release_commit", str(SCRIPT))
_spec = spec_from_loader("release_commit", _loader)
rc = module_from_spec(_spec)
_loader.exec_module(rc)

BRANCH = rc.RELEASE_BRANCH


def run(*argv):
    """The exit code, stdout and stderr, with the `::error::` prefix of a refusal checked and removed."""
    err = io.StringIO()
    out = io.StringIO()
    with contextlib.redirect_stderr(err), contextlib.redirect_stdout(out):
        code = rc.main(["release-commit", *argv])
    err = err.getvalue()
    if code == 1:
        assert err.startswith("::error::"), f"a refusal must start with ::error::, got {err!r}"
        assert err.count("::error::") == 1, f"one ::error:: line only, got {err!r}"
        err = err[len("::error::"):]
    else:
        assert "::error::" not in err, err
    return code, out.getvalue(), err


class ScratchOrigin(unittest.TestCase):
    """A bare origin with main at version 1.1.0, and a clone of it as the cwd."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        env = mock.patch.dict(os.environ, {
            "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull,
            "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
            "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com",
        })
        env.start()
        self.addCleanup(env.stop)
        root = Path(tmp.name)
        self.origin = root / "origin.git"
        self.git("init", "-q", "--bare", "-b", "main", str(self.origin))
        # GitHub serves any commit of the repository by SHA, a PR head's
        # included, so the scratch origin does too.
        self.git("-C", str(self.origin), "config", "uploadpack.allowAnySHA1InWant", "true")
        self.work = root / "work"
        self.git("clone", "-q", str(self.origin), str(self.work))
        os.chdir(self.work)
        self.main = self.commit_version("1.1.0", "base")
        self.git("push", "-q", "origin", "main")
        # A local commit on no branch of origin. The commands run with the
        # clone on it, so a check that read HEAD or the local main instead of
        # origin's main would give another verdict.
        self.git("checkout", "-q", "--orphan", "elsewhere")
        Path("elsewhere.txt").write_text("x\n")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "local only")
        self.away = self.git("rev-parse", "HEAD")
        self.git("checkout", "-q", "-f", "main")
        self.git("branch", "-q", "-D", "elsewhere")

    def git(self, *args):
        return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout.strip()

    def commit_version(self, version, message, cargo=None):
        Path(".release-please-manifest.json").write_text(json.dumps({".": version}) + "\n")
        Path("Cargo.toml").write_text(f'[workspace.package]\nversion = "{cargo or version}"\n')
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def commit(self, message):
        Path("file.txt").write_text(message + "\n")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)
        return self.git("rev-parse", "HEAD")

    def from_another_clone(self, *tags):
        """A commit pushed to origin's main from another clone, with these tags; this clone does not fetch it."""
        other = self.work.parent / f"other-{len(tags)}-{os.urandom(4).hex()}"
        self.git("clone", "-q", str(self.origin), str(other))
        self.git("-C", str(other), "commit", "-q", "--allow-empty", "-m", "pushed elsewhere")
        sha = self.git("-C", str(other), "rev-parse", "HEAD")
        for tag in tags:
            self.git("-C", str(other), "tag", tag, sha)
        self.git("-C", str(other), "push", "-q", "origin", "main", *tags)
        return sha

    def run_away(self, *argv):
        """run(), with the clone on a commit that origin does not have."""
        self.git("checkout", "-q", "--detach", self.away)
        try:
            return run(*argv)
        finally:
            self.git("checkout", "-q", "-f", "main")

    def on_branch(self, branch, make):
        """Run make() on a new branch from main, push the branch, and return to main."""
        self.git("checkout", "-q", "-b", branch, "main")
        sha = make()
        self.git("push", "-q", "origin", f"{branch}:{branch}")
        self.git("checkout", "-q", "main")
        return sha


class ResolveTagTest(ScratchOrigin):
    def resolve(self, tag):
        return self.run_away("resolve", tag, "", "false")

    def test_resolves_a_tag_that_this_clone_has_not_fetched(self):
        sha = self.from_another_clone("v1.2.0")
        self.assertEqual(self.resolve("v1.2.0"), (0, f"sha={sha}\nversion=1.2.0\n", ""))

    def test_resolves_a_lightweight_or_annotated_tag_on_main(self):
        self.git("tag", "v1.1.0", self.main)
        later = self.commit("later")
        self.git("tag", "-a", "-m", "v1.2.0", "v1.2.0", later)
        self.git("push", "-q", "origin", "main", "--tags")
        self.assertEqual(self.resolve("v1.1.0"), (0, f"sha={self.main}\nversion=1.1.0\n", ""))
        self.assertEqual(self.resolve("v1.2.0"), (0, f"sha={later}\nversion=1.2.0\n", ""))

    def test_refuses_a_tag_off_main(self):
        side = self.on_branch("side", lambda: self.commit("side"))
        self.git("tag", "v1.2.0", side)
        self.git("push", "-q", "origin", "v1.2.0")
        code, out, err = self.resolve("v1.2.0")
        self.assertEqual((code, out), (1, ""))
        self.assertEqual(err, f"v1.2.0 ({side}) is not contained in origin/main\n")

    def test_refuses_a_missing_tag_and_one_only_in_the_clone(self):
        self.git("tag", "v1.2.0", self.main)
        for tag in ("v9.9.9", "v1.2.0"):
            with self.subTest(tag=tag):
                code, out, err = self.resolve(tag)
                self.assertEqual((code, out), (1, ""))
                self.assertTrue(err.startswith(f"tag {tag} does not exist on origin\n"), err)

    def test_refuses_a_tag_of_another_shape_before_any_git_call(self):
        for tag in ("1.1.0", "v1.1", "v1.1.0-rc1", "v1.1.0 ", "V1.1.0", "", "v1.1.0\n", "main", "-v1.1.0"):
            with self.subTest(tag=tag), mock.patch.object(rc, "git") as git:
                code, out, err = self.resolve(tag)
                self.assertEqual((code, out), (1, ""))
                self.assertIn("is not a strict semantic version tag", err)
                git.assert_not_called()

    def test_refuses_a_tag_whose_object_is_not_a_commit(self):
        # git rev-list prints nothing for a tag of a blob.
        blob = subprocess.run(["git", "hash-object", "-w", "--stdin"], input="x", check=True,
                              capture_output=True, text=True).stdout.strip()
        self.git("tag", "v1.2.0", blob)
        self.git("push", "-q", "origin", "v1.2.0")
        self.assertEqual(self.resolve("v1.2.0"), (1, "", "could not resolve v1.2.0 to a full commit SHA\n"))


class ResolveCommitTest(ScratchOrigin):
    def resolve(self, commit, dry_run=True):
        return self.run_away("resolve", "v1.2.0", commit, "true" if dry_run else "false")

    def release_pr(self):
        """The release PR's branch: release-please's commit, then push-release-pr's on top (the head)."""
        under = self.on_branch(BRANCH, lambda: self.commit_version("1.2.0", "chore(release): 1.2.0"))
        self.git("checkout", "-q", BRANCH)
        head = self.commit("the lock commit")
        self.git("push", "-q", "origin", BRANCH)
        self.git("checkout", "-q", "main")
        return under, head

    def test_accepts_a_commit_that_this_clone_has_not_fetched(self):
        sha = self.from_another_clone()
        self.assertEqual(self.resolve(sha), (0, f"sha={sha}\nversion=1.2.0\n", ""))

    def test_accepts_a_commit_on_main_and_the_release_pr_head(self):
        later = self.commit("later")
        self.git("push", "-q", "origin", "main")
        _, head = self.release_pr()
        for commit in (self.main, later, head):
            with self.subTest(commit=commit):
                self.assertEqual(self.resolve(commit), (0, f"sha={commit}\nversion=1.2.0\n", ""))

    def test_refuses_a_commit_that_is_neither_on_main_nor_the_release_pr_head(self):
        under, head = self.release_pr()
        # A commit under the release PR's head, the head of another branch,
        # and a commit on no branch at all (only under refs/pull/), which
        # GitHub serves by SHA as it serves a fork PR's head.
        self.git("checkout", "-q", "--detach", head)
        fork = self.commit("a fork PR's head")
        self.git("push", "-q", "origin", "HEAD:refs/pull/1/head")
        self.git("checkout", "-q", "main")
        side = self.on_branch("side", lambda: self.commit("side"))
        for commit in (under, fork, side):
            with self.subTest(commit=commit):
                self.assertEqual(self.resolve(commit), (
                    1, "", f"commit {commit} is neither on main nor the head of the release PR\n"))
        self.assertEqual(self.resolve(head)[0], 0)

    def test_only_the_exact_release_branch_name_counts(self):
        # git ls-remote matches the end of a ref name, so this branch would
        # match a pattern of the release branch's name; it sorts first.
        _, head = self.release_pr()
        impostor = self.on_branch(f"a/refs/heads/{BRANCH}", lambda: self.commit("an impostor"))
        self.assertEqual(self.resolve(impostor), (
            1, "", f"commit {impostor} is neither on main nor the head of the release PR\n"))
        self.assertEqual(self.resolve(head), (0, f"sha={head}\nversion=1.2.0\n", ""))

    def test_refuses_any_commit_without_a_release_pr_branch(self):
        side = self.on_branch("side", lambda: self.commit("side"))
        self.assertEqual(self.resolve(side), (
            1, "", f"commit {side} is neither on main nor the head of the release PR\n"))

    def test_accepts_a_commit_only_with_dry_run(self):
        # The flag's own text as the commit input cannot turn dry_run on.
        for commit in (self.main, "--dry-run", "true"):
            with self.subTest(commit=commit):
                self.assertEqual(self.resolve(commit, dry_run=False),
                                 (1, "", "the commit input is accepted only with dry_run\n"))
        for flag in ("True", "1", "--dry-run", ""):
            with self.subTest(flag=flag):
                self.assertEqual(self.run_away("resolve", "v1.2.0", self.main, flag),
                                 (1, "", "the commit input is accepted only with dry_run\n"))

    def test_refuses_a_commit_that_is_not_a_full_lowercase_sha(self):
        for commit in (self.main[:12], self.main.upper(), self.main + "0", "main", "HEAD", "-" + self.main[1:]):
            with self.subTest(commit=commit), mock.patch.object(rc, "git") as git:
                self.assertEqual(self.resolve(commit), (1, "", f"commit '{commit}' is not a full commit SHA\n"))
                git.assert_not_called()

    def test_refuses_a_sha_that_origin_does_not_have(self):
        # A commit of another repository; neither origin nor the clone has it.
        other = self.work.parent / "other"
        self.git("init", "-q", str(other))
        self.git("-C", str(other), "commit", "-q", "--allow-empty", "-m", "elsewhere")
        local = self.git("-C", str(other), "rev-parse", "HEAD")
        for commit in (local, "0" * 40):
            with self.subTest(commit=commit):
                code, out, err = self.resolve(commit)
                self.assertEqual((code, out), (1, ""))
                first, *detail = err.splitlines()
                self.assertEqual(first, f"commit {commit} is not on origin")
                self.assertTrue(detail, "git's own message follows the reason")

    def test_fails_on_a_commit_input_that_names_a_blob(self):
        # git merge-base exits 128 on a blob, which is an error and not "no".
        blob = subprocess.run(["git", "hash-object", "-w", "--stdin"], input="x", check=True,
                              capture_output=True, text=True).stdout.strip()
        self.git("tag", "a-blob", blob)
        self.git("push", "-q", "origin", "a-blob")
        code, out, err = self.resolve(blob)
        self.assertEqual((code, out), (1, ""))
        self.assertTrue(err.startswith(f"git merge-base failed for {blob}: "), err)

    def test_an_empty_commit_resolves_the_tag(self):
        self.git("tag", "v1.2.0", self.main)
        self.git("push", "-q", "origin", "v1.2.0")
        self.assertEqual(self.resolve(""), (0, f"sha={self.main}\nversion=1.2.0\n", ""))


class QueueEntryTest(ScratchOrigin):
    """A merge group commit, made on main locally, against the release PR's branch on origin."""

    def check(self, head, automation=True):
        return run("check-queue-entry", head, "true" if automation else "false")

    def test_passes_an_entry_that_does_not_change_the_manifest(self):
        entry = self.commit("an ordinary PR")
        self.assertEqual(self.check(entry), (0, "ok: this entry does not change .release-please-manifest.json\n", ""))

    def test_passes_the_release_pr_entry_with_the_release_pr_tree(self):
        head = self.on_branch(BRANCH, lambda: self.commit_version("1.2.0", "chore(release): 1.2.0"))
        self.git("checkout", "-q", "-b", "gh-readonly-queue", "main")
        self.git("merge", "-q", "--squash", head)
        self.git("commit", "-q", "-m", "chore(release): 1.2.0 (#1)")
        entry = self.git("rev-parse", "HEAD")
        self.assertEqual(self.check(entry), (0, f"ok: the entry's tree is the release PR head's tree ({head})\n", ""))

    def test_refuses_the_release_pr_entry_behind_another_pr(self):
        head = self.on_branch(BRANCH, lambda: self.commit_version("1.2.0", "chore(release): 1.2.0"))
        self.commit("a PR queued ahead")
        self.git("merge", "-q", "--squash", head)
        self.git("commit", "-q", "-m", "chore(release): 1.2.0 (#1)")
        entry = self.git("rev-parse", "HEAD")
        code, out, err = self.check(entry)
        self.assertEqual((code, out), (1, ""))
        first, *detail = err.splitlines()
        self.assertRegex(first, rf"^this entry changes \.release-please-manifest\.json, and its tree [0-9a-f]{{40}} "
                                rf"is not the tree [0-9a-f]{{40}} of the release PR's head {head}\. ")
        self.assertIn("file.txt", "\n".join(detail))

    def test_compares_with_the_exact_release_branch_only(self):
        head = self.on_branch(BRANCH, lambda: self.commit_version("1.2.0", "chore(release): 1.2.0"))
        self.commit("a PR queued ahead")
        self.git("merge", "-q", "--squash", head)
        self.git("commit", "-q", "-m", "chore(release): 1.2.0 (#1)")
        entry = self.git("rev-parse", "HEAD")
        # A branch whose name ends with the release branch's, holding the
        # entry's own tree.
        self.git("push", "-q", "origin", f"{entry}:refs/heads/a/refs/heads/{BRANCH}")
        code, _, err = self.check(entry)
        self.assertEqual(code, 1)
        self.assertIn(f"of the release PR's head {head}.", err)

    def test_without_automation_passes_a_release_entry_made_by_hand(self):
        self.commit("a PR queued ahead")
        entry = self.commit_version("1.2.0", "chore(release): 1.2.0 by hand")
        code, out, _ = self.check(entry, automation=False)
        self.assertEqual(code, 0)
        self.assertTrue(out.startswith("ok: the release automation is off"), out)
        self.assertTrue(self.check(entry)[2].startswith(
            f"this entry changes .release-please-manifest.json, and there is no {BRANCH} branch\n"))

    def test_refuses_an_entry_whose_manifest_and_cargo_disagree(self):
        entry = self.commit_version("1.2.0", "a bump of the manifest only", cargo="1.1.0")
        for automation in (True, False):
            with self.subTest(automation=automation):
                self.assertEqual(self.check(entry, automation), (
                    1, "", "Cargo.toml says 1.1.0, .release-please-manifest.json 1.2.0\n"))

    def test_refuses_an_entry_with_no_version_in_either_file(self):
        Path(".release-please-manifest.json").write_text("{}\n")
        Path("Cargo.toml").write_text("[workspace]\n")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "no versions")
        entry = self.git("rev-parse", "HEAD")
        for automation in (True, False):
            with self.subTest(automation=automation):
                self.assertEqual(self.check(entry, automation), (
                    1, "", "Cargo.toml says , .release-please-manifest.json None\n"))

    def test_reports_an_unexpected_error_on_one_line(self):
        Path(".release-please-manifest.json").write_text("[]\n")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "a manifest that is a list")
        code, out, err = self.check(self.git("rev-parse", "HEAD"))
        self.assertEqual((code, out), (1, ""))
        self.assertEqual(len(err.splitlines()), 1, err)
        self.assertTrue(err.startswith("AttributeError: "), err)

    def test_refuses_a_head_sha_of_another_shape(self):
        for head in ("", self.main[:12], self.main.upper(), "HEAD"):
            with self.subTest(head=head):
                self.assertEqual(self.check(head), (1, "", "the merge group event has no head_sha\n"))


class CallSiteTest(ScratchOrigin):
    """The script as the action and release-pr.yml run it: `python3 -I`, a process of its own."""

    def script(self, *argv):
        return subprocess.run([sys.executable, "-I", str(SCRIPT), *argv], capture_output=True, text=True, check=False)

    def test_writes_only_the_outputs_on_success_and_exits_1_with_one_error_line_on_a_refusal(self):
        self.git("tag", "v1.1.0", self.main)
        self.git("push", "-q", "origin", "v1.1.0")
        ok = self.script("resolve", "v1.1.0", "", "false")
        self.assertEqual((ok.returncode, ok.stdout, ok.stderr), (0, f"sha={self.main}\nversion=1.1.0\n", ""))
        refused = self.script("resolve", "v1.2.0", self.main, "false")
        self.assertEqual((refused.returncode, refused.stdout), (1, ""))
        self.assertEqual(refused.stderr, "::error::the commit input is accepted only with dry_run\n")
        entry = self.script("check-queue-entry", "x", "true")
        self.assertEqual((entry.returncode, entry.stdout, entry.stderr),
                         (1, "", "::error::the merge group event has no head_sha\n"))
        self.assertEqual(self.script("resolve").returncode, 2)


class UsageTest(unittest.TestCase):
    def test_refuses_an_unknown_command_line(self):
        for argv in ([], ["resolve"], ["resolve", "v1.2.0"], ["resolve", "v1.2.0", ""],
                     ["resolve", "v1.2.0", "", "true", "x"], ["check-queue-entry"], ["check-queue-entry", "a"],
                     ["check-queue-entry", "a", "true", "x"], ["check"]):
            with self.subTest(argv=argv):
                self.assertEqual(run(*argv)[0], 2)


if __name__ == "__main__":
    unittest.main()
