# Upgrade notes

A change that users must know about before they upgrade adds one note file
here. It does not add an entry to "Behavior Changes by Release" in the
[upgrade manual](../07-upgrade-manual.md). With one file for each note, two PRs
do not edit the same lines of the manual. The notes move into the manual when
the release is made.

## The note file

- The name is the issue or PR number, then a short slug in lowercase letters,
  digits and hyphens, for example `1043-update-table-updating.md`.
- The first line is `### <title>`, with no version. A PR does not know which
  release it ships in.
- The body is the entry as the manual writes it. **What changed** names the
  PR or issue and describes the change. **Who is affected** names the users
  that the change affects, and says whether a catalog migration or a
  configuration change is required.
- A link in the body is written for the manual, where the note moves. A
  relative link starts from `docs/manuals/`, as
  `11-deployment-guide.md#transaction-isolation` does.
- The body has no `#`, `##` or `###` heading. A `####` heading is allowed.
- The file ends with one newline.
- The file is a regular file, not a symlink.

## The release's edits of the manual

Text that names the release in other sections of the manual goes into
`manual-edits.toml` in this directory. "Current Status", "General Upgrade
Procedure" and "Rollback Procedure" have such text. It links to the release's
entries, which the manual has only after the release step. The documentation
site build refuses a link to a heading that does not exist. A maintainer
writes the file in a normal PR before the release. Each
`[[edit]]` table holds an `old` text and a `new` text. This one adds a
paragraph at the top of "Current Status", where X.Y.Z and N stand for the
release's version and its last catalog migration:

```toml
[[edit]]
old = '''
## Current Status

'''
new = '''
## Current Status

X.Y.Z carries catalog migrations 1 to N.

'''
```

The release step replaces the one place in the manual where the `old` text
occurs with the `new` text. It makes the edits in file order, before it adds
the notes, so an edit reads the text that the edits before it left. A TOML
literal string (`'...'` or `'''...'''`) keeps the text as written. A newline
right after the opening `'''` is not part of the string.

## The check

`devtools/upgrade-notes check` checks the rules of a note for each file in
this directory except this README and `manual-edits.toml`. Of the body, it
checks only that it is not empty. It refuses a symlink and any other entry
that is not a regular file, `manual-edits.toml` included. It checks that
`manual-edits.toml` holds one or more `[[edit]]` tables, each with an `old`
text that is not empty and a `new` text. It also checks that the `old` text
of each edit occurs once in the manual, after the edits before it. So a PR
that changes the text that an edit replaces fails the check until the edit
changes too.

The check makes the edits and then checks the manual as `assemble` does for
a version above the workspace version in the root `Cargo.toml`. It fails when
the edited manual has a `### vX.Y.Z:` entry for a version above the
workspace version, since such an entry belongs in a note file. It also fails
when the edited manual has no `### v` entry under "Behavior Changes by
Release", where `assemble` adds the notes. It refuses a version above the
workspace version in `docs/manuals/upgrade-notes-assembled.txt` too. The
release PR assembles the notes after release-please's commit bumps the
workspace version, so the check refuses an assembly merged on `main` before
its release, with notes or without. The Scripts test workflow runs the check
on each PR and each merge queue entry. It also runs it on each push to `main`
that changes this directory, `docs/manuals/upgrade-notes-assembled.txt`, the
upgrade manual or `devtools/`.

## The release step

`devtools/upgrade-notes assemble X.Y.Z` makes the edits of
`manual-edits.toml`. Then it adds each note to the manual as
`### vX.Y.Z: <title>` and its body, in file name order, above the entries of
the earlier releases. Then it deletes the note files and `manual-edits.toml`,
and writes the version into `docs/manuals/upgrade-notes-assembled.txt`. It
refuses a version that the manual already has entries for and a version that
is not above the workspace version. It also refuses to run while that file
names a version above the workspace version. When it refuses, it writes
nothing.

The release workflow runs the step for the release PR (`packaging/README.md`,
"The release PR"). On each push to `main`, it assembles the notes of `main`
for the release PR's version, and the release PR carries the result. A note
PR can merge at any time. While the release PR is open, the next run adds its
note. After the release PR merges, the note ships in the next release. When
the step refuses on `main` (a malformed note or edit), `push-release-pr` does
not run and the release PR fails `release-pr` on `Cargo.lock`. The cause is
in the `assemble-notes` log of the `release.yml` run, and the fix is a PR on
`main`. In a release by hand, run the step before you bump the workspace
version, and commit its changes in the release commit, the commit that bumps
it (`packaging/README.md`, "Releasing", step 1).
