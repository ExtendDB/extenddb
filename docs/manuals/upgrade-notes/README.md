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
- The body has no `#`, `##` or `###` heading. A `####` heading is allowed.
- The file ends with one newline.

`devtools/upgrade-notes check` checks these rules for each file in this
directory except this README. Of the body, it checks only that it is not empty.
The check also fails when the manual has a `### vX.Y.Z:` entry for a version
above the workspace version in the root `Cargo.toml`. Such an entry belongs in
a note file. The one exception is the release being assembled: it accepts
entries of the version that `assemble` last wrote into
`docs/manuals/upgrade-notes-assembled.txt` (the release step), when every
entry above the workspace version is of that version and no note file is
left. The Scripts test workflow runs the check on each PR that changes this
directory, that file, the upgrade manual or `devtools/`.

## The release step

Run `devtools/upgrade-notes assemble X.Y.Z` after the last PR of the release
merges. With the release PR (`packaging/README.md`, "The release PR"), a
maintainer commits its changes in a PR of its own that merges before the
release PR, which bumps the workspace version and cannot carry them. Merge a
note PR after the release PR, not between the two, since its note would be
listed under the next release: the check then fails on `main`, and on the note
PR's own run when that starts after the maintainer's PR merged. In a release by
hand, run it before you bump the workspace version and commit its changes in
the release commit, the commit that bumps it (`packaging/README.md`,
"Releasing", step 1). A note that merges later ships in the next release. The
command adds each note to the manual as `### vX.Y.Z: <title>` and its body, in
file name order, above the entries of the earlier releases. Then it deletes the
note files and writes the version into
`docs/manuals/upgrade-notes-assembled.txt`. It refuses a version that the
manual already has entries for, a version that is not above the workspace
version, and a version other than the one in that file while the file's version
is above the workspace version. To release another version instead, rename the
`### vX.Y.Z:` entries of the file's version by hand and write the new version
into the file.
