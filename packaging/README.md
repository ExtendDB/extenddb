# ExtendDB launchers

Package-manager launchers for the ExtendDB dev server: install from your
ecosystem's package manager, get a DynamoDB-compatible endpoint on loopback in
one call, point any AWS SDK at it.

npm is the first ecosystem; pip and Maven/Gradle follow. Every launcher
implements the SAME contract, defined here so the wrappers cannot drift.

## The launcher contract

Every launcher, in every language:

- Spawns the platform's prebuilt `extenddb` dev binary (dev-mode build:
  loopback-only, plain HTTP, seeded with AWS's documented example credential).
  Resolution order: explicit option, `EXTENDDB_BINARY` env var, the platform
  package installed alongside the wrapper, then `PATH`.
- Runs only a binary of its own release: before `serve`, it runs
  `<binary> version` and compares the `extenddb <release>` line with the
  wrapper's version. Another release, a failing `version`, or output with no
  release line stops the start. The error names the wrapper's release, and
  the binary's release when the wrapper could read it. It also says where the
  binary came from and how to get a binary of the wrapper's release.
- Configures the server exclusively through environment variables
  (`EXTENDDB__SERVER__PORT`, `EXTENDDB__STORAGE__SQLITE__PATH`), from a scratch
  working directory, so a config file in the project cannot leak in.
- Storage is **file-based by default**: `./.extenddb/data.db` relative to the
  caller's working directory, created on demand. Tables survive restarts
  without anyone asking. The directory name is part of the contract.
- **Memory mode is opt-in** (`--memory` on the CLI, the ecosystem's idiomatic
  flag in the API): ephemeral, writes nothing to disk, for tests and CI.
- Naming a persistence path while asking for memory mode is an error, never a
  silent choice.
- Waits for `/health` to return 200 before handing back the endpoint, and
  returns: endpoint URL, port (ephemeral by default), region (`us-east-1`),
  the seeded credentials, and a stop handle that terminates the child
  (SIGTERM, then SIGKILL after 5s).
- Does not outlive the caller: best-effort kill on process exit. The npm
  launcher's `detached` option is the one exception: the GitHub Action below
  uses it so that the server runs until the job ends.

## npm

```bash
npm install @extenddb/dev
npx extenddb start            # file-backed at ./.extenddb/data.db
npx extenddb start --memory   # ephemeral
```

```js
const { start } = require("@extenddb/dev");
const db = await start();                 // file-backed default
// const db = await start({ memory: true });   ephemeral
// const db = await start({ dbPath: "ci.db" }); explicit file
const client = new DynamoDBClient({
  endpoint: db.endpoint,
  region: db.region,
  credentials: db.credentials,
});
// ...
await db.stop();
```

Platform binaries ship as `optionalDependencies`
(`@extenddb/<platform>-<arch>`), so `npm install` is copy-only: no compiler,
no node-gyp, no postinstall downloads. On an unsupported platform the wrapper
falls back to `EXTENDDB_BINARY` or `PATH`, and that binary must be the
wrapper's release too. To use a binary that you build, build it from tag
`v<release>`, where `<release>` is the wrapper's version.

## GitHub Action

`action.yml` at the repository root is a JavaScript action. The comments at
the top of `github-action/main.js` and `github-action/post.js` say what each
step does.

The action at tag `vX.Y.Z` runs the `X.Y.Z` binary, as the launcher does, so
the action has no version of its own. The npm build matrix runs the action
against each platform's built binary (the `binary` input), in the
pull-request dry run and before each npm publish.

When you publish a release, tick "Publish this Action to the GitHub
Marketplace" on its release page. Before the first listing, an organization
owner accepts the GitHub Marketplace Developer Agreement.

## Testing

`test/launcher.test.js` runs against a real dev binary:

```bash
EXTENDDB_BINARY=/path/to/extenddb node test/launcher.test.js
```

It proves the contract's load-bearing clauses: file mode is the default and
persists across two server lifetimes, memory mode creates no files and is
genuinely ephemeral, and contradictory options are refused. It also proves
that a detached server outlives the process that started it and, on Linux
and macOS, is not in that process's group, keeps its stdout out of the
log, and stops when its pid is killed or `stop()` is called.
With fake binaries, it also proves that the wrapper refuses a binary of
another release before `serve` runs.

`test/action.test.js`, with `EXTENDDB_BINARY` set in the same way, runs
`github-action/main.js` and `github-action/post.js` with the files and the
variables that the runner gives them. `main.js` downloads the platform package
from a stand-in for the registry on 127.0.0.1, which serves a package that
holds `EXTENDDB_BINARY`.

## Releasing

The launcher versions **with** the server, off the same `vMAJOR.MINOR.PATCH`
tag the container release uses. The workspace version in the root `Cargo.toml`
is the source of truth; the tag must match it, `npm/package.json` must match
it too, and the publish workflow refuses anything else.

The alignment is deliberate. The five platform packages ship the server
binary, so a server release necessarily republishes all six, and the launcher
pins its `optionalDependencies` to its own version. An independent launcher
number could therefore only ever answer "which launcher", never the question
users actually ask, "which server is inside this". It is the same convention
esbuild and biome use, whose launchers pin their platform packages at the tool
version. The accepted cost: a launcher-only fix rides the next server release
rather than shipping under its own number.

The binary every platform package ships is the slim dev-mode build:

```
cargo build --release --locked --no-default-features --features sqlite,dev-mode -p extenddb
```

`release-publish.yml` runs steps 3 and 4 when a release PR merges
("Publishing with release-publish.yml" below). The steps below are the
manual flow, for a release by hand ("Releasing by hand"); each dispatch
waits for one approval.

Flow (mirrors the container release: candidate first, promotion is a
deliberate second step, each a separately approved workflow run):

1. Land the release state on `main`. With the release PR ("The release PR"
   below), the PR carries every change this step lists, the assembled
   upgrade notes included. Merging the release PR creates the tag `vX.Y.Z`
   on the merge commit and a draft GitHub release, which `release-publish.yml`
   publishes. By hand: bump the workspace version and the 13
   `=X.Y.Z` pins in the root `[workspace.dependencies]`, the version in
   `.release-please-manifest.json`, the workspace entries of `Cargo.lock`
   (`cargo update --workspace`) and the sample output in
   `docs/install-from-source.md`, regenerate the four license notices, and
   bump `npm/package.json` to match. A hand release that leaves the manifest
   behind makes `prepare-release-pr` refuse every later release PR. Tag that
   commit `vX.Y.Z` and push the tag (once only the App may create `v*` tags,
   an admin does this; see "Releasing by hand"). The tagged commit itself
   must carry the matching `npm/package.json`. The launcher runs only a
   binary of its own release.
   On a tag whose `package.json` lags the workspace version, the launcher
   tests would fail on every build leg. The publish gate refuses such a tag
   before any build. The container release uses the same tag. For a release
   that ships a catalog migration, the release commit also raises
   `RELEASED_THROUGH` to the last migration. That commit holds the checksum
   lines that the checksum test prints (CONTRIBUTING.md, "Adding a catalog
   migration"); `devtools/freeze-migrations --release-version X.Y.Z` makes
   both edits. The gate jobs of the release workflows run
   `devtools/check-released-through` on the tag and refuse it otherwise.
   In a release by hand, run `devtools/upgrade-notes assemble X.Y.Z` after
   the last PR of the release merges and before you bump the workspace
   version (it refuses a version that is not above it), and commit its
   changes in the release commit. The tag then carries the upgrade manual
   with the release's entries (`docs/manuals/upgrade-notes/README.md`). A
   note that merges later ships in the next release.
2. Rehearse first. Before the tag is pushed, run `devtools/release-dry-run`
   on the release commit (with the release PR, on its head commit before
   merging it, since the merge creates the tag): it runs the image
   workflows' gate and build steps on a developer's machine for the host's
   architecture (`--crates` adds the crates.io verify steps on the
   release's pinned toolchain), and a failure there costs a new commit, not
   a new version. Then dispatch `release-rehearsal.yml` from `main` with
   the tag the commit will get and the commit's SHA, or, after pushing the
   tag, dispatch `npm-publish`, `release-dev-image` and `release-image`
   (once per backend image) against it with `dry_run` checked. Each runs its
   gates and its builds as for the release (the image workflows: both
   architectures, smoke tests, scans and SBOMs; the npm workflow: the five
   platform binaries, their smoke tests and the launcher suite) and
   publishes nothing. The `protect-release-tags` ruleset blocks any update
   or deletion of a `v*` tag, so a rehearsal failure that needs a code
   change after the tag is pushed costs the version. With the release
   PR, CI runs these dry runs before the merge. Each push to the release
   PR's branch starts `release-rehearsal.yml`, which runs them on the
   pushed commit with the workflows' `commit` input. `release-pr.yml` has
   one check, `release-pr`, which the admin makes required on `main`. On
   the release PR it checks the branch (one version in the three
   manifests, Cargo.lock, the migration freeze, and only release-please's
   commit and at most push-release-pr's commit on top of `main`), then
   waits for the rehearsal of the PR's head and passes only if the
   rehearsal passed. In the merge queue it fails the release PR's entry
   unless the entry's tree is the tree of the release PR's head, so
   nothing queued ahead of it reaches the tagged commit; the queue drops
   the release PR, and the release workflow run of the next push to `main`
   rebuilds it. On any other PR or entry it checks only that
   `.release-please-manifest.json` and `Cargo.toml` name one version. The
   rehearsal's `crates` job runs the crates.io plan and package steps, so
   the release PR needs no local `--crates` run.
3. A maintainer dispatches the container and npm publish workflows
   independently against the tag; the crates.io workflow runs last, after
   `promote-image`. Dispatch the `npm-publish` workflow from `main` with the
   tag and `action: candidate`. The gate validates shape, existence,
   ancestry against `main`, and the version match. Five native runners
   build, smoke test, and run the full launcher suite against their own
   binary. Only after all five pass does the publish job enter the `npm`
   environment, which npm's trusted publishing names, and everything is
   published with provenance under the `candidate` dist-tag. Nothing reaches
   `latest`. The run then installs the candidate back from the public
   registry on all five platforms and requires both packages at `X.Y.Z`,
   verified registry signatures and provenance attestations on both, the
   binary reporting `X.Y.Z`, the launcher resolving its platform package on
   its own, and the launcher suite passing in both storage modes
   (`.github/workflows/npm-verify-matrix.yml`).
4. Dispatch `npm-publish` again with the same tag and `action: promote`. The
   gate additionally requires every package of the release to be on the
   registry at `X.Y.Z` with a provenance attestation whose signed statement
   names this repository, `main`, and `npm-publish.yml` or
   `release-publish.yml` (which calls it), and refuses to move `latest`
   backwards; the five verify legs run again; then the run re-reads every
   `latest`, adds and removes a transient tag on every package (a write,
   which proves the OIDC credential and the dist-tag permission on each
   entry before `latest` moves), moves `latest` to `X.Y.Z` on each platform
   package and the launcher with `npm dist-tag add` over the same OIDC
   credential, and reads every tag back from the registry. No maintainer
   login or token is involved. Re-running `promote` for the version `latest`
   already holds exercises the whole path and leaves every durable tag as it
   was.

Anyone with dispatch rights dispatches either step; a reviewer of
`release-approval` other than the dispatcher approves each run ("Approvals"
below). The release does not depend on one maintainer's npm account.

One-time registry and repo setup, in order: create the npm org `extenddb`.
The launcher ships as the scoped `@extenddb/dev` rather than an unscoped
`extenddb`, because npm's package-name similarity filter refuses the latter
against the long-established `extend` package. Publish each of the six
packages once as a `0.0.0` placeholder under the `placeholder` dist-tag from a
maintainer machine (npm needs the package to exist before a trusted publisher
can be configured). Create the GitHub environment `npm` with deployment branch
rule `main`; it holds no secrets.
Then on npmjs.com, for each of the six packages, add a trusted publisher for
GitHub Actions (organization `ExtendDB`, repository `extenddb`, workflow
`npm-publish.yml`, environment `npm`) with `npm publish` and "Allow npm
dist-tag" both allowed; the promote step fails naming that setting if it is
off.

### The release PR

`release.yml` keeps one PR, `chore(release): X.Y.Z`, open against `main`.
On every push to `main`, release-please (`release-please-config.json`,
`.release-please-manifest.json`) reads the conventional commit subjects since
the last release tag and rebuilds the PR on the new `main`
(`"always-update": true`).

Every release from `main` is a minor release (`"versioning":
"always-bump-minor"`), whatever the commit types: `docs/versioning.md` ships
a change that makes ExtendDB answer a request as DynamoDB does in a minor
release (or a patch release when it closes a security issue), and most
fixes are such changes. A `!` or a `BREAKING
CHANGE:` footer is listed in the changelog and does not make a major
release. For a patch or a major release, merge a commit whose body has a
`Release-As: X.Y.Z` footer; the next run proposes that version.
`prepare-release-pr` accepts only the next minor version or a version that
the message of a commit on `main` since the last release names in such a
footer, so a footer that a `BEGIN_COMMIT_OVERRIDE` block gains after the
merge is refused.

A change that `docs/versioning.md` allows only in a major release, such as
the removal of a deprecated item, needs a `Release-As: X+1.0.0` footer in
the same PR or before the next release. A patch release from `main` carries
everything merged since the last release, so ask for one only when every
commit since then is a change that `docs/versioning.md` ("What a release can
change") allows in a patch release: none adds an operation, a configuration
key, a CLI flag, a breaking catalog migration or a backup format version,
deprecates an item, raises the minimum Rust version, changes the behavior
that the README lists for a beta backend, ends support for a database
version, or changes how ExtendDB answers a DynamoDB request other than to
fix a security issue. `devtools/freeze-migrations` refuses only the breaking
migration; the release PR's reviewer checks the rest.

A release needs at least one commit that the changelog shows: a `feat`,
`fix`, `perf` or `revert` commit, a breaking change, or a commit with a
`Release-As:` footer. Commits of the other types (`build`, `chore`, `ci`,
`docs`, `refactor`, `style`, `test`) alone open no release PR. So a
dependency update that fixes a security issue is titled `fix(deps): ...`,
not `build(deps): ...`. To release with no such commit, merge a commit
`chore: release X.Y.Z` with a `Release-As: X.Y.Z` footer; the changelog
lists it under Chores. CONTRIBUTING.md says how release-please reads a PR
description.

The PR changes `CHANGELOG.md` and every line between
`x-release-please-start-version` and `x-release-please-end` markers: the
workspace version and the 13 pins in `Cargo.toml`, and two lines of sample
output in `docs/install-from-source.md`. By JSON path it also changes
the version and the five pins in `npm/package.json`. A version shortly
after the word `extenddb` in `docs/`, `docker/` or `README.md` (sample
output, an image tag) that is not between markers keeps the old version,
and `doc_version_literals` fails on the release PR. A stale pin in
`Cargo.toml` fails cargo. Nothing checks other versions. A new line that
carries the version in one of these files needs markers. A new file that
carries the version also needs an entry in `extra-files` in
`release-please-config.json` (markers, or a JSON path for a JSON file). The
checks on release-please's commit read their list of files from that config
on `main`, so the entry is all they need.

Three more jobs then finish the PR. The first, `prepare-release-pr`, refuses
the PR's branch unless it is one release-please commit on top of `main` that
changes only `CHANGELOG.md` and the version lines, and refuses a version
other than the next minor version after the highest release tag on `main` or
a higher version that a `Release-As:` footer on `main` since that tag names.
Do not push to the branch: a commit pushed there stops the jobs until the
next push to `main` rebuilds the branch. The job then makes `Cargo.lock`
(`cargo update --workspace`; it fails if an entry other than the workspace
crates changes), the four license notices, and the migration freeze
(`devtools/freeze-migrations --release-version X.Y.Z`, CONTRIBUTING.md
"Adding a catalog migration"). The second job, `assemble-notes`, runs
`devtools/upgrade-notes assemble X.Y.Z` for the PR's version (the upgrade
manual, below). It runs on the parent of release-please's commit, and first
checks that `main`, fetched to a depth of 200, reaches the parent. Then it
runs the parent's `devtools/upgrade-notes`, and reads the PR's branch as
data. The only other code it runs is the pinned `actions/upload-artifact`.
Its `GITHUB_TOKEN` has no permission. Like
every job, it has the Actions runtime token, with which a step can write
artifacts and caches in `main`'s scope. It gives the SHA-256 digest of its
patch as its output. The third job,
`push-release-pr`, refuses a change to any file that
`.github/release-pr-files.txt` does not list, and checks the content again:
in `Cargo.lock` only the workspace crates' versions may change, and in the
migration files only the `RELEASED_THROUGH` line and `Released` entries
added at the end of each table. Then it applies the patch of
`assemble-notes` if its digest is the one that job gave, and commits the
result to the PR's branch: push-release-pr's commit. Until that commit
lands, the checks on release-please's own commit fail on the stale
`Cargo.lock`; the checks that count are those on the head commit after it.
The freeze refuses a breaking migration in a patch release; merge a commit
with a `Release-As:` footer that names the next minor version, which
overrides the older footer.

A security fix ships in the next release from `main` with everything merged
since the last one, and it is public on `main` before that release ships.

The release PR also carries the upgrade manual
(`docs/manuals/07-upgrade-manual.md`) of its version. Each PR that changes
behavior adds a note file under `docs/manuals/upgrade-notes/`, not an entry
in the manual (CONTRIBUTING.md). `assemble-notes` moves the notes on `main`
into the manual as `vX.Y.Z:` entries, deletes the note files and writes the
version into `docs/manuals/upgrade-notes-assembled.txt`. The text that names
the version in "Current Status", "General Upgrade Procedure" and "Rollback
Procedure" links to these entries, which do not exist before the assembly.
So a maintainer writes it in `docs/manuals/upgrade-notes/manual-edits.toml`,
in a normal PR before the release, and the assembly makes those edits first
(`docs/manuals/upgrade-notes/README.md`). A note PR can merge at any time.
Each push to `main` rebuilds the release PR with the notes on `main`, and a
note that merges after the release PR ships in the next release. A
`Release-As:` footer changes the version of the entries on the next run.
Change the version that `manual-edits.toml` names in the same PR. The release
PR's reviewer reads the manual: the edits, and the `### vX.Y.Z:` entries of
the PR's version. `devtools/upgrade-notes check` refuses a manual entry
above the workspace version, and a version above it in
`docs/manuals/upgrade-notes-assembled.txt`. So it refuses an assembly merged
on `main` before its release. It also makes the edits and refuses an edited
manual that `assemble` would refuse. When `assemble` refuses on `main` (a
malformed note or edit), `push-release-pr` does not run and the release PR
fails `release-pr` on `Cargo.lock`. The cause is in the `assemble-notes` log
of the `release.yml` run, and the fix is a PR on `main`.

The PR is reviewed and merged like any other. Its reviewer reads the
changelog and the version: release-please takes a merged PR's commit message
from a `BEGIN_COMMIT_OVERRIDE` block in that PR's description, which can be
edited after the merge, so such a block can change the changelog and carry
a `Release-As:` footer. Each push to `main` rebuilds the PR, and the jobs
push to its branch again. The `main` ruleset's `require_last_push_approval`
requires an approval of the most recent push, by someone other than the one
who pushed it, and GitHub also dismisses an approval when the PR's merge
base changes. So approve the PR after the last push to its
branch, and merge it with no merge to `main` in between. Merging it creates
the tag `vX.Y.Z` on the merge commit and a draft GitHub release whose body
is the changelog section. If the tag already existed on another commit,
release-please keeps it and the run fails; do not publish that tag or its
draft release. When the tag is on the merge commit, the run dispatches
`release-publish.yml`, which publishes the tag ("Publishing with
release-publish.yml" below). The manual procedure of steps 3 and 4,
`promote-image` and "Releasing to crates.io" stays for recovery
("Releasing by hand" below).

A `v*` tag made by hand also stops releases. On a commit on `main`, at or
above the release PR's version, it makes `prepare-release-pr` refuse every
release PR. The `protect-release-tags` ruleset forbids deleting a tag, so only
an admin can remove a stray one.

One-time setup. The first two items apply as the changes of #1395 merge.
The others switch the release PR on, in this order, once all of #1395 is
merged; until then releases are made by hand, and maintainers push the
tags as before.

- Repository settings: allow squash merging only, and set its default
  commit message to "Pull request title and description" (API:
  `squash_merge_commit_title=PR_TITLE`, `squash_merge_commit_message=PR_BODY`),
  so the subjects release-please reads are the titles the PR title check
  validated and the footers it reads are in the PR descriptions. The `main`
  ruleset's allowed merge methods become `squash` only; the merge queue
  already merges by squash.
- Required checks on `main`: the PR title check's `conventional` and
  `release-pr.yml`'s `release-pr`, both from the GitHub Actions app. Add
  them to the branch protection rule of `main` (Settings > Branches), not to
  the `main` ruleset: the branch protection holds the other required checks
  and the merge queue. A PR that was open before `release-pr.yml` merged has
  no `release-pr` result until its next push, or a close and reopen. Make
  the check required after the open PRs have been updated, or update them
  afterwards.
- A GitHub App owned by the organization, installed on this repository only,
  with read and write access to contents, pull requests, issues and
  workflows, and no other permission (Metadata read is mandatory). A PR that
  the default `GITHUB_TOKEN` opens starts no workflow, so the release PR
  would get no CI. release-please creates the draft release on the release
  PR's merge commit, and GitHub refuses that for an App token without the
  workflows permission when the commit adds or modifies a file under
  `.github/workflows` relative to `main`, which it does once `main` has
  moved past it with a workflow change. The release-please job's token asks
  for that permission, so creating the token fails until the App has it: an
  App created before this needs the permission added and the new permission
  accepted on its installation before `RELEASE_APP_CLIENT_ID` is set. With
  these permissions the App can open, update and review PRs, push to any
  branch that no ruleset protects, and create and edit tags and releases. It
  cannot push to `main` or approve an environment.

  The workflows permission adds this: a workflow file that the App pushes to
  a branch no ruleset protects runs on that push, and its jobs can raise
  their `GITHUB_TOKEN` to `statuses: write` and `checks: write`. Those
  results post as the GitHub Actions app, to which all of `main`'s required
  checks are pinned, so such a workflow can post a passing result for them
  on any commit. It reaches no stored secret: every environment admits only
  `main`, and there are no repository-level or organization secrets.
  The three jobs that hold the App's private key (`release-please` and
  `push-release-pr` in `release.yml`, `notes` in `release-publish.yml`) can
  each mint a token with every permission of the installation, so the key
  gives this power wherever it is used.
- A GitHub environment `release-please` with deployment branch rule
  `branch: main`, no required reviewers and administrator bypass off
  ("Allow administrators to bypass configured protection rules"), and no
  secrets. Only the three jobs that mint the App's token name this
  environment.
- The App's private key in AWS Secrets Manager, as the JSON key
  `private_key` of the secret that `release.yml` names. An AWS role, also
  named in `release.yml` and `release-publish.yml`, trusts only the
  `release-please` environment through the OIDC `sub` claim and may read
  only that secret. Build the JSON and rotate the key as the header of
  `project-status-sweep.yml` says.
- A new tag ruleset, `release-tag-creation`, on `refs/tags/v*` with the one
  rule "Restrict creations" and the App as its only bypass actor
  ("Always allow"). Clear the rules that GitHub selects by default for a new
  ruleset. Today anyone with write access can create a `v*` tag. A bypass
  actor bypasses every rule of its ruleset, so the creation rule cannot go
  into `protect-release-tags`, which keeps no bypass actors and still
  forbids every update and deletion of a `v*` tag.
- A branch ruleset on `release-please--branches--main--components--extenddb`
  with the rules "Restrict creations", "Restrict updates" and
  "Restrict deletions", and the release App as its only bypass actor
  ("Always allow"), so that only release-please and push-release-pr push to
  the release PR's branch. Clear any other rule that GitHub selects by
  default, such as "Block force pushes"; the App bypasses it anyway, and
  "Restrict updates" stops everyone else. `release-pr` checks the commits'
  authors and files, which a push by hand could imitate.
- The merge queue keeps "Only merge non-failing pull requests" on. With
  it off, a failing release PR entry merges with the entries behind it.
- Last, the repository variable `RELEASE_APP_CLIENT_ID` with the App's client
  id (the App's settings page, "Client ID"). Until it is set, every job of
  `release.yml` is skipped, so `release.yml` can be on `main` before the
  rest of the setup. Set it only after `release-pr` is a required check.

### Publishing with release-publish.yml

Merging the release PR creates the tag and the draft release, and the
`publish` job of that `release.yml` run dispatches `release-publish.yml`
from `main` with the tag. The run publishes the tag. When `release.yml`
fails before its `publish` job, nothing is dispatched: read that run, and
if the tag is on the merge commit, dispatch `release-publish.yml` with the
tag (it then needs an approval). The automatic dispatch uses
`GITHUB_TOKEN`, so the run's actor is `github-actions[bot]`.
Anyone with write access can also dispatch it, to retry a release:

```
gh workflow run release-publish.yml --ref main -f tag=vX.Y.Z
```

The run starts from a dispatch, not from `workflow_run`: crates.io refuses
trusted publishing from a `workflow_run` run. A dispatch on `main` also
keeps the signing identity (`<called file>@refs/heads/main`, trigger
`workflow_dispatch`), the environments' branch rule and the trusted
publisher entries as they are.

What maintainers do for a release, in order:

1. When the release needs text that names its version in the upgrade
   manual, merge a PR that writes it in
   `docs/manuals/upgrade-notes/manual-edits.toml` ("The release PR" above).
   Each push to `main` rebuilds the release PR, with the notes and these
   edits in its manual. Note PRs can merge at any time.
2. Wait until `release-pr` passes on the release PR. The rehearsal it waits
   for includes the crates.io plan and package steps.
3. Review the release PR: the version, the changelog, the migration freeze,
   and the manual: `docs/manuals/upgrade-notes/` holds only its README, the
   edits read as intended, and each `### vX.Y.Z:` entry above the last
   release names the PR's version. Approving it is the decision to release:
   once queued, it merges and publishes without another step. Approve it
   and queue it while no other PR is queued.
4. Watch the `release-publish` run. It needs no approval. Its `notes` job
   publishes the release.
5. Add the highlights to the body of the published release.

The run does what steps 3 and 4 of the manual procedure and the container
release do by hand:

1. `target` checks the tag. With `require_rehearsal` (the default), the
   tagged commit's tree must be the tree of the release PR's head, and that
   head's rehearsal must have passed. A release PR merged outside the
   queue after `main` moved therefore does not publish.
2. `release-image` for each backend image, `release-dev-image` and
   `npm-publish`, called with the tag.
3. One verify job per artifact. For each backend candidate and the dev image:
   the revision and version labels, the keyless signature (from
   `release-image`, `release-dev-image` or `sign-image` on `main`, in
   `ExtendDB/extenddb`), and `extenddb version`. For npm, the `npm` call
   itself installs the candidate back on five native runners
   (`npm-verify-matrix.yml`, step 3 of the npm flow above).
4. `promote-image` for each backend image, after that image's verify job,
   with the digest its release run returned. `latest` moves only when the tag
   is the highest `vX.Y.Z` tag whose commit is on `main`.
5. `npm-latest`, when `latest` moves, calls `npm-publish` with
   `action: promote` (step 4 of the npm flow above): its gate checks each
   package's attestation and refuses a `latest` that is ahead of the
   version, it verifies again, and it moves `latest` on the six packages.
6. `release-crates`, after the PostgreSQL image is promoted.
7. `notes` writes the behavior changes, the image digests read back from
   Docker Hub and the `cosign verify` command into the draft release, between
   two HTML comment markers, so a rerun replaces its own block. Then it
   publishes the release, with `--latest` when `latest` moves and
   `--latest=false` otherwise. A higher release that became the latest
   after `target` ran stays the latest. It edits the release with the
   release App's token, which it mints in the `release-please` environment as
   `release.yml` does: GitHub refuses the edit with `GITHUB_TOKEN` once
   `main` has changed a workflow file after the tagged commit. It does not
   edit a published release, so a rerun after the release was published
   fails in `notes` and changes nothing.

A failure in one artifact stops that artifact's later jobs and `notes`. A
PostgreSQL image failure also stops `crates`, because its gate reads the
promoted `extenddb-postgres:X.Y.Z`. A higher `vX.Y.Z` tag on `main`, a stray
one included, keeps `latest` where it is on the backend images and npm; the
run still ends green, and the `target` job shows a warning. The dev image
moves its own `latest` unless Docker Hub has a higher published version,
whatever the git tags say.

Approvals. The approval of the release PR is the decision to release. The
`main` ruleset asks for one approval of the last push, and the App makes
that push, so any code owner can approve it. After that, the run that
`release.yml` dispatches needs no step by a person: the publishing
environments `dockerhub`, `ghcr`, `npm` and `crates-io` have no required
reviewers.

A run that a person starts needs two people, the one who starts it and one
approver, and one approval. Each publishing workflow that a person can
dispatch (`release-publish`, `release-image`, `release-dev-image`,
`npm-publish`, `promote-image`, `release-crates`, `sign-image`,
`ghcr-mirror`, and a dispatch of `dockerhub-description`) starts with an
`approval` job, and its other jobs wait for it:

- For a run that a person dispatched, the job runs in the `release-approval`
  environment, which has required reviewers and `prevent_self_review`. Its
  step, the composite action `.github/actions/second-person-approval` that
  all nine workflows share, then reads the run's approvals and fails unless
  someone other than the run's actor and its triggering actor approved. It
  also fails when the actor is a bot (a workflow dispatched the run, which
  only the automatic release path may do) and on a rerun ("Re-run all
  jobs"); dispatch a new run instead. "Re-run failed jobs" does not rerun a
  passed approval job.
- When `release-publish` calls the other workflows (it sets their
  `workflow_call` input `called`, which a dispatch cannot set), and for dry
  runs and rehearsals, the job runs in `release-auto`, an environment with no
  protection rules, and checks nothing. It always runs, because a skipped
  job would skip every job after it. So a release by hand also takes one
  approval.

`release-publish` needs no approval only for a run whose actor and
triggering actor are `github-actions[bot]` (a dispatch made with
`GITHUB_TOKEN`) and that keeps `require_rehearsal`. Another workflow could
make such a dispatch, but `target` then publishes only a tag on a merged,
rehearsed release PR, which the release PR's approval already covered.

Two limits. `GITHUB_TOKEN` itself can push to GHCR (`packages: write`) and
make attestations, so a workflow on any branch that asks for those
permissions can write a `ghcr.io/extenddb/*` tag without an approval; the
approval gate covers Docker Hub, npm, crates.io and the signing identity.
And a manual dispatch that waits for its approval holds its concurrency
group, so the automatic run's call of the same workflow waits behind it:
approve or cancel a manual run before a release PR merges.

Recovery. "Re-run failed jobs" on the same run finishes a release while the
build artifacts exist (one day). `npm-publish` skips a package version that
is on npm with the same contents, so a rerun also finishes a partial npm
publish. A new dispatch finishes a release only if nothing was published
yet: `release-image` refuses a candidate that its run did not build, and
`npm-publish` refuses a version that is on npm with other contents, which
rebuilt binaries can give. "Re-run failed jobs" also needs `target` and
`approval` to have passed: a person's rerun of either asks for an approval
and is then refused, so dispatch a new run. "Re-run all jobs" is refused the
same way. If a newer release moved npm `latest` before a rerun, `npm-latest`
refuses to move it back (its gate, and its promote job seconds before the
write) and `notes` does not run: publish the draft with `--latest=false` and
add its tables by hand. Do not dispatch while the run for the tag is pending
or running: a second run for the tag waits for it, and then fails for the
same reasons. To stop a release, cancel its run and disable the workflow
(`gh workflow disable release-publish.yml`); otherwise anyone with write
access can start the approved release again, by rerunning `release.yml`'s
`publish` job or by a dispatch from another workflow. Otherwise finish by
hand: `promote-image` with the digest and candidate tag from the run's
summary, a dispatch of `npm-publish` with the tag and `action: promote`
(step 4 of the npm flow), and "Releasing to crates.io" below.

Partial releases. Once the candidates are published, the backend and npm
candidates and the dev image, with `latest`, are public. A verify job that
finds a defect stops only its own artifact's promotion, and the version is
then released in part. The tag cannot move, so the next release fixes the
defect, and the upgrade manual records which artifacts of the version were
published.

Setup, in this order (this section and "The release PR" above):

1. As #1464 merges: the merge settings and the required check
   `conventional`. As #1468 merges: the required check `release-pr`.
2. Before this workflow merges: the environment `release-approval`, with
   deployment branch rule `branch: main`, the maintainers who may approve a
   manual release as required reviewers, "Prevent self-review" on, and
   "Allow administrators to bypass configured protection rules" off. A job
   that names a missing environment creates it with no protection rules;
   the approval step then finds no approval and every manual run fails.
3. After this workflow merges: remove the required reviewers from
   `dockerhub`, `ghcr`, `npm` and `crates-io`. Until then, every run also
   waits for those reviewers at each wave, as the manual dispatches do
   today. Removing them before this merges would leave today's manual
   dispatches with no second person. Keep each environment's branch rule
   `branch: main`, and turn "Allow administrators to bypass configured
   protection rules" off on each of them (today it is on for `dockerhub`,
   `ghcr` and `npm`). With bypass on, an administrator could run a branch
   copy of a publishing workflow, without its `approval` job, in one of
   these environments; npm's and crates.io's trusted publishers match the
   workflow file and the environment, not the branch. The check of the four
   environments in "Repository settings for crates.io" below confirms the
   result.

   Before you remove the reviewers, settle the runs of the eight publishing
   workflows that have not completed: approve or reject each run that waits
   for one of these environments, and let the queued and running ones
   finish. Repeat this loop until it prints nothing:

   ```bash
   wfs=(release-image release-dev-image npm-publish promote-image
        release-crates sign-image ghcr-mirror dockerhub-description)
   for wf in "${wfs[@]}"; do
     gh run list -R ExtendDB/extenddb --workflow "$wf.yml" --limit 200 \
       --json status,url --jq '.[] | select(.status != "completed")
                               | "\(.status) \(.url)"'
   done
   ```

   Then delete the runs of those workflows from the last 30 days that did
   not succeed, and every `dockerhub-description` run of those 30 days. A
   person with write access can re-run a run for 30 days, and a run of a
   workflow file from before this stack has no `approval` job. A re-run of
   a run that succeeded publishes nothing new: the image and npm workflows
   refuse to overwrite a version and move `latest` only forwards, and
   crates.io refuses a version it has. `dockerhub-description` is the
   exception; a re-run would put back an older Overview. Both loops read
   and delete only runs of these eight workflows. This one runs in the same
   shell as the first, for `wfs`, and needs GNU `date`.

   ```bash
   since=$(date -u -d '30 days ago' +%F)
   for wf in "${wfs[@]}"; do
     keep=success
     [ "$wf" = dockerhub-description ] && keep=none
     gh run list -R ExtendDB/extenddb --workflow "$wf.yml" --limit 200 \
       --created ">=$since" --json databaseId,status,conclusion \
       --jq ".[] | select(.status == \"completed\" and .conclusion != \"$keep\")
             | .databaseId"
   done | xargs -r -n1 gh run delete -R ExtendDB/extenddb
   ```

   `release-auto` needs no setup; the first run that names it creates it.
4. Switch the release PR on ("The release PR", one-time setup): the App
   and its key in AWS Secrets Manager, the `release-please` environment,
   the `release-tag-creation` ruleset, the release branch ruleset, and last
   `RELEASE_APP_CLIENT_ID`. Until the variable is set, releases are made by
   hand ("Releasing by hand").
5. Within two days before the first run of `release-publish.yml`, add the
   trusted publishers: before you approve the first release PR, or before a
   whole release by hand ("Releasing by hand"), whichever comes first. npm
   and crates.io match a trusted publisher against the workflow that
   started the run, which is `release-publish.yml`. Add a
   second trusted publisher to each of the six npm packages: repository
   `ExtendDB/extenddb`, workflow `release-publish.yml`, environment `npm`,
   allowed actions `npm publish` and `npm dist-tag`. npm gives an entry
   created after 2026-09-03 only `npm stage publish` until these two are
   selected, and an entry expires when nothing publishes through it within
   two days of its creation. Add one to each crate as well: workflow
   `release-publish.yml`, environment `crates-io`. The existing entries of
   `npm-publish.yml` and `release-crates.yml` stay, so their manual
   dispatches keep working.

The AWS roles `ExtendDBDockerHubPublisher` and
`ExtendDBEcrPublicGitHubPublisher` trust the `dockerhub` and `ghcr`
environments through the OIDC `sub` claim,
`repo:ExtendDB/extenddb:environment:<name>`. A called job has the same
`sub`, and the trust policies do not name a workflow file, so they do not
change. If the repository later opts in to immutable subject claims, `sub`
changes for every workflow and both policies must change with it.

### Releasing by hand

Each step of a release can still be done by a maintainer, with one
approval for each dispatch:

- A failed run: "Re-run failed jobs", or a dispatch of `release-publish.yml`
  from `main` with the tag ("Recovery" above).
- One artifact: `release-image`, `release-dev-image`, `npm-publish`,
  `promote-image` and `release-crates` keep their dispatch triggers, and a
  dispatch from `main` with the tag publishes that artifact as in the
  manual procedure (steps 3 and 4, `promote-image`, "Releasing to
  crates.io"). `npm-publish` and `release-crates` keep their own trusted
  publisher entries; the image workflows use the AWS roles and Docker Hub.
- A whole release: a maintainer opens a PR that makes the release-please
  changes by hand, as for 1.0.0 and 1.1.0 (step 1 of the npm flow lists
  them, `.release-please-manifest.json` included). After it merges, push
  the tag `vX.Y.Z` on its merge commit, create the draft release that
  `notes` fills and publishes (`gh release create vX.Y.Z --draft
  --verify-tag --notes ""`), and dispatch `release-publish.yml` with the
  tag and `require_rehearsal` cleared: `gh workflow run release-publish.yml
  --ref main -f tag=vX.Y.Z -f require_rehearsal=false`. `notes` needs the
  release App (`RELEASE_APP_CLIENT_ID`, the key and the role). Without it,
  the run ends red after it publishes the artifacts. A maintainer then
  writes the notes from the job summary and publishes the draft by hand.
- A run of `release-publish.yml` (a whole release, or a dispatch after a
  failed run) needs the trusted publishers of setup step 5. Without them
  npm refuses to publish in the first wave and crates.io after the images
  are promoted, so the version ships in part. Until they exist, release one
  artifact at a time (the item above).
- Once `RELEASE_APP_CLIENT_ID` is set, two of those steps need an admin.
  `release-pr` fails such a PR in the merge queue, because it changes the
  manifest and is not release-please's branch: an admin merges it outside
  the queue, or takes `release-pr` off the required checks for that merge
  and puts it back after. And only the App may create `v*` tags
  (`release-tag-creation`): an admin adds a bypass to that ruleset, pushes
  the tag, and removes the bypass.

## Releasing to crates.io

The workspace crates publish to crates.io together, at the workspace
version. Each internal dependency requires exactly that version
([ADR-0029](../docs/adr/0029-crates-io-packaging.md)). crates.io has no
candidate stage, and it never replaces a version. So the crates are the
last step of a release, after `promote-image` promotes the images.

`devtools/publish-crates` publishes the crates in two modes. The token mode
publishes the first version of each crate, and the workflow publishes each
later version:

- The `release-crates` workflow publishes new versions of the crates that
  crates.io has. It uses trusted publishing, so no API token exists.
- A maintainer publishes each new crate with an API token and
  `devtools/publish-crates --new-crates`. Trusted publishing cannot create
  a crate. This mode never publishes a crate that crates.io has. For a
  crate that requires trusted publishing, crates.io refuses a new version
  published with an API token.

### Repository settings for crates.io

The release depends on these settings of this repository. Check them before
you add a trusted publisher on crates.io. A job that names a missing
environment creates it with no protection rules.

- The environment `crates-io` allows deployments from `main` only, and it
  holds no secrets. A dispatched `release-crates` run waits first for its
  `approval` job, in `release-approval`, which has required reviewers and
  prevent self-review, so the maintainer who dispatches a run cannot
  approve it ("Approvals" under "Publishing with release-publish.yml").

  ```bash
  gh api repos/ExtendDB/extenddb/environments/release-approval \
    --jq '{can_admins_bypass, rules: [.protection_rules[] | {type, prevent_self_review, reviewers: [.reviewers[]? | .reviewer.login // .reviewer.slug]}]}'
  gh api repos/ExtendDB/extenddb/environments/crates-io/deployment-branch-policies \
    --jq '.branch_policies[] | "\(.type):\(.name)"'
  ```

  The first command prints `can_admins_bypass` false and a
  `required_reviewers` rule with `prevent_self_review` true. The second
  command prints only `branch:main`.
- After setup step 3 of "Publishing with release-publish.yml", the four
  publishing environments allow deployments from `main` only, have no
  required reviewers, and do not let administrators bypass them.

  ```bash
  for env in dockerhub ghcr npm crates-io; do
    gh api "repos/ExtendDB/extenddb/environments/$env" \
      --jq '{name, can_admins_bypass, rules: [.protection_rules[].type]}'
    gh api "repos/ExtendDB/extenddb/environments/$env/deployment-branch-policies" \
      --jq '.branch_policies[] | "\(.type):\(.name)"'
  done
  ```

  For each environment, the first command prints `can_admins_bypass` false
  and no `required_reviewers` rule, and the second prints only
  `branch:main`.
- The tag ruleset `protect-release-tags` is active on `refs/tags/v*`. It
  blocks the deletion and the update of those tags, and it has no bypass
  actors. So a release tag cannot move to another commit.

  ```bash
  gh api repos/ExtendDB/extenddb/rulesets \
    --jq '.[] | select(.name == "protect-release-tags") | {id, target, enforcement}'
  gh api repos/ExtendDB/extenddb/rulesets/<id from the first command> \
    --jq '{enforcement, bypass_actors, include: .conditions.ref_name.include, rules: [.rules[].type]}'
  ```

  The second command prints the enforcement `active`, an empty
  `bypass_actors` list, the pattern `refs/tags/v*`, and the rules
  `deletion` and `update`.

### Each release

`release-publish.yml` calls `release-crates` after the PostgreSQL
promotion. By hand, after `promote-image` promotes the images of the
release:

1. A maintainer dispatches the `release-crates` workflow
   (`.github/workflows/release-crates.yml`) from `main`, with the release
   tag as input.
2. The `gate` job checks that the run comes from `main`. It checks the tag
   as `npm-publish` does. The tag must have the strict shape and exist, and
   its commit must be on `main`. Its version must equal the workspace
   version.
3. The gate reads `docker.io/extenddb/extenddb-postgres:X.Y.Z` without
   credentials. The revision label of that image must be the tagged commit.
   The gate also runs `devtools/check-released-through`.
4. Then `devtools/publish-crates --dry-run` plans the run, and the gate
   writes the tag, the commit and the plan to the job summary. The plan
   fails when a crate on crates.io accepts API tokens. A new crate does not
   fail the gate, and the plan shows the stop before it.
5. The `verify` job holds no credentials. It builds every package from its
   tarball with `cargo package --workspace --locked`, and it runs
   `devtools/check-crate-packages`. It records the SHA-256 of the package of
   each crate that crates.io receives, the tagged commit and the toolchain,
   in the artifact `crate-sha256`.
6. When the plan has a crate to publish, the `publish` job enters the
   `crates-io` environment (a dispatched run was approved before its gate,
   in its `approval` job). The `publish` job packages the crates again
   without compiling them, and it runs `devtools/check-crate-packages`. It
   stops unless each package has the recorded SHA-256.
7. Then the `publish` job receives a crates.io token through trusted
   publishing. `devtools/publish-crates --no-verify` plans the run again,
   and it publishes the crates in dependency order, up to the first new
   crate. It compares each uploaded package with the recorded SHA-256. The
   token expires 30 minutes after the job receives it, and the job revokes
   it when it ends.
8. When no new crate stopped the run, the `index` job compares the
   checksum of each crate's version in the crates.io index with the
   recorded SHA-256. Then the `smoke` job runs
   `cargo install extenddb --version X.Y.Z --locked` with an empty cargo
   home. It checks the version, the commit and `test-hooks disabled` in the
   output of `extenddb version`. It also checks that no
   `backup-test-hooks` line appears.
9. When the run stopped before a new crate, the `new-crate` job reports
   the stop and points at the token steps in the job summary. Then the job
   fails the run.

The plan of the `publish` job decides between steps 8 and 9, because the
script reads crates.io again before its first upload. A token run can
publish the gate's new crate between the gate and the `publish` job. The job
then publishes the rest of the release, and `index` and `smoke` run. When
the run skips `publish`, the gate's plan decides.

The script skips each version that crates.io has. So a run that stopped
part way can be dispatched again.

### A release that adds a crate

Trusted publishing cannot create a crate. So a release that adds a crate
takes three runs:

1. The `release-crates` run publishes the crates before the new crate, and
   it stops before the new crate. In an automatic release this is the
   `crates` job of the `release-publish` run, which fails there.
2. A maintainer publishes the new crate with an API token, as the next
   section describes. That run skips each crate that crates.io has at this
   version, and it stops before the next crate that needs a new version.
3. A second dispatch of `release-crates`, with its approval, publishes the
   rest of the release. Its gate fails until the new crate requires trusted
   publishing. In an automatic release, use "Re-run failed jobs" on the
   `release-publish` run instead: its `crates` job then publishes the rest,
   and `notes` runs. A new `release-publish` dispatch would fail, because
   the images are already published.

When a crate that crates.io has comes between two new crates, steps 2 and
3 repeat for the second new crate.

### Publishing new crates with an API token

The first publish of the workspace uses these steps for all 14 crates. A
later release uses them for each new crate. Both come after
`promote-image` for the release.

You need Python 3.11 or later, rustup and the GitHub CLI. You also need a
crates.io account, from a sign-in with GitHub, with a verified email
address. crates.io refuses a publish from an account without one. Before
the first publish, an owner of the ExtendDB GitHub organization allows
crates.io's GitHub OAuth app for the organization. A GitHub team can then
own the crates.

1. Use the `release-crates` run that stopped before the new crate. For the
   first publish, dispatch it as in "Each release". Its `verify` job records
   the SHA-256 list, the tagged commit and the toolchain in the artifact
   `crate-sha256`. Note the ID of the run. The run keeps the artifact for 7
   days. After that, dispatch `release-crates` again for a new artifact.
2. On crates.io, create an API token (Account Settings, API Tokens, New
   Token):
   - Scopes: `publish-new` only. So the token cannot publish a new version
     of a crate that crates.io has.
   - Crates: the pattern `extenddb*` for the first publish, or the name of
     the new crate for a later one.
   - Expiration: "Custom...", with the date of the next day.
3. Fetch the tag into a new directory, build the packages there, and
   compare them with the list of the `verify` job. The block fetches the
   tag by its full ref and checks it out detached. Before any command from
   the new directory runs, the block stops unless the checked-out commit is
   the commit in the artifact. So the code of a branch with the name of the
   tag never runs. The block takes the toolchain from the artifact, so it
   packages with the toolchain of the `verify` job. It accepts only a
   toolchain of the form X.Y.Z. No build of dependency code runs in the new
   directory. The comparison stops the procedure before any upload when
   this machine writes other bytes.

   The block packages with an empty cargo home, so cargo reads no stored
   token. Cargo still reads .cargo/config.toml in the new directory and in
   each parent directory, which includes ~/.cargo/config.toml when the new
   directory is under your home directory.

   ```bash
   TAG=vX.Y.Z
   RUN_ID=<the ID of the run from step 1>
   SUMS="$(mktemp -d)" && SRC="$(mktemp -d)" \
     && gh run download "$RUN_ID" --repo ExtendDB/extenddb --name crate-sha256 --dir "$SUMS" \
     && grep -qxE '[0-9]+\.[0-9]+\.[0-9]+' "$SUMS/TOOLCHAIN" \
     && git init -q "$SRC" && cd "$SRC" \
     && git fetch --depth 1 https://github.com/ExtendDB/extenddb.git "refs/tags/$TAG:refs/tags/$TAG" \
     && git checkout -q --detach "refs/tags/$TAG" \
     && test "$(git rev-parse HEAD)" = "$(cat "$SUMS/COMMIT")" \
     && export RUSTUP_TOOLCHAIN="$(cat "$SUMS/TOOLCHAIN")" \
     && rustup toolchain install "$RUSTUP_TOOLCHAIN" \
     && export CARGO_HOME="$(mktemp -d)" \
     && cargo package --workspace --no-verify --locked \
     && devtools/check-crate-packages \
     && (cd target/package && sha256sum --check --strict "$SUMS/SHA256SUMS") \
     && devtools/publish-crates --new-crates --dry-run --version "${TAG#v}" --sha256sums "$SUMS/SHA256SUMS" \
     && echo "Ready: $TAG is commit $(git rev-parse HEAD), and the packages have the bytes of the verify job."
   ```

4. Run the next line only after the block prints its last line, in the
   same shell. The command is one line, so `read` takes the token from the
   keyboard and never from a pasted line. The line asks for the token,
   gives it to the publish command only, and then removes it from the
   shell.

   ```bash
   printf 'crates.io token: ' && read -rs CARGO_REGISTRY_TOKEN && echo && CARGO_REGISTRY_TOKEN="$CARGO_REGISTRY_TOKEN" devtools/publish-crates --new-crates --no-verify --version "${TAG#v}" --sha256sums "$SUMS/SHA256SUMS"; unset CARGO_REGISTRY_TOKEN
   ```

   With `--no-verify`, cargo publishes without a build. So no build script
   or procedural macro runs while the token is in the environment. The
   script compares each uploaded package with the list. By default,
   crates.io accepts 5 new crates at once and then one every 10 minutes. So
   the 14 crates of the first publish take about 90 minutes. The script
   waits after each 429 answer, up to 2 hours in total.
5. Revoke the token on crates.io at once. The next steps use the browser
   session.
6. Check the settings in "Repository settings for crates.io".
7. On the Settings tab of each new crate on crates.io:
   - Add a second named owner. That maintainer signed in to crates.io
     before, and accepts the invitation.
   - Add the team `github:extenddb:extendb-committers`. A team owner can
     publish and yank, but cannot change the owners. The maintainer who adds
     the team is a member of `extendb-committers` or an owner of the
     ExtendDB organization. That maintainer also grants crates.io the GitHub
     scope `read:org`.
   - Add two GitHub trusted publishers: repository owner `ExtendDB`,
     repository name `extenddb`, workflow filename `release-crates.yml`,
     and the same with `release-publish.yml`, each with `crates-io` in the
     field "Environment name (optional)". The form marks the environment
     as optional. Fill it in, because a publisher without it gives a token
     to a run of that workflow from any branch.
   - Select "Require trusted publishing for all new versions", so that
     crates.io refuses a new version published with an API token.
8. After the first publish, check that docs.rs built the library crates.
9. Dispatch `release-crates` again with the release tag. The run publishes
   the rest of the release, and its `index` and `smoke` jobs check the
   whole release.

### A failure after the upload

A version on crates.io is permanent. A trusted publishing token can only
publish, so an owner yanks a version.

- The `index` job fails when the checksum of a version in the crates.io
  index differs from the verified SHA-256. crates.io then serves other bytes
  than the `verify` job built. An owner yanks every version of the release,
  on the page of each crate, or with `cargo yank` and an API token of the
  scope `yank`. The next patch release replaces the release.
- When `devtools/publish-crates` stops because an uploaded package differs
  from the verified list, the same steps apply. Do not run the script again
  for that release. A later run with `--sha256sums` stops before its first
  upload, because the index then lists that version with another checksum.
- The `index` job also fails when the index does not list a version of the
  release after 20 tries. Rerun the job first, because the index can lag
  behind an upload. If the version is still missing, check the log of the
  `publish` job for that crate.
- The `smoke` job fails when `cargo install` fails, or when
  `extenddb version` prints a wrong line. A rerun helps only when the
  install failed, because the crates.io index can lag. A wrong version,
  commit or test-hooks line comes from the published bytes, and a rerun
  prints the same line. Then decide whether to yank the release.

## Known limits

- A hard-killed caller (SIGKILL, OOM) cannot run its exit handler, so the
  spawned server survives it, holding its port and storage. `stop()` and
  normal process exit shut it down; after a hard kill, kill the `extenddb`
  process yourself.
- Two servers cannot share one database file: a second `start()` on the same
  path fails at startup with a lock error. Use distinct `dbPath`s or memory
  mode for parallel test workers.
