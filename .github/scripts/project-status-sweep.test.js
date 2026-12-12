'use strict';
// Tests for project-status-sweep.js. Run: node --test .github/scripts/*.test.js
const test = require('node:test');
const assert = require('node:assert/strict');
const sweep = require('./project-status-sweep.js');

const { prStatus, issueStatus, decide, HEARTBEAT_PREFIX, HOLD_OFF } = sweep;

// ---- fixtures ---------------------------------------------------------------

const user = (login) => ({ login, __typename: 'User' });
const bot = (login) => ({ login, __typename: 'Bot' });
const review = (author, state, submittedAt = '2026-10-27T09:00:00Z') => ({ author, state, submittedAt });
const verdict = (author, state) => ({ author, state });
const request = (login) => ({ requestedReviewer: { __typename: 'User', login } });
const move = (actorType, createdAt, project = 3) => ({ createdAt, actor: { __typename: actorType }, project: { number: project } });

const pr = (over = {}) => ({
  __typename: 'PullRequest',
  id: 'PR_1',
  number: 9,
  state: 'OPEN',
  isDraft: false,
  updatedAt: '2026-10-27T10:00:00Z',
  authorAssociation: 'MEMBER',
  author: { login: 'alice' },
  reviews: { nodes: [] },
  verdicts: { nodes: [] },
  reviewRequests: { nodes: [] },
  moves: { nodes: [] },
  ...over,
});

const issue = (over = {}) => ({
  __typename: 'Issue',
  id: 'I_1',
  number: 1,
  state: 'OPEN',
  updatedAt: '2026-10-27T10:00:00Z',
  assignees: { totalCount: 0 },
  moves: { nodes: [] },
  linked: { totalCount: 0, nodes: [] },
  manual: { totalCount: 0, nodes: [] },
  ...over,
});

const item = (content, status, over = {}) => ({
  id: `ITEM_${content?.number ?? 'x'}`,
  isArchived: false,
  content,
  status: status ? { name: status } : null,
  hold: null,
  ...over,
});

const linked = (...prs) => ({ totalCount: prs.length, nodes: prs });

// A fake octokit: serves board pages, records writes, can be told to fail.
function fakeGithub({ pages, workflows = [], failUpdates = 0, linkedById = {}, failLinked = false, failWorkflows = false, failCard = false }) {
  const writes = [];
  let page = 0;
  let updateFailures = failUpdates;
  return {
    writes,
    graphql: async (query, vars) => {
      if (query.includes('updateProjectV2ItemFieldValue')) {
        if (updateFailures > 0) { updateFailures -= 1; throw new Error('boom'); }
        writes.push({ kind: 'status', item: vars.i, option: vars.o });
        return {};
      }
      if (query.includes('DraftIssue(input')) {
        if (failCard) throw new Error('card write refused');
        const kind = query.includes('addProjectV2DraftIssue') ? 'heartbeat-add' : 'heartbeat-update';
        writes.push({ kind, id: vars.d, title: vars.t, body: vars.b });
        return {};
      }
      if (query.includes('workflows(')) {
        if (failWorkflows) throw new Error('forbidden');
        return { organization: { projectV2: { workflows: { nodes: workflows } } } };
      }
      if (query.includes('node(id:')) {
        if (failLinked) throw new Error('timeout');
        return { node: linkedById[vars.id] };
      }
      return pages[page++];
    },
  };
}

const OPTIONS = ['Todo', 'In Progress', 'Changes requested', 'Needs review', 'Review', 'Done'].map((name) => ({ id: `OPT_${name}`, name }));

const boardPage = (nodes, { hasNextPage = false, remaining = 4000, field = { id: 'F', options: OPTIONS } } = {}) => ({
  rateLimit: { cost: 9, remaining },
  organization: {
    projectV2: {
      id: 'PROJ',
      field,
      items: { pageInfo: { hasNextPage, endCursor: hasNextPage ? 'next' : null }, nodes },
    },
  },
});

function fakeCore() {
  const out = { info: [], warning: [], error: [], failed: [], outputs: {} };
  return {
    out,
    info: (m) => out.info.push(m),
    warning: (m) => out.warning.push(m),
    error: (m) => out.error.push(m),
    setFailed: (m) => out.failed.push(m),
    setOutput: (k, v) => { out.outputs[k] = v; },
  };
}

const run = (gh, opts = {}) => {
  const core = fakeCore();
  return sweep({ github: gh, core, sleep: async () => {}, now: new Date('2026-10-28T03:20:00Z'), ...opts })
    .then((result) => ({ result, core: core.out }));
};

// ---- PR rules -----------------------------------------------------------------

test('ready PR with no reviews Needs review', () => {
  assert.equal(prStatus(pr()), 'Needs review');
});

test('draft PR stays In Progress even when approved', () => {
  assert.equal(prStatus(pr({ isDraft: true, verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } })), 'In Progress');
});

test('a human comment review moves a PR to Review', () => {
  assert.equal(prStatus(pr({ reviews: { nodes: [review(user('bob'), 'COMMENTED')] } })), 'Review');
});

test("the author's own replies do not count as review", () => {
  assert.equal(prStatus(pr({ reviews: { nodes: [review(user('alice'), 'COMMENTED')] } })), 'Needs review');
});

test('bot and code-scanning reviews do not count', () => {
  const p = pr({
    reviews: { nodes: [review(bot('github-advanced-security'), 'COMMENTED')] },
    verdicts: { nodes: [verdict(bot('some-bot'), 'CHANGES_REQUESTED')] },
  });
  assert.equal(prStatus(p), 'Needs review');
});

test('pending (unsubmitted) reviews do not count', () => {
  assert.equal(prStatus(pr({ reviews: { nodes: [review(user('bob'), 'PENDING', null)] } })), 'Needs review');
});

test('an approval moves a PR to Review', () => {
  assert.equal(prStatus(pr({ verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } })), 'Review');
});

test('changes requested moves a PR to Changes requested', () => {
  const p = pr({
    verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] },
    reviews: { nodes: [review(user('bob'), 'CHANGES_REQUESTED'), review(user('alice'), 'COMMENTED')] },
  });
  assert.equal(prStatus(p), 'Changes requested');
});

test('one approval does not outweigh another reviewer requesting changes', () => {
  const p = pr({ verdicts: { nodes: [verdict(user('bob'), 'APPROVED'), verdict(user('cat'), 'CHANGES_REQUESTED')] } });
  assert.equal(prStatus(p), 'Changes requested');
});

test('a draft PR with changes requested stays In Progress', () => {
  const p = pr({ isDraft: true, verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] } });
  assert.equal(prStatus(p), 'In Progress');
});

test('a bot requesting changes does not move a PR to Changes requested', () => {
  assert.equal(prStatus(pr({ verdicts: { nodes: [verdict(bot('some-bot'), 'CHANGES_REQUESTED')] } })), 'Needs review');
});

test("the author's own changes-requested verdict does not count", () => {
  assert.equal(prStatus(pr({ verdicts: { nodes: [verdict(user('alice'), 'CHANGES_REQUESTED')] } })), 'Needs review');
});

test('a dismissed changes-requested review (no longer a verdict) is Review, not Changes requested', () => {
  // GitHub drops a dismissed review from latestOpinionatedReviews; it stays in reviews.
  const p = pr({ reviews: { nodes: [review(user('bob'), 'DISMISSED')] } });
  assert.equal(prStatus(p), 'Review');
});

test('re-requesting review from the reviewer who asked for changes moves it to Needs review', () => {
  const p = pr({
    verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] },
    reviewRequests: { nodes: [request('bob')] },
  });
  assert.equal(prStatus(p), 'Needs review');
});

test('re-requested changes still Needs review even when someone else approved', () => {
  const p = pr({
    verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED'), verdict(user('cat'), 'APPROVED')] },
    reviewRequests: { nodes: [request('bob')] },
  });
  assert.equal(prStatus(p), 'Needs review');
});

test('a draft PR with no reviews stays In Progress', () => {
  assert.equal(prStatus(pr({ isDraft: true })), 'In Progress');
});

test('re-requesting only some blocking reviewers keeps Changes requested', () => {
  const p = pr({
    verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED'), verdict(user('cat'), 'CHANGES_REQUESTED')] },
    reviewRequests: { nodes: [request('bob')] },
  });
  assert.equal(prStatus(p), 'Changes requested');
});

test('a stale changes-requested verdict is not lost behind many later comments', () => {
  const p = pr({
    verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] },
    reviews: { nodes: Array.from({ length: 30 }, () => review(user('bob'), 'COMMENTED')) },
  });
  assert.equal(prStatus(p), 'Changes requested');
});

test('a PR whose only review was dismissed counts as reviewed', () => {
  assert.equal(prStatus(pr({ reviews: { nodes: [review(user('bob'), 'DISMISSED')] } })), 'Review');
});

// ---- Issue rules --------------------------------------------------------------

test('unassigned issue with no PR is Todo', () => {
  assert.equal(issueStatus(issue()), 'Todo');
});

test('assigned issue is In Progress', () => {
  assert.equal(issueStatus(issue({ assignees: { totalCount: 1 } })), 'In Progress');
});

test('issue follows its trusted linked PR into Review', () => {
  const i = issue({ linked: linked(pr({ verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } })) });
  assert.equal(issueStatus(i), 'Review');
});

test("an outside contributor's Closes #N does not move the issue", () => {
  const outside = pr({ authorAssociation: 'FIRST_TIME_CONTRIBUTOR', verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } });
  assert.equal(issueStatus(issue({ linked: linked(outside) })), 'Todo');
});

test('an outside PR a maintainer linked from the sidebar is followed', () => {
  const outside = pr({ authorAssociation: 'CONTRIBUTOR' });
  const i = issue({ linked: linked(outside), manual: { totalCount: 1, nodes: [{ id: outside.id }] } });
  assert.equal(issueStatus(i), 'Needs review');
});

test('issue follows its trusted linked PR into Needs review', () => {
  assert.equal(issueStatus(issue({ assignees: { totalCount: 1 }, linked: linked(pr()) })), 'Needs review');
});

test('issue with a draft linked PR stays In Progress', () => {
  assert.equal(issueStatus(issue({ linked: linked(pr({ isDraft: true })) })), 'In Progress');
});

test('an issue takes the furthest of its linked PRs', () => {
  const reviewed = pr({ id: 'PR_2', verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } });
  const i = issue({ linked: { totalCount: 2, nodes: [pr(), reviewed] } });
  assert.equal(issueStatus(i), 'Review');
});

test('issue follows its trusted linked PR into Changes requested', () => {
  const blocked = pr({ verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] } });
  assert.equal(issueStatus(issue({ assignees: { totalCount: 1 }, linked: linked(blocked) })), 'Changes requested');
});

test('an issue with one PR waiting on a reviewer and one on its author shows Needs review', () => {
  const blocked = pr({ id: 'PR_2', verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] } });
  const i = issue({ linked: { totalCount: 2, nodes: [blocked, pr()] } });
  assert.equal(issueStatus(i), 'Needs review');
});

test('a merged or closed linked PR is ignored', () => {
  assert.equal(issueStatus(issue({ linked: linked(pr({ state: 'MERGED' })) })), 'Todo');
});

// ---- What the sweep leaves alone -----------------------------------------------

test('skips archived, draft, inaccessible and closed items', () => {
  assert.deepEqual(decide(item(pr(), 'Todo', { isArchived: true })), { skip: 'archived' });
  assert.deepEqual(decide(item({ __typename: 'DraftIssue', id: 'D', title: 'plan' }, 'Todo')), { skip: 'draft item' });
  assert.deepEqual(decide(item(null, 'Todo')), { skip: 'inaccessible' });
  assert.deepEqual(decide(item(pr({ state: 'MERGED' }), 'Review')), { skip: 'closed' });
});

test('never touches Done or any status it does not manage', () => {
  assert.deepEqual(decide(item(pr(), 'Done')), { skip: 'status "Done" not managed' });
  assert.deepEqual(decide(item(pr(), 'Blocked')), { skip: 'status "Blocked" not managed' });
});

test('never touches a card with Auto status = Off', () => {
  assert.deepEqual(decide(item(pr(), 'Todo', { hold: { name: HOLD_OFF } })), { skip: 'auto status off' });
});

test('moves a PR card out of Todo', () => {
  assert.deepEqual(decide(item(pr(), 'Todo')), { target: 'Needs review' });
  assert.deepEqual(decide(item(pr({ isDraft: true }), 'Todo')), { target: 'In Progress' });
});

test('keeps a hand move until the PR changes', () => {
  const p = pr({ moves: { nodes: [move('Bot', '2026-10-27T09:00:00Z'), move('User', '2026-10-27T11:00:00Z')] } });
  assert.deepEqual(decide(item(p, 'Review')), { skip: 'set by hand' });
});

test('releases a hand move once the PR changes again', () => {
  const p = pr({ updatedAt: '2026-10-27T12:00:00Z', moves: { nodes: [move('User', '2026-10-27T11:00:00Z')] } });
  assert.deepEqual(decide(item(p, 'Review')), { target: 'Needs review' });
});

test('a hand move on another board does not count', () => {
  const p = pr({ moves: { nodes: [move('User', '2026-10-27T11:00:00Z', 2)] } });
  assert.deepEqual(decide(item(p, 'Review')), { target: 'Needs review' });
});

test('a later bot move (the sweep itself) is not a hand move', () => {
  const p = pr({ moves: { nodes: [move('User', '2026-10-27T08:00:00Z'), move('Bot', '2026-10-27T11:00:00Z')] } });
  assert.deepEqual(decide(item(p, 'Review')), { target: 'Needs review' });
});

test("an issue's hand move is released when its trusted linked PR changes", () => {
  const i = issue({
    moves: { nodes: [move('User', '2026-10-27T11:00:00Z')] },
    linked: linked(pr({ updatedAt: '2026-10-27T12:00:00Z', verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } })),
  });
  assert.deepEqual(decide(item(i, 'Todo')), { target: 'Review' });
});

test("an untrusted PR's activity does not release an issue's hand move", () => {
  const i = issue({
    moves: { nodes: [move('User', '2026-10-27T11:00:00Z')] },
    linked: linked(pr({ authorAssociation: 'NONE', updatedAt: '2026-10-27T12:00:00Z' })),
  });
  assert.deepEqual(decide(item(i, 'Review')), { skip: 'set by hand' });
});

test('a card already in the right status is left alone', () => {
  assert.deepEqual(decide(item(issue(), 'Todo')), { skip: 'up to date' });
});

// ---- Whole sweep: failure modes ---------------------------------------------------

test('a clean run moves cards, writes the health card and reports ok', async () => {
  const gh = fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] });
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'ok');
  assert.deepEqual(gh.writes[0], { kind: 'status', item: 'ITEM_5', option: 'OPT_Needs review' });
  assert.equal(gh.writes[1].kind, 'heartbeat-add');
  assert.match(gh.writes[1].title, /^Board sweep: OK, last run 2026-10-28 03:20 UTC$/);
  assert.equal(core.failed.length, 0);
});

test('reads every page', async () => {
  const gh = fakeGithub({
    pages: [
      boardPage([item(pr({ number: 5 }), 'Todo')], { hasNextPage: true }),
      boardPage([item(pr({ number: 6 }), 'Todo')]),
    ],
  });
  const { result } = await run(gh);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5', 'PR #6']);
});

test('updates the existing health card instead of adding another', async () => {
  const hb = item({ __typename: 'DraftIssue', id: 'DRAFT_HB', title: `${HEARTBEAT_PREFIX} OK, last run earlier` }, null);
  const gh = fakeGithub({ pages: [boardPage([hb])] });
  await run(gh);
  assert.deepEqual(gh.writes.map((w) => w.kind), ['heartbeat-update']);
  assert.equal(gh.writes[0].id, 'DRAFT_HB');
});

test('a dry run changes no Status, and lists its plan on the health card only', async () => {
  const gh = fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] });
  const { result } = await run(gh, { dryRun: true });
  assert.deepEqual(gh.writes.map((w) => w.kind), ['heartbeat-add']);
  assert.match(gh.writes[0].title, /^Board sweep: DRY RUN, last run /);
  assert.match(gh.writes[0].body, /PR #5: Todo -> Needs review/);
  assert.equal(result.moves.length, 1);
});

// ---- Privacy: the Actions log is public, the board is not ------------------------

test('the public log names no issue, PR, status or draft; the private card has the details', async () => {
  const field = { id: 'F', options: OPTIONS.filter((o) => o.name !== 'Review') };
  const nodes = [
    item(pr({ number: 501, verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } }), 'Todo'),
    item(issue({ number: 602, assignees: { totalCount: 1 } }), 'Todo'),
    item(pr({ number: 703 }), 'Todo'),
    item(pr({ number: 804, verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] } }), 'Todo'),
    item({ __typename: 'DraftIssue', id: 'D1', title: 'Secret launch plan' }, 'Todo'),
    item(null, 'Todo'),
  ];
  const gh = fakeGithub({
    pages: [boardPage(nodes, { field })],
    workflows: [{ name: 'Pull request linked to issue', enabled: true }],
    failUpdates: 3,
  });
  const { core } = await run(gh);
  const publicLog = [...core.info, ...core.warning, ...core.failed].join('\n');
  for (const leak of ['#501', '#602', '#703', '#804', 'Todo', 'In Progress', 'Changes requested', 'Needs review', 'Review', 'review', 'draft', 'Secret', 'linked to issue', 'inaccessible', 'boom']) {
    assert.ok(!publicLog.includes(leak), `public log leaked "${leak}": ${publicLog}`);
  }
  const card = gh.writes.find((w) => w.kind === 'heartbeat-add');
  for (const detail of ['PR #501', 'issue #602', 'PR #703: Todo -> Needs review', 'PR #804: Todo -> Changes requested', 'Pull request linked to issue', 'draft item 1', 'boom']) {
    assert.ok(card.body.includes(detail), `card is missing "${detail}"`);
  }
});

test('a health card that cannot be written fails the run without details', async () => {
  const gh = fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])], failCard: true });
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.equal(result.cardWritten, false);
  assert.equal(core.failed.length, 1);
  assert.ok(!core.failed[0].includes('#5') && !core.failed[0].includes('card write refused'));
});

test('a failing update is retried, then succeeds', async () => {
  const gh = fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])], failUpdates: 2 });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'ok');
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 1);
});

test('an update that keeps failing marks the run failed, other cards still move', async () => {
  const gh = fakeGithub({
    pages: [boardPage([item(pr({ number: 5 }), 'Todo'), item(pr({ number: 6 }), 'Todo')])],
    failUpdates: 3,
  });
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.equal(result.failed, 1);
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 1);
  assert.equal(core.failed.length, 1);
  assert.match(gh.writes.at(-1).title, /NEEDS ATTENTION/);
});

test('a renamed status option is reported, not fatal', async () => {
  const field = { id: 'F', options: OPTIONS.filter((o) => o.name !== 'Review') };
  const p = pr({ number: 5, verdicts: { nodes: [verdict(user('bob'), 'APPROVED')] } });
  const gh = fakeGithub({ pages: [boardPage([item(p, 'Todo'), item(issue({ number: 6, assignees: { totalCount: 1 } }), 'Todo')], { field })] });
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.ok(result.problems.some((m) => m.includes('no "Review" status option')));
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 1);
  assert.equal(core.failed.length, 0);
});

test('before the Changes requested column exists, those cards stay put and the run is degraded', async () => {
  const field = { id: 'F', options: OPTIONS.filter((o) => o.name !== 'Changes requested') };
  const blocked = pr({ number: 5, verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] } });
  const gh = fakeGithub({ pages: [boardPage([item(blocked, 'In Progress'), item(pr({ number: 6 }), 'Todo')], { field })] });
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.ok(result.problems.some((m) => m.includes('PR #5') && m.includes('no "Changes requested" status option')));
  assert.deepEqual(gh.writes.filter((w) => w.kind === 'status').map((w) => w.item), ['ITEM_6']);
  assert.equal(core.failed.length, 0);
});

test('a card already in Changes requested is managed, and moves on once review is re-requested', async () => {
  const back = pr({
    number: 5,
    verdicts: { nodes: [verdict(user('bob'), 'CHANGES_REQUESTED')] },
    reviewRequests: { nodes: [request('bob')] },
  });
  const gh = fakeGithub({ pages: [boardPage([item(back, 'Changes requested')])] });
  const { result } = await run(gh);
  assert.deepEqual(result.changes.map((c) => [c.label, c.from, c.to]), [['PR #5', 'Changes requested', 'Needs review']]);
});

test('a missing Status field changes nothing and is reported', async () => {
  const gh = fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')], { field: null })] });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 0);
});

test('conflicting built-in board workflows are reported', async () => {
  const gh = fakeGithub({
    pages: [boardPage([])],
    workflows: [
      { name: 'Pull request linked to issue', enabled: true },
      { name: 'Item closed', enabled: true },
      { name: 'Code review approved', enabled: false },
    ],
  });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.ok(result.problems.some((m) => m.includes('Pull request linked to issue') && !m.includes('Item closed')));
});

test('an unreadable workflow list is not a problem', async () => {
  const gh = fakeGithub({ pages: [boardPage([])], failWorkflows: true });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'ok');
});

test('cards from repos the App cannot read are reported', async () => {
  const gh = fakeGithub({ pages: [boardPage([item(null, 'Todo')])] });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.ok(result.problems.some((m) => m.includes('install the App')));
});

test('a truncated linked-PR list is fetched in full', async () => {
  const many = Array.from({ length: 7 }, (_, n) => pr({ id: `PR_${n}`, number: 100 + n, state: n === 6 ? 'OPEN' : 'MERGED' }));
  const first = issue({ number: 6, linked: { totalCount: 7, nodes: many.slice(0, 5) } });
  const gh = fakeGithub({
    pages: [boardPage([item(first, 'Todo')])],
    linkedById: { I_1: { linked: { totalCount: 7, nodes: many }, manual: { totalCount: 0, nodes: [] } } },
  });
  const { result } = await run(gh);
  assert.deepEqual(result.changes.map((c) => [c.label, c.to]), [['issue #6', 'Needs review']]);
});

test('an issue whose linked PRs cannot be read is left as is', async () => {
  const first = issue({ number: 6, linked: { totalCount: 9, nodes: [pr()] } });
  const gh = fakeGithub({ pages: [boardPage([item(first, 'Todo')])], failLinked: true });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.equal(result.changes.length, 0);
  assert.equal(result.skipped['incomplete data'], 1);
});

test('stops reading early when the API rate limit runs low', async () => {
  const gh = fakeGithub({
    pages: [
      boardPage([item(pr({ number: 5 }), 'Todo')], { hasNextPage: true, remaining: 100 }),
      boardPage([item(pr({ number: 6 }), 'Todo')]),
    ],
  });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5']);
});

// ---- GitHub cannot execute a board page -------------------------------------
const internalError = () => Object.assign(new Error('Something went wrong while executing your query'), {
  errors: [{ type: 'INTERNAL', path: ['organization'] }],
});
const pageSize = (query) => Number(/items\(first: (\d+)/.exec(query)?.[1]);

// The board's health card, present on a real board, kept after the cards under test.
const hbItem = { id: 'HBITEM', isArchived: false, status: null, hold: null, content: { __typename: 'DraftIssue', id: 'HB', title: 'Board sweep: OK, last run 2026-10-27 00:00 UTC' } };

// Wraps the fake so that board reads for which `fails(size, after)` is true throw.
function withBoardFailures(gh, fails, error = internalError) {
  const inner = gh.graphql;
  gh.reads = [];
  gh.graphql = async (query, vars) => {
    const size = pageSize(query);
    if (size) {
      gh.reads.push({ size, after: vars.after, skip: !query.includes('nodes {') });
      if (fails(size, vars.after, query)) throw error();
    }
    return inner(query, vars);
  };
  return gh;
}

test('a page GitHub cannot execute is read again in smaller pages', async () => {
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] }),
    (size) => size > 10,
  );
  const { result } = await run(gh);
  assert.deepEqual(gh.reads.map((r) => r.size), [50, 10]);
  assert.equal(result.outcome, 'ok');
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5']);
});

test('one card GitHub cannot return is stepped over, the rest of the board is swept', async () => {
  const gh = withBoardFailures(
    fakeGithub({
      pages: [
        boardPage([], { hasNextPage: true }), // answer to the cursor-only query
        boardPage([item(pr({ number: 6 }), 'Todo'), hbItem]),
      ],
    }),
    (size, after) => after === null && size > 0 && !gh.reads.at(-1).skip,
  );
  const { result, core } = await run(gh);
  assert.deepEqual(gh.reads.map((r) => r.size), [50, 10, 1, 1, 1, 1, 50]);
  assert.equal(gh.reads.filter((r) => r.skip).length, 1);
  assert.equal(gh.reads.at(-1).after, 'next');
  assert.equal(result.outcome, 'degraded');
  assert.equal(result.skipped.unreadable, 1);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #6']);
  assert.equal(core.failed.length, 0);
});

test('a single-card failure that was only transient is not skipped', async () => {
  let single = 0;
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] }),
    (size) => size > 1 || (single += 1) === 1,
  );
  const { result } = await run(gh);
  assert.equal(result.outcome, 'ok');
  assert.equal(result.skipped.unreadable, undefined);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5']);
});

test('an error that is not INTERNAL is retried at the same size, not split', async () => {
  let n = 0;
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] }),
    () => (n += 1) === 1,
    () => Object.assign(new Error('502 Bad Gateway'), { status: 502 }),
  );
  const { result } = await run(gh);
  assert.deepEqual(gh.reads.map((r) => r.size), [50, 50]);
  assert.equal(result.outcome, 'ok');
});

test('a board that fails for every size and cursor fails the run instead of passing silently', async () => {
  const gh = withBoardFailures(fakeGithub({ pages: [] }), () => true);
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.equal(result.changes.length, 0);
  assert.match(core.failed[0], /GitHub returned an error while reading the board \(Error\); nothing was changed/);
  assert.deepEqual(gh.writes, []);
});

test('the public log names where GitHub failed, with no card data', async () => {
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] }),
    (size) => size > 10,
  );
  const { core } = await run(gh);
  const line = core.info.find((m) => m.includes('internal error'));
  assert.match(line, /^Read 1: GitHub internal error reading 50 card\(s\) at path organization$/);
  assert.doesNotMatch(core.info.join('\n'), /#5|PR/);
});

// ---- Journey: three scheduled runs while GitHub cannot return one card --------
test('journey: bad card skipped, then recovers; the board settles', async () => {
  const status = { 5: 'Todo', 6: 'Todo' }; // card 5 sits where GitHub fails
  let badCard = true;
  const runOnce = async () => {
    const mk = (n) => item(pr({ number: n }), status[n]);
    const gh = withBoardFailures(
      fakeGithub({ pages: badCard ? [boardPage([], { hasNextPage: true }), boardPage([mk(6), hbItem])] : [boardPage([mk(5), mk(6), hbItem])] }),
      (size, after) => badCard && after === null && !gh.reads.at(-1).skip,
    );
    const { result } = await run(gh);
    for (const w of gh.writes.filter((x) => x.kind === 'status')) status[Number(w.item.replace('ITEM_', ''))] = 'Needs review';
    return result;
  };
  const first = await runOnce();
  assert.equal(first.outcome, 'degraded');
  assert.deepEqual(status, { 5: 'Todo', 6: 'Needs review' });
  badCard = false;
  const second = await runOnce();
  assert.equal(second.outcome, 'ok');
  assert.deepEqual(status, { 5: 'Needs review', 6: 'Needs review' });
  const third = await runOnce();
  assert.equal(third.outcome, 'ok');
  assert.equal(third.changes.length, 0);
});

test('a persistent 502 fails the run, it is neither split nor read as an empty board', async () => {
  const gh = withBoardFailures(fakeGithub({ pages: [] }), () => true, () => Object.assign(new Error('502 Bad Gateway'), { status: 502 }));
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.match(core.failed[0], /^GitHub returned an error while reading the board \(Error 502\); nothing was changed/);
  assert.doesNotMatch(core.failed[0], /Bad Gateway/);
  assert.deepEqual(gh.reads.map((r) => r.size), [50, 50, 50]);
});

test('an INTERNAL error is recognised by its message when the type is missing', async () => {
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] }),
    (size) => size > 10,
    () => Object.assign(new Error('x'), { errors: [{ message: 'Something went wrong while executing your query on 2026-12-10T09:42:01Z.' }] }),
  );
  const { result } = await run(gh);
  assert.deepEqual(gh.reads.map((r) => r.size), [50, 10]);
  assert.equal(result.outcome, 'ok');
});

test('a failing cursor-only query is retried before the run gives up', async () => {
  let skipFailures = 1;
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([], { hasNextPage: true }), boardPage([item(pr({ number: 6 }), 'Todo'), hbItem])] }),
    (size, after) => {
      if (after !== null) return false;
      if (gh.reads.at(-1).skip) return skipFailures-- > 0;
      return true;
    },
  );
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.equal(result.skipped.unreadable, 1);
});

test('more than a handful of unreadable cards fails the run instead of skipping the board card by card', async () => {
  const pages = Array.from({ length: 10 }, () => boardPage([], { hasNextPage: true }));
  const gh = withBoardFailures(fakeGithub({ pages }), (size, after, query) => query.includes('nodes {'));
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.match(core.failed[0], /could not return more than 5/);
  assert.deepEqual(gh.writes, []);
  assert.equal(gh.reads.filter((r) => r.skip).length, 6);
});

test('the cursor-only query also reads the project id and Status field', () => {
  assert.match(sweep.SKIP_QUERY, /field\(name: "Status"\)/);
  assert.match(sweep.SKIP_QUERY, /projectV2\(number: \$num\) \{\s+id\s/);
});

test('the public log keeps list positions in the failing path', async () => {
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] }),
    (size) => size > 10,
    () => Object.assign(new Error('x'), { errors: [{ type: 'INTERNAL', path: ['organization', 'projectV2', 'items', 'nodes', 3, 'content'] }] }),
  );
  const { core } = await run(gh);
  assert.ok(core.info.some((m) => m.endsWith('at path organization.projectV2.items.nodes.3.content')));
});

// ---- GitHub fails inside some cards: the error already carries the page ------
const cardError = (data, paths, message = 'Something went wrong while executing your query. Please include `ABCD:1234` when reporting this issue.') =>
  () => Object.assign(new Error('x'), { data, errors: paths.map((path) => ({ type: 'INTERNAL', path, message })) });
const cardPath = (i, ...rest) => ['organization', 'projectV2', 'items', 'nodes', i, ...rest];

test('an error inside one card keeps the rest of the page without another call', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), item(pr({ number: 6 }), 'Todo'), item(pr({ number: 7 }), 'Todo'), hbItem]);
  const gh = withBoardFailures(
    fakeGithub({ pages: [] }),
    (size) => size === 50,
    cardError(page, [cardPath(1, 'content', 'linked')]),
  );
  const { result, core } = await run(gh);
  assert.deepEqual(gh.reads.map((r) => r.size), [50]);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5', 'PR #7']);
  assert.equal(result.outcome, 'degraded');
  assert.equal(result.skipped.unreadable, 1);
  assert.match(core.info.find((m) => m.includes('internal error')), /at path organization\.projectV2\.items\.nodes\.1\.content\.linked, request id ABCD:1234$/);
});

test('a card the error touched is never decided, even if its data looks complete', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Done'), item(pr({ number: 6 }), 'Todo')]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(1), cardPath(1, 'status')]));
  const { result } = await run(gh);
  assert.equal(result.changes.length, 0);
  assert.equal(result.skipped.unreadable, 1);
});

test('the rest of the board is read after an error inside a card', async () => {
  const first = boardPage([item(pr({ number: 5 }), 'Todo'), item(pr({ number: 6 }), 'Todo')], { hasNextPage: true });
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 8 }), 'Todo')])] }),
    (size, after) => size === 50 && after === null,
    cardError(first, [cardPath(0)]),
  );
  const { result } = await run(gh);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #6', 'PR #8']);
  assert.equal(gh.reads.at(-1).after, 'next');
});

test('an error outside the cards, or without usable data, still splits the page', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo')]);
  for (const make of [
    cardError(page, [['organization', 'projectV2', 'items', 'pageInfo']]),
    cardError(page, [cardPath(0), ['organization']]),
    cardError({ organization: { projectV2: null } }, [cardPath(0)]),
    cardError(undefined, [cardPath(0)]),
    cardError({ ...page, organization: { projectV2: { ...page.organization.projectV2, items: { nodes: [] } } } }, [cardPath(0)]),
  ]) {
    const gh = withBoardFailures(fakeGithub({ pages: [page] }), (size) => size > 10, make);
    await run(gh);
    assert.deepEqual(gh.reads.map((r) => r.size), [50, 10]);
  }
});

test('an error with no path is logged as such', async () => {
  const gh = withBoardFailures(
    fakeGithub({ pages: [boardPage([item(pr({ number: 5 }), 'Todo')])] }),
    (size) => size > 10,
    () => Object.assign(new Error('x'), { errors: [{ type: 'INTERNAL' }] }),
  );
  const { core } = await run(gh);
  assert.ok(core.info.some((m) => m.endsWith('at path (none given)')));
});

test('a salvaged page that says more follows but gives no cursor is split instead of dropping the board', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), item(pr({ number: 6 }), 'Todo')], { hasNextPage: true });
  page.organization.projectV2.items.pageInfo.endCursor = null;
  const gh = withBoardFailures(fakeGithub({ pages: [page] }), (size) => size > 10, cardError(page, [cardPath(0)]));
  await run(gh);
  assert.deepEqual(gh.reads.map((r) => r.size), [50, 10]);
});

test('out-of-range indices and unnamed null cards are counted by what was actually dropped', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), null, item(pr({ number: 7 }), 'Todo')]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(0), cardPath(99), cardPath(-1)]));
  const { result } = await run(gh);
  assert.equal(result.skipped.unreadable, 2);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #7']);
});

test('no new health card is added when a card was unreadable and the old one was not seen', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), item(pr({ number: 6 }), 'Todo')]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(0)]));
  const { result, core } = await run(gh);
  assert.ok(!gh.writes.some((w) => w.kind === 'heartbeat-add'));
  assert.equal(result.cardWritten, false);
  assert.equal(result.outcome, 'failed');
  assert.equal(core.failed.length, 1);
});

test('the existing health card is updated when a different card was unreadable', async () => {
  const hb = { __typename: 'DraftIssue', id: 'HB', title: 'Board sweep: OK, last run 2026-10-27 00:00 UTC' };
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), { id: 'HBITEM', isArchived: false, status: null, hold: null, content: hb }, item(pr({ number: 6 }), 'Todo')]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(0)]));
  const { result } = await run(gh);
  assert.equal(result.cardWritten, true);
  assert.ok(gh.writes.some((w) => w.kind === 'heartbeat-update'));
});

// ---- A board served by cursor and page size ---------------------------------
// Unlike fakeGithub, this answers each read from one list of cards, honouring `after` and
// `first`, and answers the cursor-only query the way GitHub does (pageInfo, no nodes).
function cursorBoard({ total, bad = [], salvage = false, hbAt = total - 1, statusAt = () => 'Todo' }) {
  const badSet = new Set(bad);
  const inner = fakeGithub({ pages: [] });
  const log = { failing: 0, skips: [], starts: [] };
  const card = (i) => (i === hbAt ? hbItem : item(pr({ number: i + 1 }), statusAt(i)));
  const head = { id: 'PROJ', field: { id: 'F', options: OPTIONS } };
  const page = (items) => ({ rateLimit: { cost: 9, remaining: 4000 }, organization: { projectV2: { ...head, items } } });
  const gh = {
    writes: inner.writes,
    log,
    graphql: async (query, vars) => {
      const size = pageSize(query);
      if (!size) return inner.graphql(query, vars);
      const start = vars.after ? Number(vars.after.slice(1)) + 1 : 0;
      if (!query.includes('nodes {')) {
        log.skips.push(vars.after);
        return page({ pageInfo: { hasNextPage: start + 1 < total, endCursor: `c${start}` } });
      }
      log.starts.push([start, size]);
      const end = Math.min(start + size, total);
      const useData = typeof salvage === 'function' ? salvage(size) : salvage;
      const badHere = [...badSet].filter((i) => i >= start && i < end);
      const nodes = Array.from({ length: end - start }, (_, j) => card(start + j));
      const pageInfo = { hasNextPage: end < total, endCursor: `c${end - 1}` };
      if (badHere.length) {
        log.failing += 1;
        // As GitHub does: the failed field is null, the card's other fields are kept.
        const answered = nodes.map((n, j) => (badSet.has(start + j) ? { ...n, content: null } : n));
        throw Object.assign(new Error('x'), {
          data: useData ? page({ pageInfo, nodes: answered }) : undefined,
          errors: badHere.map((i) => ({ type: 'INTERNAL', path: useData ? cardPath(i - start, 'content') : ['organization'] })),
        });
      }
      return page({ pageInfo, nodes });
    },
  };
  return gh;
}
const decided = (result) => result.changes.map((c) => Number(c.label.replace('PR #', '')));

test('board by cursor: a bad card on the second page is stepped over once, nothing repeated or missed', async () => {
  const gh = cursorBoard({ total: 121, bad: [60] });
  const { result } = await run(gh);
  const want = Array.from({ length: 120 }, (_, i) => i + 1).filter((n) => n !== 61);
  assert.deepEqual(decided(result), want);
  assert.deepEqual(gh.log.skips, ['c59']);
  assert.equal(result.skipped.unreadable, 1);
  assert.equal(result.outcome, 'degraded');
});

test('board by cursor: a bad card late in its page costs a handful of failing reads, not one per good card', async () => {
  const gh = cursorBoard({ total: 201, bad: [49] });
  const { result } = await run(gh);
  assert.equal(decided(result).length, 199);
  assert.ok(gh.log.failing <= 6, `failing reads: ${gh.log.failing}`);
});

test('board by cursor: the page is taken from the error and no card is read twice', async () => {
  const gh = cursorBoard({ total: 121, bad: [60], salvage: true });
  const { result } = await run(gh);
  const want = Array.from({ length: 120 }, (_, i) => i + 1).filter((n) => n !== 61);
  assert.deepEqual(decided(result), want);
  assert.equal(gh.log.failing, 1);
  assert.deepEqual(gh.log.skips, []);
});

// A clock that moves on by `ms` at every board call, failing or not.
function slowCalls(gh, ms) {
  let time = 0;
  const inner = gh.graphql;
  gh.graphql = async (query, vars) => {
    if (pageSize(query)) time += ms;
    return inner(query, vars);
  };
  return () => time;
}

test('board by cursor: six bad cards late in their pages stop at the read deadline and still write the card', async () => {
  const gh = cursorBoard({ total: 400, bad: [49, 99, 149, 199, 249, 299], hbAt: 0 });
  const clock = slowCalls(gh, 15000);
  const { result, core } = await run(gh, { clock });
  assert.equal(result.outcome, 'failed');
  assert.ok(clock() <= 5 * 60 * 1000 + 15000, `read time ${clock()} ms`);
  assert.equal(result.cardWritten, true);
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 0);
  assert.match(core.failed[0], /^(Reading the board took longer than 5 minutes|GitHub could not return more than 5 board cards)/);
});

test('board by cursor: single-card reads that fail twice then pass are bounded by the deadline, not a read count', async () => {
  const gh = cursorBoard({ total: 1500, hbAt: 0 });
  const inner = gh.graphql;
  const tries = new Map();
  gh.graphql = async (query, vars) => {
    const size = pageSize(query);
    if (size > 1 && query.includes('nodes {') && vars.after) throw internalError();
    if (size === 1 && query.includes('nodes {')) {
      const n = (tries.get(vars.after) ?? 0) + 1;
      tries.set(vars.after, n);
      if (n <= 2) throw internalError();
    }
    return inner(query, vars);
  };
  const clock = slowCalls(gh, 10000);
  const { result, core } = await run(gh, { clock });
  assert.equal(result.outcome, 'failed');
  assert.match(core.failed[0], /^Reading the board took longer than 5 minutes; stopped before the job timeout, nothing was changed\. See the board's/);
  assert.ok(clock() <= 5 * 60 * 1000 + 10000, `read time ${clock()} ms`);
  assert.equal(result.cardWritten, true);
});

test('board by cursor: a slow board that finishes inside the deadline is swept normally', async () => {
  const gh = cursorBoard({ total: 400 });
  const clock = slowCalls(gh, 30000);
  const { result } = await run(gh, { clock });
  assert.equal(result.outcome, 'ok');
  assert.equal(decided(result).length, 399);
});

test('board by cursor: a stop before the health card was seen writes no new card and says why', async () => {
  const gh = cursorBoard({ total: 120 });
  const inner = gh.graphql;
  let n = 0;
  gh.graphql = async (query, vars) => {
    if (pageSize(query) && query.includes('nodes {') && (n += 1) >= 2) throw Object.assign(new Error('boom'), { status: 500 });
    return inner(query, vars);
  };
  // Cards 0-9 are read, then the second read fails; the health card is card 19, not yet seen.
  const { result, core } = await run(gh, { });
  assert.equal(result.outcome, 'failed');
  assert.equal(result.cardWritten, false);
  assert.match(core.failed[0], /was not among the cards read, so it was not written/);
  assert.equal(gh.writes.length, 0);
});

test('the read counter counts reads, not only the first', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo')], { hasNextPage: true });
  const page2 = boardPage([item(pr({ number: 6 }), 'Todo'), hbItem]);
  const inner = fakeGithub({ pages: [page, page2] });
  let reads = 0;
  const gh = {
    ...inner,
    graphql: async (query, vars) => {
      if (pageSize(query) && (reads += 1) === 2) throw Object.assign(new Error('x'), { errors: [{ type: 'INTERNAL', path: ['organization'] }] });
      return inner.graphql(query, vars);
    },
  };
  const { core } = await run(gh);
  assert.ok(core.info.some((m) => m.startsWith('Read 2: GitHub internal error')));
});

test('board by cursor: a stop after the health card was read writes the reason to it', async () => {
  const gh = cursorBoard({ total: 120, hbAt: 0 });
  const inner = gh.graphql;
  let n = 0;
  gh.graphql = async (query, vars) => {
    if (pageSize(query) && query.includes('nodes {') && (n += 1) >= 2) throw Object.assign(new Error('boom'), { status: 500 });
    return inner(query, vars);
  };
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.equal(result.cardWritten, true);
  const card = gh.writes.find((w) => w.kind === 'heartbeat-update');
  assert.match(card.body, /GitHub returned an error while reading the board \(Error 500\)/);
  assert.match(core.failed[0], /^GitHub returned an error while reading the board \(Error 500\); nothing was changed\. See the board's/);
});

test('board by cursor: the page size sequence after a bad card is 50, 10, 1, then back to 50', async () => {
  const gh = cursorBoard({ total: 121, bad: [49] });
  await run(gh);
  const sizes = gh.log.starts.map(([, size]) => size);
  // 50 fails; ten-card reads 0-39 pass, 40-49 fails; single reads 40-48 pass, 49 fails and is skipped.
  assert.deepEqual(sizes, [50, 10, 10, 10, 10, 10, ...Array(12).fill(1), 50, 50]);
  assert.deepEqual(gh.log.starts.slice(-2), [[50, 50], [100, 50]]);
});

test('board by cursor: a page taken from the error at the smaller size still counts toward going back to 50', async () => {
  const gh = cursorBoard({ total: 121, bad: [60], salvage: (size) => size === 10 });
  const { result } = await run(gh);
  assert.equal(result.skipped.unreadable, 1);
  // 50 fails with no data (50-99); ten-card reads cover it, one is answered from its data;
  // the window is spent at 100, where the read is 50 cards again.
  assert.deepEqual(gh.log.starts.find(([start]) => start === 100), [100, 50]);
});

test('a fault in the script is reported as such, with its stack in the log and no card data', async () => {
  const bad = item(pr({ number: 5 }), 'Todo');
  Object.defineProperty(bad, 'isArchived', { get() { throw new TypeError("Cannot read properties of undefined (reading 'x')"); } });
  const gh = fakeGithub({ pages: [boardPage([hbItem, bad])] });
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.match(core.failed[0], /^The sweep script failed \(TypeError\); nothing was changed\. The stack is in the run log\. See the board's/);
  assert.match(core.error[0], /^TypeError\n\s+at /);
  assert.doesNotMatch(core.error.join('\n'), /#5|ITEM_5/);
});

test('each red case without a health card has its own failure text', async () => {
  // Unreadable card, read not stopped: moves happen, and the text says so.
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), item(pr({ number: 6 }), 'Todo')]);
  let gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(0)]));
  let { core } = await run(gh);
  assert.equal(core.failed[0], `Some board cards could not be read. The board's "Board sweep:" card was not among the cards read, so it was not written (it may be one of them). 1 card(s) moved.`);
  assert.match(core.info.at(-1), /No "Board sweep:" card was written this run\.$/);
  // A stop with no unreadable card: no "may be an unreadable card".
  gh = withBoardFailures(fakeGithub({ pages: [] }), () => true, () => Object.assign(new Error('x'), { status: 502 }));
  ({ core } = await run(gh));
  assert.equal(core.failed[0], `GitHub returned an error while reading the board (Error 502); nothing was changed. The board's "Board sweep:" card was not among the cards read, so it was not written.`);
  // A stop after unreadable cards.
  const pages = Array.from({ length: 10 }, () => boardPage([], { hasNextPage: true }));
  gh = withBoardFailures(fakeGithub({ pages }), (size, after, query) => query.includes('nodes {'));
  ({ core } = await run(gh));
  assert.match(core.failed[0], /^GitHub could not return more than 5 board cards; .*nothing was changed\. The board's "Board sweep:" card was not among the cards read, so it was not written \(it may be one of the cards that could not be read\)\.$/);
});

test('board by cursor: the deadline also covers the cursor-only query, and a stop is not retried', async () => {
  const gh = cursorBoard({ total: 60, bad: [0] });
  // Calls: 50, 10, then three 1-card tries; the sixth call (the cursor-only query) starts past 5 minutes.
  const clock = slowCalls(gh, 61000);
  const sleeps = [];
  const { result, core } = await run(gh, { clock, sleep: async (ms) => { sleeps.push(ms); } });
  assert.equal(result.outcome, 'failed');
  assert.deepEqual(gh.log.skips, []);
  assert.deepEqual(sleeps, [2000, 4000]);
  assert.match(core.failed[0], /^Reading the board took longer than 5 minutes/);
});

test('board by cursor: a page read past the deadline stops at once, with no retry', async () => {
  const gh = cursorBoard({ total: 400, hbAt: 0 });
  const clock = slowCalls(gh, 61000);
  const sleeps = [];
  const { result } = await run(gh, { clock, sleep: async (ms) => { sleeps.push(ms); } });
  assert.equal(result.outcome, 'failed');
  assert.equal(gh.log.starts.length, 5);
  assert.deepEqual(sleeps, []);
});

test('the read deadline also covers the full linked-PR reads', async () => {
  const issues = Array.from({ length: 30 }, (_, i) => item(issue({ number: i + 1, linked: { totalCount: 9, nodes: [pr()] } }), 'Todo'));
  const inner = fakeGithub({ pages: [boardPage([hbItem, ...issues])] });
  let time = 0;
  let linkedCalls = 0;
  const gh = {
    ...inner,
    graphql: async (query, vars) => {
      if (query.includes('node(id:')) { linkedCalls += 1; time += 20000; return { node: { linked: linked(pr()), manual: linked() } }; }
      return inner.graphql(query, vars);
    },
  };
  const { result, core } = await run(gh, { clock: () => time });
  assert.equal(result.outcome, 'failed');
  assert.match(core.failed[0], /^Reading the board took longer than 5 minutes/);
  assert.ok(linkedCalls <= 16, `linked reads: ${linkedCalls}`);
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 0);
});

test('a script fault logs its name and stack frames, never its message', async () => {
  const bad = item(pr({ number: 5 }), 'Todo');
  Object.defineProperty(bad, 'isArchived', { get() { throw new SyntaxError('Unexpected token in secret-board-text'); } });
  const { core } = await run(fakeGithub({ pages: [boardPage([hbItem, bad])] }));
  assert.match(core.error[0], /^SyntaxError\n\s+at /);
  assert.doesNotMatch(core.error.join('\n'), /secret-board-text/);
});

// ---- A card GitHub does not return, whose own fields already leave it alone ----
// GitHub can answer the read of a card with an INTERNAL error at nodes.<i>.content.
// By the GraphQL spec the answer keeps the card's other fields and has
// `content: null`, as these fakes do.
const unreadContent = (it) => ({ ...it, content: null });

test('a Done card whose issue or PR GitHub does not return is left alone, and the run is ok', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), unreadContent(item(pr({ number: 6 }), 'Done')), hbItem]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(1, 'content')]));
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'ok');
  assert.deepEqual(result.problems, []);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5']);
  assert.equal(result.skipped['not returned by GitHub, status "Done" not managed'], 1);
  assert.equal(result.skipped.unreadable, undefined);
  assert.deepEqual(gh.reads.map((r) => r.size), [50]);
  const card = gh.writes.find((w) => w.kind === 'heartbeat-update');
  assert.match(card.title, /^Board sweep: OK, /);
  assert.match(card.body, /not returned by GitHub, status "Done" not managed 1/);
  assert.equal(core.warning.length, 0);
  // The public log keeps its one internal error line and the totals, and no card detail.
  assert.doesNotMatch(core.info.join('\n'), /not returned by GitHub|Done|#6/);
});

test('which cards GitHub does not return are problems, case by case', async () => {
  const cases = [
    // [case, card fields (null: the card itself is null in the answer), error paths, key it is counted under]
    ['Status Done, error inside content', { status: { name: 'Done' } }, [cardPath(1, 'content')], 'not returned by GitHub, status "Done" not managed'],
    ['Status Blocked, error deep in content', { status: { name: 'Blocked' } }, [cardPath(1, 'content', 'moves')], 'not returned by GitHub, status "Blocked" not managed'],
    ['Auto status Off', { hold: { name: 'Off' } }, [cardPath(1, 'content')], 'not returned by GitHub, auto status off'],
    ['archived on the board', { isArchived: true }, [cardPath(1, 'content')], 'not returned by GitHub, archived'],
    ['Status Todo, which the sweep manages', {}, [cardPath(1, 'content')], 'unreadable'],
    ['no Status', { status: null }, [cardPath(1, 'content')], 'unreadable'],
    ['Status Done, but the error is on the Status', { status: { name: 'Done' } }, [cardPath(1, 'status')], 'unreadable'],
    ['Status Done, errors in content and on the card', { status: { name: 'Done' } }, [cardPath(1, 'content'), cardPath(1)], 'unreadable'],
    ['the card itself is null in the answer', null, [cardPath(1, 'content')], 'unreadable'],
  ];
  for (const [name, over, paths, key] of cases) {
    const second = over === null ? null : { ...item(pr({ number: 6 }), 'Todo'), ...over, content: null };
    const page = boardPage([item(pr({ number: 5 }), 'Todo'), second, hbItem]);
    const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, paths));
    const { result } = await run(gh);
    assert.deepEqual(result.changes.map((c) => c.label), ['PR #5'], name);
    assert.equal(result.skipped[key], 1, name);
    assert.equal(result.outcome, key === 'unreadable' ? 'degraded' : 'ok', name);
    assert.equal(Object.keys(result.skipped).filter((k) => k === 'unreadable' || k.startsWith('not returned')).length, 1, name);
  }
});

test('many Done cards GitHub does not return do not stop the run', async () => {
  const cards = Array.from({ length: 8 }, (_, i) => unreadContent(item(pr({ number: 10 + i }), 'Done')));
  const page = boardPage([...cards, item(pr({ number: 5 }), 'Todo'), hbItem]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, cards.map((_, i) => cardPath(i, 'content'))));
  const { result } = await run(gh);
  assert.equal(result.outcome, 'ok');
  assert.equal(result.skipped['not returned by GitHub, status "Done" not managed'], 8);
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5']);
});

test('more than 5 cards GitHub does not return that the sweep might move still stop the run', async () => {
  const cards = Array.from({ length: 6 }, (_, i) => unreadContent(item(pr({ number: 10 + i }), 'Todo')));
  const page = boardPage([hbItem, ...cards, item(pr({ number: 5 }), 'Todo')]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, cards.map((_, i) => cardPath(i + 1, 'content'))));
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.match(core.failed[0], /^GitHub could not return more than 5 board cards/);
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 0);
});

test('with no health card seen, a card GitHub does not return blocks adding one, even when it is left alone', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), unreadContent(item(pr({ number: 6 }), 'Done'))]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(1, 'content')]));
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.ok(!gh.writes.some((w) => w.kind === 'heartbeat-add'));
  assert.equal(core.failed[0], `Some board cards could not be read. The board's "Board sweep:" card was not among the cards read, so it was not written (it may be one of them). 1 card(s) moved.`);
});

test('a dry run with a Done card GitHub does not return is ok and changes no Status', async () => {
  const page = boardPage([item(pr({ number: 5 }), 'Todo'), unreadContent(item(pr({ number: 6 }), 'Done')), hbItem]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(1, 'content')]));
  const { result } = await run(gh, { dryRun: true });
  assert.equal(result.outcome, 'ok');
  assert.equal(gh.writes.filter((w) => w.kind === 'status').length, 0);
  assert.match(gh.writes.find((w) => w.kind === 'heartbeat-update').title, /^Board sweep: DRY RUN, /);
});

test('journey: a card GitHub does not return, first in a Status the sweep manages, then set to Done by a person', async () => {
  let status = 'Review';
  const runOnce = async () => {
    const page = boardPage([hbItem, item(pr({ number: 5 }), 'Needs review'), unreadContent(item(pr({ number: 77 }), status))]);
    const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(2, 'content')]));
    const { result } = await run(gh);
    return { result, gh };
  };
  // Run 1: the card is in a Status the sweep manages, so it may need a move the sweep cannot work out.
  let { result, gh } = await runOnce();
  assert.equal(result.outcome, 'degraded');
  assert.equal(result.skipped.unreadable, 1);
  assert.match(gh.writes.find((w) => w.kind === 'heartbeat-update').title, /^Board sweep: NEEDS ATTENTION, /);
  // A person sets the card to Done. Runs 2 and 3 are ok and never write to that card.
  status = 'Done';
  for (let n = 2; n <= 3; n += 1) {
    ({ result, gh } = await runOnce());
    assert.equal(result.outcome, 'ok', `run ${n}`);
    assert.equal(result.skipped['not returned by GitHub, status "Done" not managed'], 1, `run ${n}`);
    assert.ok(!gh.writes.some((w) => w.item === 'ITEM_77'), `run ${n}`);
    assert.match(gh.writes.find((w) => w.kind === 'heartbeat-update').title, /^Board sweep: OK, /, `run ${n}`);
  }
});

test('board by cursor: a large board with a Done card GitHub does not return in a later page', async () => {
  const gh = cursorBoard({ total: 900, bad: [437], salvage: true, hbAt: 0, statusAt: (i) => (i === 437 ? 'Done' : 'Todo') });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'ok');
  assert.equal(gh.log.failing, 1);
  assert.deepEqual(gh.log.skips, []);
  assert.equal(result.skipped['not returned by GitHub, status "Done" not managed'], 1);
  // Cards 1 to 899 are PRs #2 to #900; #438 is the one GitHub does not return. Each other one is decided once.
  const want = Array.from({ length: 899 }, (_, k) => k + 2).filter((n) => n !== 438);
  assert.deepEqual(decided(result), want);
});

test('board by cursor: without data in the error, a Done card is stepped over and stays unreadable', async () => {
  const gh = cursorBoard({ total: 120, bad: [60], hbAt: 0, statusAt: (i) => (i === 60 ? 'Done' : 'Todo') });
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.equal(result.skipped.unreadable, 1);
  assert.deepEqual(gh.log.skips, ['c59']);
  assert.equal(Object.keys(result.skipped).filter((k) => k.startsWith('not returned')).length, 0);
});

test('a Done card left alone and a Todo card GitHub does not return are counted apart', async () => {
  const page = boardPage([hbItem, unreadContent(item(pr({ number: 6 }), 'Done')), unreadContent(item(pr({ number: 7 }), 'Todo')), item(pr({ number: 5 }), 'Todo')]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(1, 'content'), cardPath(2, 'content')]));
  const { result } = await run(gh);
  assert.equal(result.outcome, 'degraded');
  assert.equal(result.skipped.unreadable, 1);
  assert.equal(result.skipped['not returned by GitHub, status "Done" not managed'], 1);
  assert.ok(result.problems.includes('1 card(s) could not be read (GitHub returned an internal error); left as is.'));
  assert.deepEqual(result.changes.map((c) => c.label), ['PR #5']);
});

test('a stop after a card left alone, with no health card seen, still warns it may be that card', async () => {
  const first = boardPage([unreadContent(item(pr({ number: 6 }), 'Done')), item(pr({ number: 5 }), 'Todo')], { hasNextPage: true });
  const gh = withBoardFailures(
    fakeGithub({ pages: [] }),
    () => true,
    () => (gh.reads.length === 1
      ? cardError(first, [cardPath(0, 'content')])()
      : Object.assign(new Error('x'), { status: 502 })),
  );
  const { result, core } = await run(gh);
  assert.equal(result.outcome, 'failed');
  assert.equal(result.skipped.unreadable, undefined);
  assert.equal(core.failed[0], `GitHub returned an error while reading the board (Error 502); nothing was changed. The board's "Board sweep:" card was not among the cards read, so it was not written (it may be one of the cards that could not be read).`);
  assert.doesNotMatch(core.failed.join('\n'), /\d+ card\(s\) that could not/);
});

test('own fields: which reason wins when several apply, and a hold other than Off does not count', async () => {
  const cases = [
    [{ isArchived: true, hold: { name: 'Off' } }, 'not returned by GitHub, archived'],
    [{ status: { name: 'Done' }, hold: { name: 'Off' } }, 'not returned by GitHub, auto status off'],
    [{ hold: { name: 'On' } }, 'unreadable'],
  ];
  for (const [over, key] of cases) {
    const page = boardPage([hbItem, { ...item(pr({ number: 6 }), 'Todo'), ...over, content: null }]);
    const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(1, 'content')]));
    const { result } = await run(gh);
    assert.equal(result.skipped[key], 1, JSON.stringify(over));
  }
  // An error on the card itself makes it unreadable whichever order GitHub lists the errors in.
  const page = boardPage([hbItem, unreadContent(item(pr({ number: 6 }), 'Done'))]);
  const gh = withBoardFailures(fakeGithub({ pages: [] }), (size) => size === 50, cardError(page, [cardPath(1), cardPath(1, 'content')]));
  const { result } = await run(gh);
  assert.equal(result.skipped.unreadable, 1);
});

test('decide() still reports a card it cannot see as inaccessible, whatever its Status', () => {
  assert.deepEqual(sweep.decide({ isArchived: false, content: null, status: { name: 'Done' }, hold: { name: 'Off' } }), { skip: 'inaccessible' });
  assert.deepEqual(sweep.decide(item(pr({ state: 'CLOSED' }), 'Todo', { hold: { name: 'Off' } })), { skip: 'closed' });
});
