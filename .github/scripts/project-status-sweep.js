'use strict';
/**
 * Project status sweep for the ExtendDB Roadmap board (org Project 3).
 *
 * Run from the default branch by .github/workflows/project-status-sweep.yml.
 * It reads every open issue and pull request on the board and sets Status
 * from their real state:
 *
 *   Todo         issue with no assignee and no trusted open linked PR
 *   In Progress  issue assigned or with a trusted open linked PR; any PR that
 *                is a draft
 *   Changes requested
 *                ready PR with a changes-requested verdict from a reviewer
 *                who has not been asked to review again: waits on the author
 *   Needs review PR that is ready (not a draft) and waits on a reviewer: no
 *                review from another person yet, or its changes-requested
 *                reviewers have all been asked to review again
 *   Review       PR reviewed by a person other than its author (bots ignored)
 *                with no outstanding changes-requested verdict
 *
 * An issue takes the furthest status of its trusted open linked PRs, or
 * In Progress / Todo from its assignees, whichever is further.
 *
 * A PR whose only human review was dismissed still counts as reviewed: a
 * person did look at it.
 *
 * It never touches:
 *   - closed or merged items (the board's built-in workflows set Done)
 *   - draft (board-only), inaccessible and archived items
 *   - a card whose Status is not one of the five above (e.g. Done, Blocked)
 *   - a card whose "Auto status" field is "Off" (a permanent hold)
 *   - a card a person moved by hand, until the issue, the PR, or the issue's
 *     trusted linked PR changes again. "By hand" is read from the item's
 *     timeline (the last status-change event on this board was by a User).
 *
 * Trust: an issue only follows a linked PR whose author is an
 * owner/member/collaborator, or that a maintainer linked from the sidebar.
 * A "Closes #N" in an outside PR's body cannot move anyone else's card.
 *
 * Privacy: this runs in a public repo, so its Actions log is public while the
 * board is not. The log gets one line of totals, plus one line for each board
 * read GitHub fails (read number, the error's field path, GitHub's request
 * id): no issue or PR numbers, no statuses, no draft counts, no board
 * settings. Every detail (each move, each problem, what was skipped) goes to
 * one board-only draft card titled "Board sweep: ...", which only org members
 * can see.
 *
 * Health: that card is rewritten on every run that reaches it with the
 * outcome and time, so a stopped or failing sweep is visible on the board
 * (see "GitHub read errors" below for the runs that cannot). Dry runs write
 * only that card. A run fails (red, and GitHub emails the workflow's owner)
 * when card updates fail or the card itself cannot be written; other
 * problems are "degraded": the run stays green and the card title says
 * NEEDS ATTENTION.
 *
 * GitHub read errors: an INTERNAL error that names cards is answered from the
 * error's own data without those cards. A named card whose error sits inside
 * its issue or PR keeps its own fields; when those already leave it alone
 * (archived on the board, Auto status Off, or a Status the sweep does not
 * manage, such as Done) it is counted under "not returned by GitHub" and is
 * not a problem. Every other card GitHub does not return is unreadable: a
 * problem, and the run is degraded. Any other INTERNAL error is
 * read again in smaller pages, down to one card, which is stepped over (and
 * unreadable) if it still fails.
 * The run stops, red and with nothing changed, when more than MAX_UNREADABLE
 * cards are unreadable, when reading the board passes READ_DEADLINE_MS, or
 * when another error stops the read. The health card gets the reason only if it
 * was already read; otherwise it keeps its old text, because a card GitHub
 * could not return may be the health card, and writing a new one would
 * duplicate it. The first run on a board with no health card therefore needs
 * a clean read.
 */

const ORG = 'ExtendDB';
const PROJECT_NUMBER = 3;
const STATUS_FIELD = 'Status';
const HOLD_FIELD = 'Auto status';
const HOLD_OFF = 'Off';
const HEARTBEAT_PREFIX = 'Board sweep:';
// Statuses the sweep manages, lowest to highest.
const MANAGED = ['Todo', 'In Progress', 'Changes requested', 'Needs review', 'Review'];
const TRUSTED = new Set(['OWNER', 'MEMBER', 'COLLABORATOR']);
const REVIEW_STATES = new Set(['APPROVED', 'CHANGES_REQUESTED', 'COMMENTED', 'DISMISSED']);
// Built-in board workflows that also set Status and would fight the sweep.
const CONFLICTING_WORKFLOWS = [
  'Item added to project',
  'Item reopened',
  'Pull request linked to issue',
  'Code changes requested',
  'Code review approved',
];
const LINKED_LIMIT = 5; // more are fetched one issue at a time
const MIN_RATE_REMAINING = 500;
const RETRIES = 2;
const PAGE_SIZE = 50;
// More unreadable cards than this means GitHub is broadly failing, not one bad card.
// Cards GitHub does not return that their own fields already leave alone do not count.
const MAX_UNREADABLE = 5;
// Time the board read may take, from the first read. The job has 10 minutes; this
// leaves room for the token steps, the Status writes and the health card.
const READ_DEADLINE_MS = 5 * 60 * 1000;
// A stop the script chose, with wording that is safe for the public log.
class Stop extends Error {}
// Page sizes tried, in order, when GitHub answers a page with an INTERNAL error.
const PAGE_SIZES = [PAGE_SIZE, 10, 1];

const rank = (status) => MANAGED.indexOf(status);
const latest = (...times) => times.filter(Boolean).sort().at(-1);
const defaultSleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const MOVES = (type) => `
fragment ${type}Moves on ${type === 'pr' ? 'PullRequest' : 'Issue'}TimelineItemsConnection {
  nodes { ... on ProjectV2ItemStatusChangedEvent { createdAt actor { __typename } project { number } } }
}`;

const PR_FRAGMENT = `
fragment pr on PullRequest {
  id
  number
  state
  isDraft
  updatedAt
  authorAssociation
  author { login }
  reviews(last: 30) {
    nodes { state submittedAt author { login __typename } }
  }
  verdicts: latestOpinionatedReviews(first: 50) {
    nodes { state author { login __typename } }
  }
  reviewRequests(first: 10) {
    nodes { requestedReviewer { __typename ... on User { login } } }
  }
}`;

const LINKED_FIELDS = (limit) => `
  linked: closedByPullRequestsReferences(first: ${limit}, includeClosedPrs: false) {
    totalCount
    nodes { ...pr }
  }
  manual: closedByPullRequestsReferences(first: ${limit}, includeClosedPrs: false, userLinkedOnly: true) {
    totalCount
    nodes { id }
  }`;

const PROJECT_HEAD = `
      id
      field(name: "${STATUS_FIELD}") {
        ... on ProjectV2SingleSelectField { id options { id name } }
      }`;

// One page of board items. A page GitHub cannot execute is read again in
// smaller pieces (see readPage), so the size is a parameter.
const pageQuery = (size) => `
query($org: String!, $num: Int!, $after: String) {
  rateLimit { cost remaining }
  organization(login: $org) {
    projectV2(number: $num) {${PROJECT_HEAD}
      items(first: ${size}, after: $after) {
        pageInfo { hasNextPage endCursor }
        nodes {
          id
          isArchived
          status: fieldValueByName(name: "${STATUS_FIELD}") {
            ... on ProjectV2ItemFieldSingleSelectValue { name }
          }
          hold: fieldValueByName(name: "${HOLD_FIELD}") {
            ... on ProjectV2ItemFieldSingleSelectValue { name }
          }
          content {
            __typename
            ... on DraftIssue { id title }
            ... on PullRequest {
              ...pr
              moves: timelineItems(last: 10, itemTypes: [PROJECT_V2_ITEM_STATUS_CHANGED_EVENT]) { ...prMoves }
            }
            ... on Issue {
              id
              number
              state
              updatedAt
              assignees { totalCount }
              moves: timelineItems(last: 10, itemTypes: [PROJECT_V2_ITEM_STATUS_CHANGED_EVENT]) { ...issueMoves }
              ${LINKED_FIELDS(LINKED_LIMIT)}
            }
          }
        }
      }
    }
  }
}
${PR_FRAGMENT}
${MOVES('pr')}
${MOVES('issue')}`;
const QUERY = pageQuery(PAGE_SIZE);

// Only the cursor of the card after $after: steps over a card whose data
// GitHub cannot return.
const SKIP_QUERY = `
query($org: String!, $num: Int!, $after: String) {
  rateLimit { cost remaining }
  organization(login: $org) {
    projectV2(number: $num) {${PROJECT_HEAD}
      items(first: 1, after: $after) { pageInfo { hasNextPage endCursor } }
    }
  }
}`;

// Full linked-PR lists for an issue whose first page was truncated.
const LINKED_QUERY = `
query($id: ID!) {
  node(id: $id) {
    ... on Issue { ${LINKED_FIELDS(100)} }
  }
}
${PR_FRAGMENT}`;

const WORKFLOWS_QUERY = `
query($org: String!, $num: Int!) {
  organization(login: $org) {
    projectV2(number: $num) { workflows(first: 30) { nodes { name enabled } } }
  }
}`;

const UPDATE = `
mutation($p: ID!, $i: ID!, $f: ID!, $o: String!) {
  updateProjectV2ItemFieldValue(input: {
    projectId: $p, itemId: $i, fieldId: $f, value: { singleSelectOptionId: $o }
  }) { projectV2Item { id } }
}`;

const ADD_DRAFT = `
mutation($p: ID!, $t: String!, $b: String!) {
  addProjectV2DraftIssue(input: { projectId: $p, title: $t, body: $b }) { projectItem { id } }
}`;

const UPDATE_DRAFT = `
mutation($d: ID!, $t: String!, $b: String!) {
  updateProjectV2DraftIssue(input: { draftIssueId: $d, title: $t, body: $b }) { draftIssue { id } }
}`;

/** Is this review by a person who is not the PR's author? */
const byOtherHuman = (review, author) =>
  review.author?.__typename === 'User' && review.author.login !== author;

/** Status a pull request's card should have. */
function prStatus(pr) {
  if (pr.isDraft) return 'In Progress';
  const author = pr.author?.login;

  // Reviewers asked to look again: their old verdict is no longer the last word.
  const requested = new Set(
    (pr.reviewRequests?.nodes ?? []).map((r) => r.requestedReviewer?.login).filter(Boolean),
  );

  // One current verdict per reviewer (dismissed ones are already dropped).
  const verdicts = (pr.verdicts?.nodes ?? []).filter((r) => byOtherHuman(r, author));
  const blocking = verdicts.filter(
    (r) => r.state === 'CHANGES_REQUESTED' && !requested.has(r.author.login),
  );
  // A reviewer asked for changes and the author has not asked them back yet:
  // the ball is with the author.
  if (blocking.length > 0) return 'Changes requested';
  // Every changes-requested reviewer was asked to look again: the ball is
  // back with a reviewer.
  if (verdicts.some((r) => r.state === 'CHANGES_REQUESTED')) return 'Needs review';
  if (verdicts.length > 0) return 'Review';

  // No verdict yet: any submitted human review (comment, dismissed) still counts.
  const reviewed = (pr.reviews?.nodes ?? []).some(
    (r) => r.submittedAt && REVIEW_STATES.has(r.state) && byOtherHuman(r, author),
  );
  return reviewed ? 'Review' : 'Needs review';
}

/** Open linked PRs an issue may follow. */
function trustedOpenPrs(issue) {
  const manual = new Set((issue.manual?.nodes ?? []).map((p) => p.id));
  return (issue.linked?.nodes ?? []).filter(
    (pr) => pr.state === 'OPEN' && (TRUSTED.has(pr.authorAssociation) || manual.has(pr.id)),
  );
}

/** Status an issue's card should have. */
function issueStatus(issue) {
  let best = issue.assignees.totalCount > 0 ? 'In Progress' : 'Todo';
  for (const pr of trustedOpenPrs(issue)) {
    // Any trusted open PR means work has started, at least In Progress.
    const s = prStatus(pr);
    if (rank(s) > rank(best)) best = s;
  }
  return best;
}

/** Last status change on this board, from the issue's or PR's timeline. */
function lastMove(content) {
  return (content.moves?.nodes ?? []).filter((e) => e.project?.number === PROJECT_NUMBER).at(-1);
}

/**
 * Why a card is left alone whatever its issue or PR says, from the card's own
 * fields (board archive, Auto status, Status), or null.
 */
function ownSkip(item) {
  if (item.isArchived) return 'archived';
  if (item.hold?.name === HOLD_OFF) return 'auto status off';
  const current = item.status?.name ?? null;
  if (current !== null && rank(current) === -1) return `status "${current}" not managed`;
  return null;
}

/** Decide what to do with one board item: { target } or { skip: reason }. */
function decide(item) {
  if (item.isArchived) return { skip: 'archived' };
  const c = item.content;
  if (!c) return { skip: 'inaccessible' };
  if (c.__typename !== 'PullRequest' && c.__typename !== 'Issue') return { skip: 'draft item' };
  if (c.state !== 'OPEN') return { skip: 'closed' };
  const own = ownSkip(item);
  if (own) return { skip: own };

  const current = item.status?.name ?? null;

  // A person moved this card: keep it until the work changes again.
  const move = lastMove(c);
  if (move?.actor?.__typename === 'User') {
    const changedAt = c.__typename === 'Issue'
      ? latest(c.updatedAt, ...trustedOpenPrs(c).map((p) => p.updatedAt))
      : c.updatedAt;
    if (changedAt <= move.createdAt) return { skip: 'set by hand' };
  }

  const target = c.__typename === 'PullRequest' ? prStatus(c) : issueStatus(c);
  if (target === current) return { skip: 'up to date' };
  return { target };
}

/** Run a GraphQL call, retrying a few times with backoff. */
async function withRetry(fn, sleep, retryable = () => true) {
  let lastErr;
  for (let attempt = 0; attempt <= RETRIES; attempt += 1) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      if (!retryable(err)) break;
      if (attempt < RETRIES) await sleep(2000 * 2 ** attempt);
    }
  }
  throw lastErr;
}

/** GitHub could not execute the query ("Something went wrong ..."). */
const isInternal = (err) => (err.errors ?? []).some(
  (e) => e.type === 'INTERNAL' || /Something went wrong while executing your query/.test(e.message ?? ''),
);

const ITEMS_PATH = ['organization', 'projectV2', 'items', 'nodes'];

/**
 * The error carries the page GitHub could build. When every error sits inside
 * a card (path organization.projectV2.items.nodes.<i>...), return that page
 * without those cards, and list each of them in `unread`. A card the error
 * touched is never decided. Its own fields (board archive, Auto status,
 * Status) are passed on as `item` only when every error for it sits inside its
 * `content`: GraphQL nulls only the field that failed, and `content` may be
 * null, so the card's other fields are what GitHub stored. Any other error on
 * the card may have nulled those fields, so its `item` is null. Any other
 * error shape returns null.
 */
function salvagePage(err) {
  const paths = (err.errors ?? []).map((e) => e.path);
  const inCard = (path) => Array.isArray(path)
    && ITEMS_PATH.every((k, i) => path[i] === k)
    && Number.isInteger(path[ITEMS_PATH.length]);
  if (paths.length === 0 || !paths.every(inCard)) return null;
  const p = err.data?.organization?.projectV2;
  const items = p?.items;
  if (!p?.id || !Array.isArray(items?.nodes)) return null;
  const { hasNextPage, endCursor } = items.pageInfo ?? {};
  // A page that says more follows must say where, or the rest of the board would be dropped silently.
  if (typeof hasNextPage !== 'boolean' || (hasNextPage && typeof endCursor !== 'string')) return null;
  const at = ITEMS_PATH.length;
  // Card index -> whether every error for it sits inside its content.
  const touched = new Map();
  for (const path of paths) {
    const i = path[at];
    if (!(i >= 0 && i < items.nodes.length)) continue;
    touched.set(i, (touched.get(i) ?? true) && path[at + 1] === 'content');
  }
  const nodes = [];
  const unread = [];
  items.nodes.forEach((node, i) => {
    if (node && !touched.has(i)) nodes.push(node);
    else unread.push({ item: node && touched.get(i) ? node : null });
  });
  return {
    data: { ...err.data, organization: { projectV2: { ...p, items: { ...items, nodes } } } },
    unread,
  };
}

/**
 * Stop once the board read passes its deadline. Checked before each read call,
 * so a single call that hangs is bounded only by GitHub's own request timeout.
 */
function checkDeadline(budget) {
  if (budget.clock() > budget.deadline) {
    throw new Stop(`Reading the board took longer than ${READ_DEADLINE_MS / 60000} minutes; stopped before the job timeout, nothing was changed.`);
  }
}

/**
 * Read one page of board items. When GitHub answers with an INTERNAL error
 * inside some cards, the page is taken from the error without them (see
 * salvagePage). Any other INTERNAL error repeats for the same page, so it is
 * not retried at the same size: the page is read again from the same cursor
 * in smaller pieces. A single card that still fails is retried, then stepped
 * over and counted in `unreadable`, so one bad card cannot stop the sweep.
 */
async function readPage(github, after, sleep, log = () => {}, budget = { level: 0, stickyLeft: 0, deadline: Infinity, clock: Date.now }) {
  const vars = { org: ORG, num: PROJECT_NUMBER, after };
  // Checked before every call, retries included, so slow failing calls cannot pass the
  // job timeout. A Stop is never retried.
  const call = (query) => {
    checkDeadline(budget);
    return github.graphql(query, vars);
  };
  const notStop = (err) => !(err instanceof Stop);
  // After a failure the smaller size is kept for the cards the failed read would have
  // covered, then the full size is tried again. Without that, every card before the bad
  // one would cost a failing 50-card read first.
  const consume = (n) => {
    if (budget.level === 0) return;
    budget.stickyLeft -= n;
    if (budget.stickyLeft <= 0) Object.assign(budget, { level: 0, stickyLeft: 0 });
  };
  for (let k = budget.level; k < PAGE_SIZES.length; k += 1) {
    const size = PAGE_SIZES[k];
    const last = k === PAGE_SIZES.length - 1;
    try {
      const data = await withRetry(
        () => call(size === PAGE_SIZE ? QUERY : pageQuery(size)),
        sleep,
        (err) => notStop(err) && (last || !isInternal(err)),
      );
      consume(data.organization.projectV2.items.nodes.length);
      return { data, unread: [] };
    } catch (err) {
      if (!isInternal(err)) throw err;
      // Public log: field names, list positions and GitHub's request id, never card data.
      const paths = [...new Set((err.errors ?? []).map((e) => (e.path ?? []).join('.')).filter(Boolean))];
      const requestId = /Please include `([^`]+)`/.exec(err.errors?.[0]?.message ?? '')?.[1];
      log(`GitHub internal error reading ${size} card(s) at path ${paths.join(' | ') || '(none given)'}${requestId ? `, request id ${requestId}` : ''}`);
      const salvaged = salvagePage(err);
      if (salvaged) {
        consume(salvaged.data.organization.projectV2.items.nodes.length + salvaged.unread.length);
        return salvaged;
      }
      if (!last) {
        Object.assign(budget, { level: k + 1, stickyLeft: size });
        continue;
      }
      const data = await withRetry(() => call(SKIP_QUERY), sleep, notStop);
      const p = data.organization.projectV2;
      Object.assign(budget, { level: 0, stickyLeft: 0 });
      return { data: { ...data, organization: { projectV2: { ...p, items: { ...p.items, nodes: [] } } } }, unread: [{ item: null }] };
    }
  }
  throw new Error('unreachable');
}

/** Fill in linked-PR lists that the paged query cut short. */
async function completeLinked(github, issue, sleep, budget = { clock: Date.now, deadline: Infinity }) {
  const truncated = ['linked', 'manual'].some((k) => issue[k] && issue[k].totalCount > issue[k].nodes.length);
  if (!truncated) return;
  const { node } = await withRetry(
    () => { checkDeadline(budget); return github.graphql(LINKED_QUERY, { id: issue.id }); },
    sleep,
    (err) => !(err instanceof Stop),
  );
  issue.linked = node.linked;
  issue.manual = node.manual;
  for (const k of ['linked', 'manual']) {
    if (issue[k].totalCount > issue[k].nodes.length) {
      throw new Error(`more than ${issue[k].nodes.length} linked PRs`);
    }
  }
}

/** Board workflows that are on and would also set Status. */
async function conflictingWorkflows(github) {
  const data = await github.graphql(WORKFLOWS_QUERY, { org: ORG, num: PROJECT_NUMBER });
  return data.organization.projectV2.workflows.nodes
    .filter((w) => w.enabled && CONFLICTING_WORKFLOWS.includes(w.name))
    .map((w) => w.name);
}

/**
 * Rewrite (or create) the board's health card. Never throws. Errors are not
 * logged in detail: the log is public.
 */
async function writeHeartbeat({ github, project, heartbeat, title, body, sleep }) {
  try {
    if (heartbeat) {
      await withRetry(() => github.graphql(UPDATE_DRAFT, { d: heartbeat.id, t: title, b: body }), sleep);
    } else {
      await withRetry(() => github.graphql(ADD_DRAFT, { p: project.id, t: title, b: body }), sleep);
    }
    return true;
  } catch {
    return false;
  }
}

const MAX_CARD_LINES = 300;

/** Private health-card body: every detail of the run. */
function cardBody({ outcome, dryRun, moves, problems, skipped, cost, runUrl }) {
  const lines = moves.slice(0, MAX_CARD_LINES);
  return [
    `Outcome: **${outcome}**${dryRun ? ' (dry run: no Status was changed)' : ''}`,
    ...(runUrl ? [`Run: ${runUrl}`] : []),
    '',
    ...(problems.length ? ['**Problems**', ...problems.map((p) => `- ${p}`), ''] : []),
    `**${dryRun ? 'Would move' : 'Moved'}** (${moves.length})`,
    ...(lines.length ? lines.map((m) => `- ${m}`) : ['- none']),
    ...(moves.length > lines.length ? [`- ...and ${moves.length - lines.length} more`] : []),
    '',
    `**Left alone**: ${Object.entries(skipped).map(([k, v]) => `${k} ${v}`).join(', ') || 'none'}`,
    `Query cost: ${cost}`,
  ].join('\n');
}

/**
 * Sweep the board. `github` is the octokit from actions/github-script.
 * With dryRun, log the changes without making them.
 * Returns { outcome: 'ok' | 'degraded' | 'failed', problems, changes, skipped, failed }.
 */
async function sweep({ github, core, dryRun = false, runUrl = '', now = new Date(), sleep = defaultSleep, clock = Date.now }) {
  const problems = [];
  const skipped = {};
  const changes = [];
  let project = null;
  let heartbeat = null;
  let after = null;
  let cost = 0;
  let unreadable = 0; // cards GitHub did not return that the sweep might have moved
  let hidden = 0; // every card GitHub did not return, the unreadable ones included
  let reads = 0;

  const budget = { level: 0, stickyLeft: 0, deadline: clock() + READ_DEADLINE_MS, clock };
  let stopReason = null;
  try {
    do {
      reads += 1;
      const { data, unread } = await readPage(github, after, sleep, (m) => core.info(`Read ${reads}: ${m}`), budget);
      for (const u of unread) {
        hidden += 1;
        // A card left alone whatever its content says needs no content: not a problem.
        const own = u.item ? ownSkip(u.item) : null;
        if (own) {
          const key = `not returned by GitHub, ${own}`;
          skipped[key] = (skipped[key] ?? 0) + 1;
        } else {
          unreadable += 1;
        }
      }
      if (unreadable > MAX_UNREADABLE) {
        throw new Stop(`GitHub could not return more than ${MAX_UNREADABLE} board cards; stopped instead of skipping them one by one, nothing was changed.`);
      }
      cost += data.rateLimit?.cost ?? 0;
      const p = data.organization.projectV2;
      project ??= p;

      for (const item of p.items.nodes) {
        const c = item.content;
        if (c?.__typename === 'DraftIssue' && c.title?.startsWith(HEARTBEAT_PREFIX)) {
          heartbeat ??= c;
          continue;
        }
        if (c?.__typename === 'Issue') {
          try {
            await completeLinked(github, c, sleep, budget);
          } catch (err) {
            if (err instanceof Stop) throw err;
            problems.push(`issue #${c.number}: could not read all linked PRs (${err.message}); left as is.`);
            skipped['incomplete data'] = (skipped['incomplete data'] ?? 0) + 1;
            continue;
          }
        }
        const d = decide(item);
        if (d.skip) {
          skipped[d.skip] = (skipped[d.skip] ?? 0) + 1;
        } else {
          changes.push({
            itemId: item.id,
            label: `${c.__typename === 'PullRequest' ? 'PR' : 'issue'} #${c.number}`,
            from: item.status?.name ?? '(none)',
            to: d.target,
          });
        }
      }

      after = p.items.pageInfo.hasNextPage ? p.items.pageInfo.endCursor : null;
      const remaining = data.rateLimit?.remaining;
      if (after && remaining !== undefined && remaining < MIN_RATE_REMAINING) {
        problems.push(`API rate limit low (${remaining} left); stopped reading the board early.`);
        after = null;
      }
    } while (after);
  } catch (err) {
    // Fixed wording only: a GitHub error object can carry board positions. An error
    // with neither `errors` nor `status` is a fault in this script, not GitHub's; its
    // stack (file names and line numbers) goes to the log to point at it.
    const fromGitHub = Array.isArray(err?.errors) || Number.isInteger(err?.status);
    if (err instanceof Stop) {
      stopReason = err.message;
    } else if (fromGitHub) {
      stopReason = `GitHub returned an error while reading the board (${err.name ?? 'Error'}${Number.isInteger(err.status) ? ` ${err.status}` : ''}); nothing was changed.`;
    } else {
      stopReason = `The sweep script failed (${err?.name ?? 'Error'}); nothing was changed. The stack is in the run log.`;
      core.error([err?.name ?? 'Error', ...String(err?.stack ?? '').split('\n').filter((l) => /^\s+at /.test(l))].join('\n'));
    }
    problems.push(stopReason, 'The read stopped early, so the counts on this card cover only the cards read.');
    changes.length = 0;
  }

  if (unreadable) {
    problems.push(`${unreadable} card(s) could not be read (GitHub returned an internal error); left as is.`);
    skipped['unreadable'] = unreadable;
  }
  if (skipped.inaccessible) {
    problems.push(
      `${skipped.inaccessible} card(s) are from repos the sweep's GitHub App cannot read; install the App there.`,
    );
  }

  try {
    const conflicts = await conflictingWorkflows(github);
    if (conflicts.length) {
      problems.push(`Board workflows that also set Status are on: ${conflicts.join(', ')}. Turn them off.`);
    }
  } catch (err) {
    // Not a problem worth flagging: the token may simply lack that read.
  }

  let failed = 0;
  const moves = [];
  if (project && !project.field) {
    problems.push(`No "${STATUS_FIELD}" single-select field on the board; nothing changed.`);
    changes.length = 0;
  }
  for (const ch of changes) {
    const option = project.field.options.find((o) => o.name === ch.to);
    if (!option) {
      problems.push(`${ch.label}: board has no "${ch.to}" status option; left as ${ch.from}.`);
      ch.to = null;
      continue;
    }
    if (!dryRun) {
      try {
        await withRetry(
          () => github.graphql(UPDATE, { p: project.id, i: ch.itemId, f: project.field.id, o: option.id }),
          sleep,
        );
      } catch (err) {
        failed += 1;
        problems.push(`${ch.label}: update to ${ch.to} failed after ${RETRIES + 1} tries (${err.message}).`);
        ch.to = null;
        continue;
      }
    }
    moves.push(`${ch.label}: ${ch.from} -> ${ch.to}`);
  }

  // The health card is the only alert channel, so failing to write it fails the run.
  let outcome = failed || stopReason ? 'failed' : problems.length ? 'degraded' : 'ok';
  const stamp = now.toISOString().slice(0, 16).replace('T', ' ');
  const label = dryRun ? 'DRY RUN' : outcome === 'ok' ? 'OK' : 'NEEDS ATTENTION';
  // A card GitHub could not return (even one left alone), or a read that stopped early, may
  // hide the health card; adding a new one would leave a duplicate, so without one in hand
  // the run fails and says why.
  const cardUnsafe = (hidden || stopReason) && !heartbeat;
  const cardWritten = project && !cardUnsafe
    ? await writeHeartbeat({
      github,
      project,
      heartbeat,
      title: `${HEARTBEAT_PREFIX} ${label}, last run ${stamp} UTC`,
      body: cardBody({ outcome, dryRun, moves, problems, skipped, cost, runUrl }),
      sleep,
    })
    : false;
  if (!cardWritten) outcome = 'failed';

  // Public log: totals only. Details are on the private card.
  const issues = problems.length + (cardWritten ? 0 : 1);
  core.info(
    `Sweep ${outcome}${dryRun ? ' (dry run)' : ''}: ${moves.length} card(s) ${dryRun ? 'would move' : 'moved'}, `
    + `${issues} problem(s), query cost ${cost}. `
    + (cardWritten ? `Details are on the board's "${HEARTBEAT_PREFIX}" card.` : `No "${HEARTBEAT_PREFIX}" card was written this run.`),
  );
  if (outcome === 'degraded') core.warning(`${problems.length} problem(s); see the board's "${HEARTBEAT_PREFIX}" card.`);
  if (outcome === 'failed') {
    const notSeen = `The board's "${HEARTBEAT_PREFIX}" card was not among the cards read, so it was not written`;
    let why;
    if (cardWritten) {
      why = stopReason
        ? `${stopReason} See the board's "${HEARTBEAT_PREFIX}" card.`
        : `${failed} card update(s) failed; see the board's "${HEARTBEAT_PREFIX}" card.`;
    } else if (cardUnsafe && stopReason && hidden) {
      // No count here: it would include cards the sweep leaves alone.
      why = `${stopReason} ${notSeen} (it may be one of the cards that could not be read).`;
    } else if (cardUnsafe && stopReason) {
      why = `${stopReason} ${notSeen}.`;
    } else if (cardUnsafe) {
      why = `Some board cards could not be read. ${notSeen} (it may be one of them). `
        + `${moves.length} card(s) ${dryRun ? 'would move' : 'moved'}.`;
    } else {
      why = `Could not write the board's "${HEARTBEAT_PREFIX}" card; check the GitHub App's install and permissions.`;
    }
    core.setFailed(why);
  }
  return { outcome, problems, changes, moves, skipped, failed, cardWritten };
}

module.exports = sweep;
Object.assign(module.exports, {
  prStatus,
  issueStatus,
  decide,
  QUERY,
  SKIP_QUERY,
  LINKED_QUERY,
  WORKFLOWS_QUERY,
  HEARTBEAT_PREFIX,
  HOLD_FIELD,
  HOLD_OFF,
});
