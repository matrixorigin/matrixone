// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
'use strict';

const { setTimeout: sleep } = require('node:timers/promises');
const { createHash } = require('node:crypto');
const { mainEvent, nativeWorkflow, approvalWorkflow } = require('./pr-run.cjs');
const { mainRevision, verifyBase } = require('./change-scope.cjs');
const { proveSync } = require('./sync-proof.cjs');

const checkName = 'External CI admission';
const requestName = 'External CI request';
const admissionWorkflow = 'external-ci-admission.yml';
const workflow = '.github/workflows/' + admissionWorkflow;
const command = '/ok-to-test ';
const sha = /^[0-9a-f]{40}$/;
const policy = 'approved-revision';
const mergify = 37929162;
const githubWebFlow = 19864447;
const pageSize = 100;
const maxPages = 10;
const day = 86400000;
const maxUpdates = 8;
const renewMessage = 'Approval expired or sync limit reached. Authorize the current SHA again.';

function receipt(text) {
  return createHash('sha256').update(text).digest('hex');
}

function deployment(repository, env) {
  if (repository.default_branch !== 'main' || repository.private !== false ||
      !Number.isSafeInteger(repository.id) || env.GITHUB_REF !== 'refs/heads/main' ||
      env.FORK_CI_REPOSITORY !== String(repository.id))
    throw Error('Invalid fork CI deployment for this repository');
}

function ownsSource(pr, id) {
  return Number.isSafeInteger(id) && (pr.head.repo.id === pr.base.repo.id ||
    (pr.user?.type === 'User' && pr.user.id === id &&
     pr.head.repo.owner?.type === 'User' && pr.head.repo.owner.id === id));
}

async function writer(api, repo, login, id) {
  const { data } = await api.repos.getCollaboratorPermissionLevel({ ...repo, username: login });
  return data.user?.id === id && ['admin', 'write', 'maintain'].includes(data.permission);
}

async function writerSource(api, repo, pr) {
  return pr.head.repo.id === pr.base.repo.id ||
    (ownsSource(pr, pr.user?.id) && await writer(api, repo, pr.user.login, pr.user.id));
}

// Opening one's own PR submits the event SHA. Subsequent commits must come
// from the writer, even when the author and repository owner are unchanged.
async function submittedByWriter(api, repo, payload, live, env) {
  const { sender, action, pull_request: pr } = payload;
  return sender.type === 'User' && String(sender.id) === env.GITHUB_ACTOR_ID &&
    (action === 'opened' || (action === 'synchronize' && payload.after === pr.head.sha &&
      sha.test(payload.before) && payload.before !== payload.after)) &&
    ownsSource(pr, sender.id) && ownsSource(live, sender.id) &&
    await writer(api, repo, sender.login, sender.id);
}

// Another writer may update a writer's fork only through a verified main
// merge. This selects candidates. The controller still proves the full tree.
async function writerUpdate(api, repo, payload, live, env) {
  const { sender, before, after, pull_request: pr } = payload;
  if (payload.action !== 'synchronize' || sender.type !== 'User' || sender.id === pr.user.id ||
      String(sender.id) !== env.GITHUB_ACTOR_ID || pr.head.repo.id === pr.base.repo.id ||
      !sha.test(before) || after !== pr.head.sha || before === after ||
      !await writerSource(api, repo, live) || !await writer(api, repo, sender.login, sender.id)) return false;
  const { data } = await api.repos.getCommit({ ...repo, ref: after, per_page: 1 });
  return signedMerge(data, after, sender) && data.parents?.length === 2 &&
    data.parents[0].sha === before && data.parents[1].sha === pr.base.sha;
}

function isMergify(sender) {
  return sender?.type === 'Bot' && sender.id === mergify && sender.login === 'mergify[bot]';
}

function botSync(payload) {
  const { sender, before, after, pull_request: pr } = payload;
  return payload.action === 'synchronize' && isMergify(sender) &&
    sha.test(before) && after === pr.head.sha && after !== before;
}

async function verifiedBotCommit(api, repo, ref) {
  const { data } = await api.repos.getCommit({ ...repo, ref, per_page: 1 });
  return signedByMergify(data, ref);
}

function signedByMergify(data, ref) {
  return signedMerge(data, ref, { id: mergify, type: 'Bot' });
}

function signedMerge(data, ref, actor) {
  const signature = data.commit.verification;
  return data.sha === ref && data.author?.id === actor.id && data.author.type === actor.type &&
    data.committer?.id === githubWebFlow && signature?.verified === true && signature.reason === 'valid';
}

function request(event, payload) {
  if (event === 'issue_comment' && payload.action === 'created' && payload.issue.pull_request) {
    const { comment, issue, sender, repository } = payload;
    const head = comment.body.slice(command.length);
    const issueUrl = 'https://api.github.com/repos/' + repository.full_name + '/issues/' + issue.number;
    if (sender.type === 'User' && sender.id === comment.user.id && comment.user.type === 'User' &&
        comment.issue_url === issueUrl && issue.url === issueUrl &&
        comment.body.startsWith(command) && sha.test(head) && comment.created_at === comment.updated_at &&
        typeof comment.node_id === 'string' && /^[A-Za-z0-9_=-]{1,128}$/.test(comment.node_id))
      return { number: issue.number, head, comment: comment.node_id, issued: Date.parse(comment.created_at) };
  }
  if (event === 'pull_request_target') {
    const { pull_request: pr } = payload;
    if (botSync(payload)) return { number: pr.number, head: payload.after, before: payload.before };
    if (payload.sender.type === 'User' && payload.sender.id !== mergify &&
        ['opened', 'synchronize'].includes(payload.action))
      return { number: pr.number, head: pr.head.sha, submission: true };
  }
  throw Error('Unsupported authorization event');
}

// The original command names the reviewed SHA even after the PR advances.
async function verifyCommand(github, grant, number) {
  const { node } = await github.graphql(`query Command($id: ID!) {
    node(id: $id) { ... on IssueComment {
      id author { ... on User { databaseId } }
      issue { number repository { databaseId } }
      body createdAt updatedAt lastEditedAt
    } }
  }`, { id: grant.comment });
  if (node?.id !== grant.comment || node.issue?.number !== number ||
      node.issue.repository.databaseId !== grant.repository || node.author?.databaseId !== grant.user ||
      node.body !== command + grant.original || node.lastEditedAt !== null ||
      node.updatedAt !== node.createdAt || Date.parse(node.createdAt) !== grant.issued)
    throw Error('Expected the original unedited PR comment');
}

async function verifyLifecycle(github, repo, number, issued) {
  // Include events in the same second even when "since" is exclusive.
  const since = new Date(issued - 1000).toISOString();
  const { repository } = await github.graphql(`query Lifecycle($owner: String!, $repo: String!, $number: Int!, $since: DateTime!) {
    repository(owner: $owner, name: $repo) {
      pullRequest(number: $number) {
        timelineItems(first: 100, since: $since, itemTypes: [
          CLOSED_EVENT, BASE_REF_CHANGED_EVENT, CONVERT_TO_DRAFT_EVENT, HEAD_REF_FORCE_PUSHED_EVENT
        ]) {
          pageInfo { hasNextPage }
          nodes {
            ... on ClosedEvent { createdAt }
            ... on BaseRefChangedEvent { createdAt }
            ... on ConvertToDraftEvent { createdAt }
            ... on HeadRefForcePushedEvent { createdAt }
          }
        }
      }
    }
  }`, { ...repo, number, since });
  const history = repository.pullRequest.timelineItems;
  if (history.pageInfo.hasNextPage !== false || !history.nodes.every(e => Date.parse(e.createdAt) < issued))
    throw Error('Review PR lifecycle again');
}

function needsRenewal(grant, now) {
  if (grant.route !== 'external') return false;
  if (!Number.isFinite(grant.issued) || grant.issued > now) throw Error('Invalid approval timestamp');
  return now - grant.issued >= day || grant.depth > maxUpdates;
}

// Never interpret a missing page as absence of a prior grant or active run.
async function* history(field, read) {
  const seen = new Set();
  let total;
  for (let page = 1; page <= maxPages; page++) {
    const { data } = await read({ per_page: pageSize, page });
    const rows = data[field];
    if (page === 1) total = data.total_count;
    if (!Number.isSafeInteger(total) || total < 0 || data.total_count !== total ||
        !Array.isArray(rows) || rows.length !== Math.min(pageSize, total - seen.size))
      throw Error('Incomplete or changing CI history. Wait for pending runs to finish and retry.');
    if (total > maxPages * pageSize)
      throw Error('CI history exceeds the admission limit. Contact a CI maintainer.');
    for (const row of rows) {
      if (!Number.isSafeInteger(row.id) || row.id < 1 || seen.has(row.id))
        throw Error('Inconsistent CI history. Retry when runs have settled.');
      seen.add(row.id);
      yield row;
    }
    if (seen.size === total) return;
  }
  throw Error('Incomplete CI history');
}

function checkHistory(api, repo, ref, name = checkName) {
  return history('check_runs', page => api.checks.listForRef({ ...repo, ref, check_name: name,
    filter: 'all', app_id: 15368, ...page }));
}

async function records(api, repo, ref, key, repository) {
  const matches = [];
  for await (const check of checkHistory(api, repo, ref)) {
    if (check.app.id !== 15368 || check.name !== checkName || check.head_sha !== ref) continue;
    const text = check.output.summary;
    const grant = JSON.parse(text);
    if (grant.key !== key) continue;
    if (check.conclusion !== 'success' || grant.repository !== repository || grant.version !== policy ||
        !['writer', 'external'].includes(grant.route) ||
        grant.head !== ref || !Number.isSafeInteger(grant.run) || check.external_id !== String(grant.run))
      throw Error('Wrong grant identity');
    matches.push({ id: check.id, grant, text });
  }
  return matches.sort((a, b) => b.id - a.id);
}

async function issuingRun(api, repo, grant) {
  const { data: run } = await api.actions.getWorkflowRun({ ...repo, run_id: grant.run });
  const actor = grant.predecessor ? (grant.updater?.id ?? mergify) : grant.user;
  if (run.id !== grant.run || run.path !== workflow || run.run_attempt !== 1 ||
      run.event !== grant.event || run.repository.id !== grant.repository ||
      !['issue_comment', 'pull_request_target'].includes(run.event) ||
      run.actor.id !== actor ||
      (grant.route === 'writer' && run.event !== 'pull_request_target') ||
      (run.event !== 'pull_request_target' && run.head_branch !== 'main'))
    throw Error('Untrusted grant origin');
  return run;
}

function pending(run) {
  return ['queued', 'in_progress', 'waiting', 'pending', 'requested'].includes(run.status);
}

function failed(run) {
  return run.status === 'completed' && ['failure', 'cancelled', 'timed_out'].includes(run.conclusion);
}

async function receiptEvidence(api, repo, run) {
  const { data } = await api.actions.listJobsForWorkflowRun({ ...repo, run_id: run.id });
  const job = data.jobs.find(job => job.name === 'Admission receipt');
  const step = job?.steps?.find(step => step.name.startsWith('Confirm '));
  return { job, step };
}

// The receipt binds the exact check contents to a successful controller run.
async function committedGrant(api, repo, { id, grant, text }, wait) {
  const proof = 'Confirm ' + receipt(text);
  for (let attempt = 0; ; attempt++) {
    const run = await issuingRun(api, repo, grant);
    if (pending(run)) return null;
    if (run.status !== 'completed' || run.conclusion !== 'success') throw Error('Untrusted grant origin');
    const { job, step } = await receiptEvidence(api, repo, run);
    if (job?.conclusion === 'success' && step?.name === proof && step.conclusion === 'success') return grant;

    // GitHub can report run success before the jobs endpoint shows its last step.
    // Retry incomplete results only, never a different digest or a failed step.
    if (!wait || attempt >= 2 || (job?.conclusion && job.conclusion !== 'success') ||
        (step && step.name !== proof) || (step?.conclusion && step.conclusion !== 'success')) break;
    await wait(3000);
    const [current] = await records(api, repo, grant.head, grant.key, grant.repository);
    if (current?.id !== id || current.text !== text) break;
  }
  throw Error('Missing controller receipt. Authorize the current SHA again.');
}

function requestTitle(number) {
  return 'CI triggered for PR #' + number;
}

async function requestController(api, repo, pr, head, check) {
  const id = Number(check.external_id);
  if (check.app.id !== 15368 || check.name !== requestName || check.head_sha !== head ||
      !Number.isSafeInteger(id) || id <= 0) throw Error('Unknown CI request');
  const { data: run } = await api.actions.getWorkflowRun({ ...repo, run_id: id });
  if (run.id !== id || run.path !== workflow || run.repository.id !== pr.base.repo.id ||
      run.event !== 'issue_comment' || run.head_branch !== 'main') throw Error('Unknown CI request controller');
  return run;
}

// Delivery can finish before the comment controller writes its receipt.
// A matching request only justifies waiting. It cannot authorize a merge.
async function publishingApproval(api, repo, pr, before, prior) {
  let latest;
  for await (const check of checkHistory(api, repo, before, requestName)) {
    if (check.conclusion === 'success' && check.output?.title === requestTitle(pr.number) &&
        (!latest || check.id > latest.id)) latest = check;
  }
  if (!latest || Number(latest.external_id) === prior?.run) return;
  const run = await requestController(api, repo, pr, before, latest);
  if (run.run_attempt !== 1) return;
  if (run.status === 'in_progress' || (run.status === 'completed' && run.conclusion === 'success')) return run.id;
}

async function syncSource(api, repo, pr, before, key, now, { update, isWriter }) {
  const [record] = await records(api, repo, before, key, pr.base.repo.id);
  const prior = record?.grant;
  // Only Mergify can inherit a helper's approval. Missing writer evidence
  // can still arrive out of order or be recovered from a legacy submission.
  if (prior?.route === 'writer') return { record, possible: true };
  if (update && (prior || await needsHelperApproval(api, repo, pr, before))) return { possible: false };
  if (!prior) {
    isWriter ??= update || await writerSource(api, repo, pr);
    if (isWriter) return { possible: true, missingWriter: true };
    if (await verifiedBotCommit(api, repo, before)) return { possible: true };
  }
  // A fresh command can replace a failed or revoked approval before it expires.
  const publisher = await publishingApproval(api, repo, pr, before, prior);
  if (publisher) return { publisher, possible: true };
  return { record, possible: !!prior && prior.depth < maxUpdates && !needsRenewal(prior, now()) };
}

// Before activation, only the main opened/synchronize controller identifies
// the submitter. A successful ALL CI alone could also be a reopen or ready event.
async function writerSubmission(api, repo, pr, head, firstMerge) {
  const matching = async (ref, file, title) => {
    let match;
    for await (const run of workflowHistory(api, repo, pr, file, ref)) {
      if (!title(run.display_title)) continue;
      if (match) return;
      match = run;
    }
    return match?.status === 'completed' && match.run_attempt === 1 ? match : undefined;
  };
  const admission = ref => matching(ref, admissionWorkflow, title => title === 'CI admission PR ' + pr.number);
  const suite = ref => matching(ref, nativeWorkflow, title => title?.startsWith('PR ' + pr.number + ' '));
  const original = await admission(head);
  if (original?.conclusion !== 'skipped' || original.actor?.type !== 'User' || !ownsSource(pr, original.actor.id)) return;
  const native = await suite(head);
  if (native?.actor?.type !== 'User' || native.actor.id !== original.actor.id) return;
  if (native.conclusion === 'success') return original;

  // Legacy CI could cancel the owner's run as soon as Mergify synced main.
  // Only the first signed hop can corroborate that cancelled submission.
  if (native.conclusion !== 'cancelled' || !firstMerge) return;
  const sync = await admission(firstMerge.head);
  if (sync?.conclusion !== 'skipped' || !isMergify(sync.actor)) return;
  const next = await suite(firstMerge.head);
  if (next?.conclusion === 'success' && isMergify(next.actor)) return original;
}

async function writerRecord(api, repo, head, key, repository, observed) {
  const [record, duplicate] = await records(api, repo, head, key, repository);
  if (duplicate || (observed && (record?.id !== observed.id || record?.text !== observed.text)))
    throw Error('Writer history changed during recovery');
  return record;
}

// Keep observed receipts on signed hops for confirmation after the Git proof.
// A receipt on the original submission rules out pre-activation recovery.
async function recoverWriter(api, repo, pr, before, key) {
  const merges = [];
  let head = before;
  while (merges.length < maxUpdates) {
    const { data } = await api.repos.getCommit({ ...repo, ref: head, per_page: 1 });
    if (data.sha !== head) return;
    const observed = head === before ? undefined : await writerRecord(api, repo, head, key, pr.base.repo.id);
    if (data.author?.id !== mergify) {
      if (observed) return;
      const run = await writerSubmission(api, repo, pr, head, merges[0]);
      if (!run) return;
      return { route: 'writer', approver: run.actor.login, user: run.actor.id,
        run: run.id, original: head, head, depth: merges.length, merges };
    }
    if (!signedByMergify(data, head) || data.parents?.length !== 2 ||
        !data.parents.every(parent => sha.test(parent.sha))) return;
    merges.unshift({ head, base: data.parents[1].sha, observed });
    head = data.parents[0].sha;
  }
}

async function predecessor(api, repo, pr, before, { key, updater }, wait, now) {
  const deadline = now() + 120000;
  const readSource = () => syncSource(api, repo, pr, before, key, now, { update: Boolean(updater) });
  let source = await readSource();
  if (source.missingWriter) {
    const recovered = await recoverWriter(api, repo, pr, before, key);
    if (recovered && now() <= deadline) return recovered;
  }
  // An expired receipt can still prove who submitted a helper update.
  for (let poll = 0; source.record || source.possible; poll++) {
    const { record } = source;
    if (record && (!source.publisher || record.grant.run === source.publisher)) {
      const grant = await committedGrant(api, repo, record, wait);
      if (grant && now() <= deadline) return grant;
    }
    if (poll >= 12 || now() + 10000 > deadline) break;
    await wait(10000);
    if (updater) source = await readSource();
    else [source.record] = await records(api, repo, before, key, pr.base.repo.id);
  }
  if (updater && !source.possible) return;
  if (source.possible && await writerSource(api, repo, pr))
    throw Error('No prior grant. Ask the writer to push a new commit from their own branch.');
  throw Error('No prior grant. Review the current SHA and use /ok-to-test.');
}

// A previous controller can publish while the Git proof is running. Only
// confirmed receipts on the exact verified chain can replace the skipped run.
async function reconcileWriter(api, repo, prior, grant, wait, now) {
  const lookup = (head, observed) => writerRecord(api, repo, head, grant.key, grant.repository, observed);
  if (await lookup(prior.head)) throw Error('Writer history changed during recovery');
  let before = prior.head;
  let run = prior.run;
  const deadline = now() + 120000;
  let polls = 0;
  for (const [index, merge] of prior.merges.entries()) {
    const record = await lookup(merge.head, merge.observed);
    if (record) {
      const g = record.grant;
      if (g.route !== 'writer' || g.user !== prior.user || g.original !== prior.original ||
          g.method !== 'merge' || g.before !== before || g.base !== merge.base || g.depth !== index + 1)
        throw Error('Conflicting writer history');
      while (!await committedGrant(api, repo, record, wait)) {
        if (++polls > 12 || now() + 10000 > deadline) throw Error('Unconfirmed writer receipt');
        await wait(10000);
        await lookup(merge.head, record);
      }
      run = g.run;
    }
    before = merge.head;
  }
  return run;
}

// A failed publisher cannot authorize inheritance. A new delivery may
// retry the same reviewed commit only after a confirmed terminal failure.
async function checkDelivery(api, repo, grant, history) {
  const match = history.find(({ grant: prior }) => prior.run === grant.run ||
    (grant.comment && prior.comment === grant.comment) ||
    (grant.predecessor && prior.predecessor === grant.predecessor));
  if (!match) return;
  const prior = match.grant;
  if (prior.run !== grant.run && prior.event === grant.event && prior.user === grant.user &&
      prior.original === grant.original && prior.issued === grant.issued && prior.comment === grant.comment &&
      prior.predecessor === grant.predecessor) {
    if (failed(await issuingRun(api, repo, prior))) return;
  }
  throw Error('Duplicate delivery');
}

async function verifyEvidence({ github, repo, pr, grant }) {
  const api = github.rest;
  if (!await writer(api, repo, grant.approver, grant.user))
    throw Error('Approver requires current write access');
  if (grant.route === 'writer') {
    if (!ownsSource(pr, grant.user)) throw Error('Submission owner changed');
    if (grant.updater && !await writer(api, repo, grant.updater.login, grant.updater.id))
      throw Error('Updater requires current write access');
    return;
  }
  if (pr.draft || pr.head.repo.id === pr.base.repo.id) throw Error('Expected a non-draft external fork');
  await verifyCommand(github, grant, pr.number);
  await verifyLifecycle(github, repo, pr.number, grant.issued);
}

// A cancelled controller can leave a check pending. Only close it after
// confirming its original workflow has stopped, then let Mergify clear the label.
async function checkIdle(api, repo, pr) {
  for await (const check of checkHistory(api, repo, pr.head.sha, requestName)) {
    if (check.status === 'completed') continue;
    const run = await requestController(api, repo, pr, pr.head.sha, check);
    if (run.status !== 'completed') throw Error('Wait for the previous CI request to finish');
    await api.checks.update({ ...repo, check_run_id: check.id, status: 'completed', conclusion: 'cancelled' });
    throw Error('Cleared a stopped CI request. Wait for label removal and post a fresh approval.');
  }
  if (pr.labels?.some(label => label.name === 'ci:run-approved'))
    throw Error('Wait for the previous CI request label to clear');
}

// Prefer the owner's submission if this SHA appears in multiple events.
function forkSubmission(pr, runs) {
  const humans = runs.filter(run => run.actor?.type === 'User' &&
    ['opened', 'synchronize'].includes(run.action));
  return humans.find(run => run.actor.id === pr.user.id) ||
    humans.find(run => run.action === 'synchronize' && Number.isSafeInteger(run.actor.id) && run.actor.id > 0);
}

// An earlier update may still be publishing. A missing job can be API lag,
// while an explicitly skipped receipt means the new SHA needs approval.
async function needsHelperApproval(api, repo, pr, head) {
  const submission = forkSubmission(pr, await prRuns(api, repo, pr, nativeWorkflow, head));
  if (!submission || submission.actor.id === pr.user.id) return false;

  for await (const run of workflowHistory(api, repo, pr, admissionWorkflow, head)) {
    if (run.display_title !== 'CI admission PR ' + pr.number ||
        run.actor?.id !== submission.actor.id || run.run_attempt !== 1) continue;
    if (run.status !== 'completed') return false;
    if (run.conclusion !== 'success') return run.conclusion === 'skipped' || failed(run);
    const { job, step } = await receiptEvidence(api, repo, run);
    return job?.conclusion === 'skipped' || step?.conclusion === 'skipped';
  }

  // With no controller visible, only a signed writer merge could be pending.
  const { data } = await api.repos.getCommit({ ...repo, ref: head, per_page: 1 });
  return data.parents?.length !== 2 || !signedMerge(data, head, submission.actor) ||
    !await writer(api, repo, submission.actor.login, submission.actor.id);
}

async function checkWriterFork(api, repo, pr, record, runs, wait) {
  if (!await writerSource(api, repo, pr)) return;
  const submission = forkSubmission(pr, runs);
  if (record?.grant.route === 'writer' || submission?.actor.id === pr.user.id)
    throw Error('The writer submitted this revision. Use its automatic CI run.');
  if (submission) return;
  // A clean Mergify update of a reviewed helper push can be approved
  // again after expiry. Its old receipt proves the route only.
  if (record?.grant.route === 'external' && await committedGrant(api, repo, record, wait)) return;
  throw Error('Expected an external fork or a verified helper push. The writer can submit a new commit.');
}

async function* workflowHistory(api, repo, pr, file, head) {
  const runs = history('workflow_runs', page => api.actions.listWorkflowRuns({ ...repo,
    workflow_id: file, event: 'pull_request_target', head_sha: head, ...page }));
  for await (const run of runs) {
    if (run.path === '.github/workflows/' + file && run.event === 'pull_request_target' &&
        run.repository.id === pr.base.repo.id && run.head_repository?.id === pr.head.repo.id &&
        run.head_branch === pr.head.ref && run.head_sha === head) yield run;
  }
}

async function prRuns(api, repo, pr, workflow, head) {
  const runs = [];
  for await (const run of workflowHistory(api, repo, pr, workflow, head)) {
    const event = mainEvent(run);
    if (event?.number === pr.number) runs.push({ ...run, action: event.action });
  }
  return runs;
}

// A direct approval needs a new PR event even if the contributor's original
// run never started. Mergify watches this non-required check. Its label is
// only a wake-up. The receipt binds one exact approval run.
async function requestRun(api, repo, pr, grant, record, wait, now) {
  await checkIdle(api, repo, pr);
  const readRuns = workflow => prRuns(api, repo, pr, workflow, grant.head);
  const native = await readRuns(nativeWorkflow);
  await checkWriterFork(api, repo, pr, record, native, wait);
  const previous = await readRuns(approvalWorkflow);
  const prior = record?.grant;
  // A waiting sync has no tests to displace. A failed controller may
  // have written a check before it stopped, without completing its receipt.
  const active = run => run.status !== 'completed' && isMergify(run.actor);
  const sync = prior?.before && prior.historyOnly === false &&
    native.some(run => active(run) && run.action === 'synchronize');
  if (previous.some(active) || (sync && !failed(await issuingRun(api, repo, prior))))
    throw Error('Wait for the previous CI request to finish');
  const seen = new Set(previous.map(run => run.id));
  const { data: check } = await api.checks.create({ ...repo, name: requestName,
    head_sha: grant.head, external_id: String(grant.run), status: 'in_progress',
    started_at: new Date(Math.floor(now() / 1000) * 1000).toISOString() });
  const deadline = now() + 120000;
  let selected;
  try {
    for (let i = 0; i < 12; i++) {
      await wait(10000);
      const fresh = (await readRuns(approvalWorkflow)).filter(run => isMergify(run.actor) && !seen.has(run.id));
      if (now() > deadline) break;
      if (!fresh.length) continue;
      const [run] = fresh;
      if (fresh.length !== 1 || !Number.isSafeInteger(run.id) || run.run_attempt !== 1 ||
          run.status === 'completed' || !(Date.parse(run.created_at) >= Date.parse(check.started_at)))
        throw Error('Expected one new Mergify approval run');
      selected = run.id;
      return selected;
    }
    throw Error('Mergify did not trigger CI. Check the integration and post a new approval.');
  } finally {
    await api.checks.update({ ...repo, check_run_id: check.id, status: 'completed',
      conclusion: selected ? 'success' : 'failure', output: selected ?
        { title: requestTitle(pr.number), summary: 'Run ' + selected + ' must verify admission before testing.' } :
        { title: 'CI request failed', summary: 'Check Mergify delivery and retry with a fresh approval.' } });
  }
}

async function livePull(api, repo, repository, number) {
  const { data: pr } = await api.pulls.get({ ...repo, pull_number: number });
  if (pr.number !== number || pr.base.repo.id !== repository.id)
    throw Error('Wrong PR or repository');
  return pr;
}

// Only diagnose a timeout. A matching workflow can never replace a receipt.
async function syncAdmission(api, repo, pr, sender) {
  let match;
  for await (const run of workflowHistory(api, repo, pr, admissionWorkflow, pr.head.sha)) {
    if (run.display_title !== 'CI admission PR ' + pr.number || run.actor?.id !== sender.id) continue;
    if (match) throw Error('Multiple admission runs for this revision. Inspect External CI admission.');
    match = run;
  }
  return match?.run_attempt === 1 ? match : undefined;
}

// The caller uses the same decision before shared jobs and at CI Required.
// An empty decision never selects a test job or publishes a required result.
async function admit({ github, context, env = process.env, wait = sleep, now = Date.now, onPending }) {
  const { payload, repo, eventName } = context;
  const { pull_request: pr, repository, action, sender } = payload;
  const api = github.rest;
  deployment(repository, env);
  if (eventName !== 'pull_request_target' || pr.base.repo.id !== repository.id)
    throw Error('Expected a trusted PR event');
  const expected = mainRevision(pr);
  let verifiedBase = expected.base;
  const current = async () => {
    const live = await livePull(api, repo, repository, pr.number);
    const latest = mainRevision(live);
    if (expected.key !== latest.key || expected.head !== latest.head)
      throw Error('PR changed during routing');
    verifiedBase = await verifyBase(api, repo, verifiedBase, latest.base);
    return live;
  };
  const live = await current();
  const bot = isMergify(sender) && env.GITHUB_ACTOR_ID === String(mergify);
  const wake = bot && action === 'labeled' && payload.label?.name === 'ci:run-approved';
  if (await submittedByWriter(api, repo, payload, live, env)) {
    await current();
    return 'writer:' + expected.head;
  }
  const update = await writerUpdate(api, repo, payload, live, env);
  const sync = (bot && botSync(payload)) || update;
  if (!wake && !sync && !['reopened', 'ready_for_review'].includes(action)) return '';
  const isWriter = update || await writerSource(api, repo, live);
  if (!wake && !sync && !isWriter) return '';
  if (wake && live.head.repo.id === live.base.repo.id) return '';
  if (!isWriter && live.draft) return '';

  // A sync, reopen or label can overtake its admission workflow. Never
  // wait for a test runner. Failed, unrelated or superseded receipts stop.
  let checkSource = update || (sync && !isWriter);
  const deadline = now() + 240000;
  let finalRead;
  for (let poll = 0; ; poll++) {
    const [record] = await records(api, repo, expected.head, expected.key, repository.id);
    if (finalRead && record?.grant.run !== finalRead.run) break;
    if (finalRead?.record && (record.id !== finalRead.record.id || record.text !== finalRead.record.text))
      throw Error('Admission receipt changed during verification');
    if (record) {
      const { grant } = record;
      // A reviewed helper push and its verified merges remain external
      // even when the PR author owns the fork and has write access.
      const external = grant.route === 'external';
      if (update && (external || grant.updater?.id !== sender.id)) return '';
      if (external && !sync && !wake) return '';
      if (!external && (!isWriter || wake)) return '';
      if (wake && grant.entry !== context.runId) {
        // A fresh command on the same head may still be issuing its receipt.
        if (grant.entry > context.runId) return '';
      } else {
        if (grant.historyOnly !== false) return '';
        if (sync && grant.before !== payload.before) return '';
        if (wake && (grant.event !== 'issue_comment' || grant.depth !== 0)) return '';
        if (await committedGrant(api, repo, record, finalRead ? undefined : wait)) {
          await verifyBase(api, repo, grant.base, expected.base);
          await verifyEvidence({ github, repo, pr: live, grant });
          const latest = await current();
          if (external) {
            if (latest.draft) throw Error('PR became a draft');
            if (needsRenewal(grant, now())) throw Error(renewMessage);
          }
          return grant.route + ':' + expected.head;
        }
      }
    } else if (checkSource) {
      const source = await syncSource(api, repo, live, payload.before, expected.key, now, { update, isWriter });
      if (!source.possible) return '';
      const run = source.record && await issuingRun(api, repo, source.record.grant);
      if (run && failed(run)) return '';
      checkSource = update && run?.status !== 'completed';
    }
    if (finalRead) break;
    if (poll < 24 && now() + 10000 <= deadline) {
      await wait(10000);
      await current();
      continue;
    }

    if (!sync) break;
    const run = await syncAdmission(api, repo, live, sender);
    if (!run || (record && record.grant.run !== run.id)) break;
    const url = 'https://github.com/' + repository.full_name + '/actions/runs/' + run.id;
    if (pending(run) && !run.conclusion) {
      onPending?.('CI admission is still ' + run.status.replace('_', ' ') + '. See ' + url +
        ' for progress. Once the receipt succeeds, select Re-run all jobs on this MatrixOne ALL CI run.');
      return '';
    }
    if (failed(run)) throw Error('CI admission ended with ' + run.conclusion + '. Inspect ' + url);
    if (run.status !== 'completed' || run.conclusion !== 'success') break;
    // Admission may have finished since the last read. Recheck the same
    // run once through the normal verification path without sleeping.
    finalRead = { run: run.id, record };
  }
  throw Error(isWriter ? 'Missing writer submission receipt. Check External CI admission for this commit.' :
    'No matching approval. Review the current head and post /ok-to-test with its full SHA.');
}

// Only the protected label caller publishes a check explicitly. Native
// submissions keep the original CI Required job in MatrixOne ALL CI.
async function publish({ github, context, core, env = process.env, wait = sleep, now = Date.now }) {
  const { repo, payload, runId } = context;
  const { repository, pull_request: pr } = payload;
  const attempt = env.GITHUB_RUN_ATTEMPT;
  const caller = repository.full_name + '/.github/workflows/' + approvalWorkflow + '@refs/heads/main';
  if (context.eventName !== 'pull_request_target' || env.GITHUB_WORKFLOW_REF !== caller ||
      payload.action !== 'labeled' || payload.label?.name !== 'ci:run-approved' || !isMergify(payload.sender) ||
      env.GITHUB_ACTOR_ID !== String(mergify) || !Number.isSafeInteger(runId) || runId < 1 ||
      !/^[1-9]\d*$/.test(attempt)) throw Error('Invalid approval publisher');
  deployment(repository, env);
  const head = pr.head.sha;
  const external = 'approved-pr-ci/' + runId + '/' + attempt;
  const verify = async () => {
    if (await admit({ github, context, env, wait, now }) !== 'external:' + head)
      throw Error('Approval does not belong to this run');
  };
  const { checks } = github.rest;
  if (env.PHASE === 'start') {
    await verify();
    const { data } = await checks.create({ ...repo, name: 'CI Required', head_sha: head,
      external_id: external, status: 'in_progress',
      details_url: 'https://github.com/' + repository.full_name + '/actions/runs/' + runId + '/attempts/' + attempt });
    if (!Number.isSafeInteger(data.id) || data.id < 1) throw Error('Missing required check ID');
    core.setOutput('check_id', String(data.id));
    return;
  }

  const id = Number(env.CHECK_ID);
  if (env.PHASE !== 'finish' || !Number.isSafeInteger(id) || id < 1) throw Error('Invalid required check ID');
  if (env.CHECK_ATTEMPT !== attempt)
    throw Error('Select Re-run all jobs to recheck approval for this external commit.');
  const target = { ...repo, check_run_id: id };
  const { data: check } = await checks.get(target);
  if (check.id !== id || check.app?.id !== 15368 || check.name !== 'CI Required' ||
      check.external_id !== external || check.head_sha !== head || check.status !== 'in_progress')
    throw Error('Required check does not belong to this attempt');

  // A stale retry must never complete an earlier attempt's check. Once
  // ownership is proven, failed tests and revoked grants close it as failed.
  if (env.CALL_RESULT === 'cancelled') {
    await checks.update({ ...target, status: 'completed', conclusion: 'cancelled' });
    return;
  }
  let conclusion = 'failure';
  try {
    // The call includes optional jobs such as size labels. Only the shared
    // gate can attest this attempt, and only a completed call may publish it.
    if (env.VERIFIED_ATTEMPT !== attempt || !['success', 'failure'].includes(env.CALL_RESULT))
      throw Error('The approved revision did not pass CI on this attempt');
    await verify();
    conclusion = 'success';
  } finally {
    await checks.update({ ...target, status: 'completed', conclusion });
  }
}

async function controller({ github, context, core, env = process.env, now = Date.now, proof = proveSync,
  wait = sleep }) {
  const { payload, eventName, repo } = context;
  const api = github.rest;
  const repository = payload.repository;
  deployment(repository, env);
  if (!Number.isSafeInteger(context.runId) || env.GITHUB_RUN_ATTEMPT !== '1' ||
      String(payload.sender.id) !== env.GITHUB_ACTOR_ID)
    throw Error('Expected the original actor and first attempt');
  const req = request(eventName, payload);
  const current = () => livePull(api, repo, repository, req.number);
  const live = await current();
  const initial = mainRevision(live);
  const rev = eventName === 'pull_request_target' ? mainRevision(payload.pull_request) : initial;
  if (rev.key !== initial.key || rev.head !== req.head) throw Error('PR changed since authorization');
  const grant = { ...rev, version: policy, repository: repository.id, run: context.runId, event: eventName };
  if (req.submission && !await submittedByWriter(api, repo, payload, live, env)) {
    if (!await writerUpdate(api, repo, payload, live, env)) {
      core.notice('External PR. A writer can authorize the reviewed SHA in a PR comment.');
      return;
    }
    req.before = payload.before;
    grant.updater = { id: payload.sender.id, login: payload.sender.login };
  }

  // A verified merge of a helper's push may outlive its approval. Keep
  // its source proof so the writer can review this SHA, never its CI rights.
  const checkWindow = async pr => {
    if (!needsRenewal(grant, now())) return;
    if (!req.before || !await writerSource(api, repo, pr)) throw Error(renewMessage);
    grant.historyOnly = true;
  };

  const history = await records(api, repo, rev.head, rev.key, repository.id);
  const latestGrant = history[0]?.grant;
  if (req.before) {
    if (latestGrant?.event === 'issue_comment') {
      core.notice('A direct approval already selected the run for this head.');
      return;
    }
    const prior = await predecessor(api, repo, live, req.before, grant, wait, now);
    if (!prior) {
      core.notice('Review the updated SHA and post a new /ok-to-test command.');
      return;
    }
    if (!Number.isSafeInteger(prior.depth) || prior.depth < 0)
      throw Error('Invalid sync depth');
    Object.assign(grant, { route: prior.route, before: req.before, approver: prior.approver,
      user: prior.user, comment: prior.comment, original: prior.original, issued: prior.issued,
      depth: prior.depth + 1, predecessor: prior.run });
    await checkWindow(live);
    await verifyEvidence({ github, repo, pr: live, grant });
    if (!grant.updater && !await verifiedBotCommit(api, repo, rev.head))
      throw Error('Expected a GitHub-verified Mergify commit');
    if (prior.merges && (history.length || (prior.merges.at(-1)?.head ?? prior.head) !== req.before))
      throw Error('Conflicting writer history');
    grant.method = proof('https://github.com/' + repository.full_name + '.git', prior, rev);
    if (grant.method !== 'merge') throw Error('Expected a verified merge');
    if (prior.merges) grant.predecessor = await reconcileWriter(api, repo, prior, grant, wait, now);
  } else if (req.submission) {
    Object.assign(grant, { route: 'writer', approver: payload.sender.login,
      user: payload.sender.id, original: rev.head, depth: 0 });
  } else {
    const actor = payload.sender;
    if (actor.type !== 'User') throw Error('Human approval required');
    Object.assign(grant, { route: 'external', approver: actor.login, user: actor.id, comment: req.comment,
      original: rev.head, issued: req.issued, depth: 0 });
  }

  await checkDelivery(api, repo, grant, history);
  await verifyEvidence({ github, repo, pr: live, grant });
  if (req.comment) {
    await checkWindow(live);
    grant.entry = await requestRun(api, repo, live, grant, history[0], wait, now);
    await verifyEvidence({ github, repo, pr: live, grant });
  }
  const latest = await current();
  const end = mainRevision(latest);
  const superseded = rev.head !== initial.head || rev.head !== end.head;
  if (end.key !== rev.key || (superseded && eventName !== 'pull_request_target'))
    throw Error('PR changed during authorization');
  await verifyBase(api, repo, rev.base, initial.base);
  await verifyBase(api, repo, initial.base, end.base);
  if (grant.route === 'external') {
    if (latest.draft) throw Error('Cannot authorize a draft');
    await checkWindow(latest);
    if (grant.historyOnly && !superseded)
      core.notice('Verified helper merge. Review the current SHA and use /ok-to-test.');
  }
  grant.historyOnly ||= superseded;
  const text = JSON.stringify(grant);
  await api.checks.create({ ...repo, name: checkName, head_sha: rev.head, external_id: String(grant.run),
    status: 'completed', conclusion: 'success', output: {
      title: grant.historyOnly ? 'Verified source only · no CI authorization' : 'Admission recorded · test results are separate',
      summary: text,
    } });
  core.setOutput('receipt', receipt(text));
}

module.exports = { controller, admit, publish };
