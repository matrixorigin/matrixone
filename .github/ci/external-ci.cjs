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

async function writer(api, repo, login, id) {
  const { data } = await api.repos.getCollaboratorPermissionLevel({ ...repo, username: login });
  return data.user?.id === id && ['admin', 'write', 'maintain'].includes(data.permission);
}

// Trust upstream branches and personal forks controlled by their PR author.
// Resolve permissions on every preflight and again at CI Required.
async function writerSource(api, repo, pr) {
  if (pr.head.repo.id === pr.base.repo.id) return true;
  const { user, head } = pr;
  return user.type === 'User' && head.repo.owner.type === 'User' && head.repo.owner.id === user.id &&
    await writer(api, repo, user.login, user.id);
}

async function writerEvent(api, repo, payload, live, env) {
  const { action, sender, before, after } = payload;
  if (!Number.isSafeInteger(sender.id) || sender.id < 1 || String(sender.id) !== env.GITHUB_ACTOR_ID) return false;
  if (action === 'synchronize') {
    if (after !== live.head.sha || !sha.test(before) || before === after) return false;
  } else if (!['opened', 'reopened', 'ready_for_review'].includes(action)) return false;
  if (!await writerSource(api, repo, live)) return false;
  if (isMergify(sender)) return action === 'synchronize';
  if (sender.type !== 'User') return false;
  // The personal fork owner was just verified above.
  if (live.head.repo.id !== live.base.repo.id && sender.id === live.user.id) return true;
  return writer(api, repo, sender.login, sender.id);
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
  const signature = data.commit?.verification;
  return data.sha === ref && data.author?.id === mergify && data.author.type === 'Bot' &&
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
  if (event === 'pull_request_target' && botSync(payload))
    return { number: payload.pull_request.number, head: payload.after, before: payload.before };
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
    if (grant.key !== key || grant.route === 'writer') continue;
    if (check.conclusion !== 'success' || grant.repository !== repository || grant.version !== policy ||
        grant.route !== 'external' ||
        grant.head !== ref || !Number.isSafeInteger(grant.run) || check.external_id !== String(grant.run))
      throw Error('Wrong grant identity');
    matches.push({ id: check.id, grant, text });
  }
  return matches.sort((a, b) => b.id - a.id);
}

async function issuingRun(api, repo, grant) {
  const { data: run } = await api.actions.getWorkflowRun({ ...repo, run_id: grant.run });
  const actor = grant.predecessor ? mergify : grant.user;
  if (run.id !== grant.run || run.path !== workflow || run.run_attempt !== 1 ||
      run.event !== grant.event || run.repository.id !== grant.repository ||
      !['issue_comment', 'pull_request_target'].includes(run.event) ||
      run.actor.id !== actor ||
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

async function syncSource(api, repo, pr, before, key, now) {
  const [record] = await records(api, repo, before, key, pr.base.repo.id);
  const prior = record?.grant;
  // An earlier Mergify update may still be publishing its receipt.
  if (!prior && await verifiedBotCommit(api, repo, before)) return { possible: true };
  const publisher = await publishingApproval(api, repo, pr, before, prior);
  if (publisher) return { publisher, possible: true };
  return { record, possible: !!prior && prior.depth < maxUpdates && !needsRenewal(prior, now()) };
}

async function predecessor(api, repo, pr, before, key, wait, now) {
  const deadline = now() + 120000;
  const source = await syncSource(api, repo, pr, before, key, now);
  let { record } = source;
  for (let poll = 0; record || source.possible; poll++) {
    if (record && (!source.publisher || record.grant.run === source.publisher)) {
      const grant = await committedGrant(api, repo, record, wait);
      if (grant && now() <= deadline) return grant;
    }
    if (poll >= 12 || now() + 10000 > deadline) break;
    await wait(10000);
    [record] = await records(api, repo, before, key, pr.base.repo.id);
  }
  throw Error('No prior grant. Review the current SHA and use /ok-to-test.');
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

// A helper without write access can still submit to a writer's fork.
// Only that submission needs a separate approval on a trusted branch.
async function checkWriterFork(api, repo, pr, runs) {
  if (!await writerSource(api, repo, pr)) return;
  // A maintainer can start native CI on the same helper commit without a new push.
  if (runs.some(run => run.status !== 'completed' && ['reopened', 'ready_for_review'].includes(run.action)))
    throw Error('Wait for automatic CI on this commit to finish.');
  const submissions = runs.filter(run => ['opened', 'synchronize'].includes(run.action));
  if (submissions.length !== 1 || submissions[0].action !== 'synchronize')
    throw Error('Expected an external fork or a verified helper push.');
  const { actor } = submissions[0];
  if (actor?.type !== 'User' || !Number.isSafeInteger(actor.id) || actor.id <= 0 ||
      actor.id === pr.user.id || await writer(api, repo, actor.login, actor.id))
    throw Error('Use automatic CI on the writer branch.');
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
  await checkWriterFork(api, repo, pr, native);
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
  if (await writerEvent(api, repo, payload, live, env)) {
    await current();
    return 'writer:' + expected.head;
  }
  const sync = bot && botSync(payload);
  if ((!wake && !sync) || live.head.repo.id === live.base.repo.id || live.draft) return '';

  // Only external approvals and their Mergify updates wait for confirmation.
  let checkSource = sync;
  const deadline = now() + 240000;
  let finalRead;
  for (let poll = 0; ; poll++) {
    const [record] = await records(api, repo, expected.head, expected.key, repository.id);
    if (finalRead && record?.grant.run !== finalRead.run) break;
    if (finalRead?.record && (record.id !== finalRead.record.id || record.text !== finalRead.record.text))
      throw Error('Admission receipt changed during verification');
    if (record) {
      const { grant } = record;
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
          if (latest.draft) throw Error('PR became a draft');
          if (needsRenewal(grant, now())) throw Error(renewMessage);
          return 'external:' + expected.head;
        }
      }
    } else if (checkSource) {
      const source = await syncSource(api, repo, live, payload.before, expected.key, now);
      if (!source.possible) return '';
      const run = source.record && await issuingRun(api, repo, source.record.grant);
      if (run && failed(run)) return '';
      checkSource = false;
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
  throw Error('No matching approval. Review the current head and post /ok-to-test with its full SHA.');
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
  // Mergify sends the same event for all forks. Writer CI runs independently.
  if (req.before && await writerSource(api, repo, live)) return;
  const grant = { ...rev, route: 'external', version: policy, repository: repository.id,
    run: context.runId, event: eventName };
  const history = await records(api, repo, rev.head, rev.key, repository.id);
  const latestGrant = history[0]?.grant;
  if (req.before) {
    if (latestGrant?.event === 'issue_comment') {
      core.notice('A direct approval already selected the run for this head.');
      return;
    }
    const prior = await predecessor(api, repo, live, req.before, grant.key, wait, now);
    if (!Number.isSafeInteger(prior.depth) || prior.depth < 0)
      throw Error('Invalid sync depth');
    Object.assign(grant, { before: req.before, approver: prior.approver,
      user: prior.user, comment: prior.comment, original: prior.original, issued: prior.issued,
      depth: prior.depth + 1, predecessor: prior.run });
    if (needsRenewal(grant, now())) throw Error(renewMessage);
    await verifyEvidence({ github, repo, pr: live, grant });
    if (!await verifiedBotCommit(api, repo, rev.head))
      throw Error('Expected a GitHub-verified Mergify commit');
    grant.method = proof('https://github.com/' + repository.full_name + '.git', prior, rev);
    if (grant.method !== 'merge') throw Error('Expected a verified merge');
  } else {
    const actor = payload.sender;
    if (actor.type !== 'User') throw Error('Human approval required');
    Object.assign(grant, { approver: actor.login, user: actor.id, comment: req.comment,
      original: rev.head, issued: req.issued, depth: 0 });
  }

  await checkDelivery(api, repo, grant, history);
  await verifyEvidence({ github, repo, pr: live, grant });
  if (req.comment) {
    if (needsRenewal(grant, now())) throw Error(renewMessage);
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
  if (latest.draft) throw Error('Cannot authorize a draft');
  if (needsRenewal(grant, now())) throw Error(renewMessage);
  grant.historyOnly = superseded;
  const text = JSON.stringify(grant);
  await api.checks.create({ ...repo, name: checkName, head_sha: rev.head, external_id: String(grant.run),
    status: 'completed', conclusion: 'success', output: {
      title: grant.historyOnly ? 'Verified source only · no CI authorization' : 'Admission recorded · test results are separate',
      summary: text,
    } });
  core.setOutput('receipt', receipt(text));
}

module.exports = { controller, admit, publish };
