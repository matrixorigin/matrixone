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

const nativeWorkflow = 'entrypoint.yaml';
const approvalWorkflow = 'approved-pr-ci.yml';

// Fork runs can have an empty pull_requests array. Each protected workflow
// owns one title format. Callers also match the source, branch, PR and head.
function mainEvent(run) {
  if (run.event !== 'pull_request_target' || !/^[0-9a-f]{40}$/.test(run.head_sha)) return null;
  if (run.path === '.github/workflows/' + nativeWorkflow) {
    const event = /^PR #([1-9]\d*) (opened|synchronize|reopened|ready_for_review) · /.exec(run.display_title);
    return event && { number: Number(event[1]), action: event[2] };
  }
  if (run.path !== '.github/workflows/' + approvalWorkflow) return null;
  const label = /^CI label ([1-9]\d*) ([0-9a-f]{40})$/.exec(run.display_title);
  return label && label[2] === run.head_sha ? { number: Number(label[1]), action: 'labeled' } : null;
}

module.exports = { mainEvent, nativeWorkflow, approvalWorkflow };
