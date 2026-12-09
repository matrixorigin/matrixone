"""Verify all nine isolated startup steps actually overlapped."""
import datetime
import json
import os
import time
import urllib.request

url = 'https://api.github.com/repos/matrixorigin/matrixone/actions/runs/' + os.environ['GITHUB_RUN_ID'] + '/jobs?per_page=100'
token = os.environ.pop('ACTIONS_TOKEN')


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


opener = urllib.request.build_opener(NoRedirect())
deadline = time.monotonic() + 60
while True:
    request = urllib.request.Request(url, headers={'Authorization': 'Bearer ' + token,
                                                  'Accept': 'application/vnd.github+json'})
    with opener.open(request, timeout=15) as response:
        jobs = json.load(response)['jobs']
    selected = [job for job in jobs if job['name'].startswith('Startup pr-')]
    steps = [[step for step in job.get('steps', []) if step['name'] == 'Hold isolated runner without UT']
             for job in selected]
    if len(selected) == 9 and all(len(item) == 1 and item[0].get('started_at') and item[0].get('completed_at')
                                  for item in steps):
        break
    if time.monotonic() >= deadline:
        raise SystemExit('MULTI_PR_VERIFY missing complete step metadata')
    time.sleep(5)
if any(job['conclusion'] != 'success' or not job.get('runner_name') for job in selected):
    raise SystemExit('MULTI_PR_VERIFY one or more startup jobs failed')
if sum('-coverage' in j['name'] for j in selected) != 6 or sum('-race' in j['name'] for j in selected) != 3:
    raise SystemExit('MULTI_PR_VERIFY unexpected job mix')
starts = [datetime.datetime.fromisoformat(item[0]['started_at'].replace('Z', '+00:00')) for item in steps]
ends = [datetime.datetime.fromisoformat(item[0]['completed_at'].replace('Z', '+00:00')) for item in steps]
overlap = (min(ends) - max(starts)).total_seconds()
if overlap <= 0:
    raise SystemExit('MULTI_PR_VERIFY no common overlap')
print('MULTI_PR_VERIFY result=pass prs=3 coverage=6 race=3 overlap_seconds=' + str(int(overlap)), flush=True)
