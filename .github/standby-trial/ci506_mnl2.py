"""Use the pinned standby implementation for the MNL2-only PR 32922 trial."""
import importlib.util
import os
import subprocess
import sys
from pathlib import Path

REPO = "matrixorigin/matrixone"
REF = "weilu-runner-test"
ENTRY = ".github/workflows/coverage-506-mnl2-pr32922.yaml"
WORKER = ".github/workflows/coverage-standby-worker.yaml"
SOURCE = "Ariznawlll/matrixone"
HEAD = "af575c76dbf4b84b2228d10b28306aaa72dad599"
PIN = "06c7f6267ea6e5cef0a87da0096ebebe600d2091"
TARGETS = {0: "cs-mnl2-nc-n0-pr-v1", 1: "cs-mnl2-nc-n1-pr-v1"}


def main():
    mode = sys.argv[1]
    event, workflow = ("workflow_dispatch", WORKER) if mode == "admit" else ("push", ENTRY)
    if (os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_EVENT_NAME"],
        os.environ["GITHUB_WORKFLOW_REF"], os.environ["GITHUB_RUN_ATTEMPT"]) != (
        REPO, event, f"{REPO}/{workflow}@refs/heads/{REF}", "1"
    ) or (event == "push" and os.environ["GITHUB_ACTOR"] != "Ariznawlll"):
        raise SystemExit("Not the protected PR 32922 trial")

    if subprocess.check_output(["git", "-C", ".standby", "rev-parse", "HEAD"], text=True).strip() != PIN:
        raise SystemExit("Standby checkout is not the pinned production CI revision")
    print(f"Using pinned production CI standby {PIN}", flush=True)
    path = Path(".standby/scripts/coverage_standby.py").resolve(strict=True)
    spec = importlib.util.spec_from_file_location("pinned_coverage_standby", path)
    code = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(code)
    code.WORKER_REF, code.ENTRY = REF, ENTRY

    def trial_parent_identity(ticket, run):
        code.check((ticket["pr"], ticket["source"], ticket["head"]) == (32922, SOURCE, HEAD),
                   "not the frozen MatrixOne PR head")
        if "scale_set" in ticket:
            code.check(ticket["scale_set"] == TARGETS.get(ticket["group"]),
                       "wrong scale set for this isolated MNL2 group")
        fields = {"id": ticket["parent"], "run_attempt": ticket["attempt"],
                  "repository.full_name": REPO, "head_repository.full_name": REPO,
                  "path": ENTRY, "event": "push", "head_branch": REF,
                  "head_sha": os.environ["GITHUB_SHA"], "actor.login": "Ariznawlll"}
        for field, expected in fields.items():
            value = run
            for key in field.split("."):
                value = value.get(key) if isinstance(value, dict) else None
            code.check(value == expected, f"trial parent identity mismatch: {field}")

    code.parent_identity = trial_parent_identity

    # The user explicitly selected MNL2 for this one trial. Use the real
    # selector's exact reservation/grant path without inventing a capacity
    # receipt or changing the production placement policy.
    def designated_target(ticket):
        code.check((ticket["pr"], ticket["source"], ticket["head"]) == (32922, SOURCE, HEAD)
                   and ticket["attempt"] == 1 and ticket["group"] in TARGETS,
                   "not the authorized MNL2 trial ticket")
        target = TARGETS[ticket["group"]]
        code.check(target in code.FIRST_CS_POOLS and not ticket.get("site"),
                   "target not eligible for the MNL2 trial")
        return target

    if mode == "choose":
        reserve = code.reserve

        def reserve_mnl2(ticket, pool, deadline):
            code.check(pool == "cs" and ticket.get("scale_set") == designated_target(ticket),
                       "MNL2-only trial: no shared or Shanghai fallback")
            return reserve(ticket, pool, deadline)

        code.choose_initial_scale_set = designated_target
        code.reserve = reserve_mnl2
    {"choose": code.choose, "admit": code.admit, "wait": code.wait, "revoke": code.revoke}[mode]()


if __name__ == "__main__":
    main()
