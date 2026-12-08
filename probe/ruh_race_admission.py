"""GET-only admission for a single RUH 7c14g Race trial. No raw cluster objects logged."""

import json
import os
import re
import tempfile
import time
from pathlib import Path

import sca_headroom as model

cap = model.cap
CPU = 7000
MEM = 14 * cap.GIB
MIN_WORK = 60 * cap.GIB
POOL_NAME = re.compile(r"cs-ruh-(?:nc-n[012]-v1|large-7c14g)\Z")
NODE_NAME = re.compile(r"mo-standard-([012])\Z")


def inspect(item, nodes, sets, coverage):
    meta, spec, status = item["metadata"], item["spec"], item.get("status", {})
    name = meta["name"]
    template = spec["template"]["spec"]
    host = template.get("nodeSelector", {}).get("kubernetes.io/hostname", "")
    runner = next((c for c in template["containers"] if c["name"] == "runner"), {})
    limits = runner.get("resources", {}).get("limits", {})
    work = next((v["emptyDir"] for v in template.get("volumes", [])
                 if v.get("name") in {"work", "_work"} and "emptyDir" in v), None)
    active = cap.runner_set(item, sets)
    desired = active.get("spec", {}).get("replicas", 0) if active else None
    maximum = spec.get("maxRunners")
    row = coverage.get(host, {})
    result = {"pool": name, "node": host if NODE_NAME.fullmatch(host) else None,
              "cpu_limit_m": int(cap.amount(limits.get("cpu", "0")) * 1000),
              "memory_limit_gib": float(cap.amount(limits.get("memory", "0")) / cap.GIB),
              "cpu_free_m": row.get("free_cpu_m_after_pending"),
              "memory_free_gib": row.get("free_mem_gib_after_pending"),
              "coverage_before": row.get("coverage_spare_before"),
              "coverage_after": row.get("coverage_spare_after_sca")}
    if (not NODE_NAME.fullmatch(host) or host not in nodes or template.get("nodeName", host) != host
            or cap.node_availability(nodes[host], template)[0] is not True or row.get("arch") != "amd64"):
        result["reason"] = "no_verified_amd64_node_pin"
    elif (name in cap.POOLS or cap.LABEL in spec.get("runnerScaleSetLabels", [])
          or spec.get("runnerScaleSetName") != name or meta.get("deletionTimestamp")
          or not meta.get("annotations", {}).get("runner-scale-set-id")
          or status.get("observedGeneration", meta.get("generation")) != meta.get("generation")
          or status.get("phase") != "Running" or not isinstance(desired, int)
          or not isinstance(maximum, int) or not 0 <= desired < maximum):
        result["reason"] = "pool_not_available_or_not_independent"
    elif (result["cpu_limit_m"] != CPU or cap.amount(limits.get("memory", "0")) != MEM
          or cap.pod_request(template, "cpu") > CPU or cap.pod_request(template, "memory") > MEM):
        result["reason"] = "wrong_resource_profile"
    elif (not isinstance(work, dict) or work.get("medium", "") != ""
          or (work.get("sizeLimit") and cap.amount(work["sizeLimit"]) < MIN_WORK)
          or any(template.get(k) for k in ("hostNetwork", "hostPID", "hostIPC"))
          or any("hostPath" in v for v in template.get("volumes", []))
          or any(c.get("securityContext", {}).get("privileged", False)
                 for c in template["containers"] + template.get("initContainers", []))):
        result["reason"] = "not_verified_disk_backed_isolated_workspace"
    elif row.get("sca_preserves_coverage") is not True:
        result["reason"] = "would_reduce_coverage_or_not_fit"
    else:
        result["reason"] = "eligible"
    return result


def main():
    result = {"site": "RUH", "state": "missing_configuration", "candidates": [],
              "selected": "", "minimum_coverage_cold_slots": 2}
    config = os.environ.pop("PROBE_CONFIG", "")
    if config:
        try:
            with tempfile.TemporaryDirectory(prefix="ruh-race-inventory-") as directory:
                get = cap.kube_reader({"kubeconfig": config, "directory": directory})
                items = [i for i in get(cap.ARS_PATH, {}) if POOL_NAME.fullmatch(i["metadata"]["name"])]
                nodes = {n["metadata"]["name"]: n for n in get(cap.NODES_PATH, {})}
                sets = get(cap.ERS_PATH, {})
            model.SCA_CPU, model.SCA_MEMORY, model.SCA_WORK = CPU, MEM, 0
            state, rows = model.collect("ruh", config)
            coverage = {r["node"]: r for r in rows if r.get("state") == "read"}
            baseline = sum(r["coverage_spare_before"] for r in coverage.values())
            candidates = [inspect(item, nodes, sets, coverage) for item in items]
            eligible = [c for c in candidates if c["reason"] == "eligible"]
            selected = max(eligible, key=lambda c: (c["cpu_free_m"], c["memory_free_gib"]), default=None)
            result.update(state=state, candidates=candidates, coverage_cold_slots=baseline,
                          selected=selected["pool"] if selected and state == "ok" and baseline >= 2 else "")
        except Exception as exc:
            result["state"] = f"read_failed:{type(exc).__name__}"
    print("RACE_CAPACITY_GATE " + json.dumps(result, separators=(",", ":")), flush=True)
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as out:
        print(f"pool={result['selected']}", file=out)
        print(f"captured_at={int(time.time())}", file=out)
    if result["state"] != "ok":
        raise SystemExit("RUH capacity could not be verified; no runner requested.")


if __name__ == "__main__":
    main()
