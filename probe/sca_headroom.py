"""One-time GET-only capacity snapshot; never creates workloads or prints raw Kubernetes objects."""
import importlib.util
import json
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "capacity", Path(__file__).resolve().parents[1] / "capacity-reader/scripts/coverage_cs_capacity.py"
)
cap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cap)
cap.SNAPSHOT_SECONDS = 110
cap.KUBE_READ_SECONDS = 22
cap.KUBECONFIG_PARSE_SECONDS = 12

SCA_CPU = 4000
SCA_MEMORY = 8 * cap.GIB
SCA_WORK = 40 * cap.GIB
PENDING = {"fieldSelector": "spec.nodeName=,status.phase=Pending"}
ALLOWED = {cap.NODES_PATH, cap.PODS_PATH, cap.ARS_PATH, cap.ERS_PATH,
           cap.CLASSES_PATH, cap.DRIVES_PATH}


def report(site, **fields):
    print("SCA_HEADROOM " + json.dumps({"site": site.upper(), **fields}, separators=(",", ":")), flush=True)


def could_land(pod, node):
    spec = pod["spec"]
    labels = node["metadata"].get("labels", {})
    return all(labels.get(k) == v for k, v in spec.get("nodeSelector", {}).items()) and all(
        rule["effect"] not in ("NoSchedule", "NoExecute")
        or any(cap.tolerates(rule, t) for t in spec.get("tolerations", []))
        for rule in node["spec"].get("taints", [])
    )


def same_work_claims(pods):
    return sum(
        int(cap.amount(claim["resources"]["requests"]["storage"]))
        for pod in pods
        for volume in pod["spec"].get("volumes", [])
        if (claim := volume.get("ephemeral", {}).get("volumeClaimTemplate", {}).get("spec", {}))
        and claim.get("storageClassName") == cap.WORK_CLASS
    )


def drive_is_ready(drive, host):
    meta = drive["metadata"]
    return (
        meta.get("labels", {}).get("directpv.min.io/node") == host
        and drive["status"].get("status") == "Ready"
        and not meta.get("deletionTimestamp")
        and not drive.get("spec", {}).get("unschedulable")
    )


def simulate(ars, active, node, drives, bound, unbound, coverage_prefixes):
    pool = ars["metadata"]["name"]
    host = node["metadata"]["name"]
    template = ars["spec"]["template"]["spec"]
    if (template.get("nodeName", host) != host
            or template.get("nodeSelector", {}).get("kubernetes.io/hostname") != host):
        return {"pool": pool, "state": "unverified_node_binding"}
    original = cap.pool_offer(ars, node, drives, bound, active)
    if original is None or original[0].get("unverified"):
        return {"pool": pool, "state": "unverified_coverage_pool"}
    pending = original[0]["pending"]
    extras = []
    matched = {}
    for pod in unbound:
        if not could_land(pod, node):
            continue
        meta = pod["metadata"]
        prefix = next((p for p in coverage_prefixes if meta.get("namespace") == cap.ARC_NAMESPACE
                       and meta.get("labels", {}).get("actions-ephemeral-runner") == "True"
                       and meta["name"].startswith(p)), None)
        if prefix is not None:
            matched[prefix] = matched.get(prefix, 0) + 1
            if matched[prefix] <= coverage_prefixes[prefix]:
                continue  # These replicas are already charged to their pinned Coverage node.
        extras.append(pod)

    cov_cpu = cap.pod_request(template, "cpu")
    cov_mem = cap.pod_request(template, "memory")
    cov_work = int(next(cap.amount(v["ephemeral"]["volumeClaimTemplate"]["spec"]["resources"]["requests"]["storage"])
                        for v in template["volumes"] if v["name"] == "work"))
    alloc = node["status"]["allocatable"]
    free_cpu = int(cap.amount(alloc["cpu"]) * 1000) - sum(cap.pod_request(p["spec"], "cpu") for p in bound + extras)
    free_mem = int(cap.amount(alloc["memory"])) - sum(cap.pod_request(p["spec"], "memory") for p in bound + extras)
    free_pods = int(alloc["pods"]) - len(bound) - len(extras)
    # Charge possibly unallocated matching PVCs on every eligible drive, conservatively.
    extra_work = same_work_claims(extras + [p for p in bound if p["status"]["phase"] == "Pending"])
    ready_drives = [max(0, d["status"]["freeCapacity"] - extra_work)
                    for d in drives if drive_is_ready(d, host)]
    eligible, _ = cap.node_availability(node, template)
    coverage_bound = sum(
        p["metadata"].get("namespace") == cap.ARC_NAMESPACE
        and p["metadata"]["name"].startswith(active["metadata"]["name"] + "-runner-")
        and p["metadata"].get("labels", {}).get("actions-ephemeral-runner") == "True"
        and not p["metadata"].get("deletionTimestamp") for p in bound
    )
    cap_limit = ars["spec"].get("maxRunners")
    arc_remaining = max(0, cap_limit - coverage_bound) if cap_limit is not None else cap.MAX_BUCKET

    def slots(cpu, mem, pods, disks):
        if not eligible:
            return 0
        return max(0, min(cpu // cov_cpu, mem // cov_mem, pods, arc_remaining,
                          sum(disk // cov_work for disk in disks)))

    baseline = slots(free_cpu, free_mem, free_pods, ready_drives)
    remaining = None
    if eligible and free_cpu >= SCA_CPU and free_mem >= SCA_MEMORY and free_pods > 0:
        placements = (slots(free_cpu - SCA_CPU, free_mem - SCA_MEMORY, free_pods - 1,
                            ready_drives[:i] + [disk - SCA_WORK] + ready_drives[i + 1:])
                      for i, disk in enumerate(ready_drives) if disk >= SCA_WORK)
        best = max(placements, default=-1)
        if best >= pending:
            remaining = best - pending
    return {
        "pool": pool, "state": "read", "node": host,
        "arch": node["status"].get("nodeInfo", {}).get("architecture", "unknown"),
        "schedulable": eligible, "bound_pods": len(bound), "other_pending_reserved": len(extras),
        "coverage_pending": pending, "coverage_cpu_m": cov_cpu, "coverage_memory_gib": round(cov_mem / cap.GIB, 2),
        "coverage_work_gib": round(cov_work / cap.GIB, 2),
        "free_cpu_m_after_pending": max(0, free_cpu - pending * cov_cpu),
        "free_mem_gib_after_pending": round(max(0, free_mem - pending * cov_mem) / cap.GIB, 2),
        "free_pods_after_pending": max(0, free_pods - pending),
        "max_ready_drive_gib_before_arc_pending": round(max(ready_drives, default=0) / cap.GIB, 2),
        "coverage_spare_before": max(0, baseline - pending), "coverage_spare_after_sca": remaining,
        "sca_preserves_coverage": remaining is not None and remaining == max(0, baseline - pending),
    }


def collect(site, config):
    with tempfile.TemporaryDirectory(prefix="sca-capacity-") as directory:
        read = cap.kube_reader({"kubeconfig": config, "directory": directory})

        def get(path, query):
            if path not in ALLOWED:
                raise ValueError("unsupported inventory path")
            return read(path, query)  # pinned reader issues HTTPS GET only; no redirects

        with ThreadPoolExecutor(max_workers=8) as threads:
            fetch = threads.submit
            nodes = fetch(get, cap.NODES_PATH, {})
            drives = fetch(cap.eligible_work_drives, get)
            scales = fetch(get, cap.ARS_PATH, {})
            sets = fetch(get, cap.ERS_PATH, {})
            pending = fetch(get, cap.PODS_PATH, PENDING)
            expected = sorted(p for p in cap.POOLS if p.startswith(f"cs-{site}-"))
            by_node = {n["metadata"]["name"]: n for n in nodes.result()}
            coverage = {r["metadata"]["name"]: r for r in scales.result() if r["metadata"]["name"] in expected}
            pairs = {}
            rows = []
            for pool in expected:
                node = f"mo-standard-{pool.split('-')[3][1:]}"
                ars = coverage.get(pool)
                active = cap.active_coverage_set(ars, sets.result()) if ars else None
                if node not in by_node or active is None:
                    rows.append({"pool": pool, "state": "no_node_or_active_pool"})
                    continue
                read_pods = fetch(get, cap.PODS_PATH, {"fieldSelector":
                                  f"spec.nodeName={node},status.phase!=Succeeded,status.phase!=Failed"})
                pairs[pool] = (ars, active, by_node[node], read_pods)
            bounds = {}
            own_pending = {}
            for pool, (_, active, node, pods) in pairs.items():
                name = node["metadata"]["name"]
                prefix = active["metadata"]["name"] + "-runner-"
                bounds[pool] = [p for p in pods.result() if p["spec"].get("nodeName") == name
                                and p["status"]["phase"] not in ("Succeeded", "Failed")]
                count = sum(p["metadata"].get("namespace") == cap.ARC_NAMESPACE
                            and p["metadata"]["name"].startswith(prefix)
                            and p["metadata"].get("labels", {}).get("actions-ephemeral-runner") == "True"
                            and not p["metadata"].get("deletionTimestamp") for p in bounds[pool])
                own_pending[prefix] = max(0, active["spec"].get("replicas", 0) - count)
            unbound = [p for p in pending.result() if not p["spec"].get("nodeName") and p["status"]["phase"] == "Pending"]
            for pool, (ars, active, node, _) in pairs.items():
                rows.append(simulate(ars, active, node, drives.result(), bounds[pool], unbound, own_pending))
            if not pairs:
                return "pool_unavailable", rows
            return "ok" if len(pairs) == len(expected) and all(r["state"] == "read" for r in rows) else "partial", rows


def main():
    site = os.environ.get("PROBE_SITE", "").lower()
    config = os.environ.pop("PROBE_CONFIG", "")
    if site not in cap.SITES or not config:
        report(site if site in cap.SITES else "unknown", state="missing_or_invalid_configuration")
        return 1
    started = int(time.time())
    try:
        state, rows = collect(site, config)
    except Exception as error:
        # Never print exception text: connection diagnostics may include a kube endpoint.
        fields = {"error": type(error).__name__}
        if type(getattr(error, "code", None)) is int:
            fields["status"] = error.code
        report(site, state="inventory_failed", **fields)
        return 1
    report(site, state=state, started=started, captured_at=int(time.time()),
           sca={"cpu_m": SCA_CPU, "memory_gib": 8, "work_gib": 40}, rows=rows)
    return 0 if state == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
