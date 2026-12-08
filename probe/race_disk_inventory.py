"""Read only ARC occupancy, eligible nodes, and kubelet filesystem summary."""
import importlib.util
import json
import os
import re
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

spec = importlib.util.spec_from_file_location("cap", "capacity-reader/scripts/coverage_cs_capacity.py")
cap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cap)
cap.SNAPSHOT_SECONDS = 100
cap.KUBE_READ_SECONDS = 15
cap.KUBECONFIG_PARSE_SECONDS = 12
site = os.environ["PROBE_SITE"].lower()
config = os.environ.pop("PROBE_CONFIG", "")

with tempfile.TemporaryDirectory(prefix="race-disk-readonly-") as directory:
    get = cap.kube_reader({"kubeconfig": config, "directory": directory})
    pools = get(cap.ARS_PATH, {})
    sets = get(cap.ERS_PATH, {})
    nodes = get(cap.NODES_PATH, {})
    pods = get(cap.PODS_PATH, {"fieldSelector": "status.phase!=Succeeded,status.phase!=Failed"})
    base, ctx, token = cap.kubeconfig_connection(config, directory)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx), cap.NoRedirect())
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    result = []
    names = []
    for pool in pools:
        meta, data = pool["metadata"], pool["spec"]
        name = meta["name"]
        if not re.fullmatch(rf"cs-{site}-(?:large-7c14g|nc-n[0-9]+-v1)", name):
            continue
        template = dict(data["template"]["spec"])
        template.setdefault("nodeSelector", {})
        eligible = []
        for node in nodes:
            node_name = node["metadata"]["name"]
            if not re.fullmatch(r"mo-standard-[0-9]+", node_name):
                continue
            availability, _ = cap.node_availability(node, template)
            if availability is not False:
                eligible.append({"node": node_name, "eligibility": "yes" if availability is True else "scheduler_check"})
                names.append(node_name)
        matching = [p for p in pods if p.get("metadata", {}).get("namespace") == "cicd"
                    and p.get("metadata", {}).get("name", "").startswith(name + "-")
                    and "-runner-" in p["metadata"]["name"] and not p["metadata"].get("deletionTimestamp")]
        active = cap.runner_set(pool, sets)
        result.append({"name": name, "max": data.get("maxRunners"), "phase": pool.get("status", {}).get("phase"),
                       "status_counts": {k: v for k, v in pool.get("status", {}).items() if k in ("currentRunners", "pendingRunners", "runningRunners", "failedRunners")},
                       "desired": active.get("spec", {}).get("replicas") if active else None,
                       "pod_count_by_name": len(matching),
                       "pods": [{"phase": p.get("status", {}).get("phase"), "node": p.get("spec", {}).get("nodeName")} for p in matching],
                       "candidates": eligible})
    disks = []
    for name in sorted(set(names)):
        try:
            req = urllib.request.Request(f"{base}/api/v1/nodes/{name}/proxy/stats/summary", headers=headers)
            with opener.open(req, timeout=10) as response:
                payload = json.load(response)
            node_data = payload.get("node", {})
            fs = node_data.get("fs", {})
            runtime = node_data.get("runtime", {})
            imagefs = runtime.get("imageFs", {})
            disks.append({"node": name, "state": "ok", "time": fs.get("time"),
                          "nodefs_available_gib": round(fs["availableBytes"] / cap.GIB, 2) if "availableBytes" in fs else None,
                          "nodefs_capacity_gib": round(fs["capacityBytes"] / cap.GIB, 2) if "capacityBytes" in fs else None,
                          "imagefs_available_gib": round(imagefs["availableBytes"] / cap.GIB, 2) if "availableBytes" in imagefs else None})
        except Exception as exc:
            disks.append({"node": name, "state": "unavailable", "reason": type(exc).__name__, "http_status": getattr(exc, "code", None)})
    print("RACE_DISK_INVENTORY " + json.dumps({"site": site.upper(), "captured_at": int(time.time()), "pools": result, "disks": disks}, separators=(",", ":")))
