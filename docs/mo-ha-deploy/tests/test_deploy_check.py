"""Exercise the deployment check CLI with isolated cluster status commands."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


DEPLOY_SCRIPT = Path(__file__).resolve().parents[1] / "mo-ha-deploy.sh"
TEST_BASH = os.environ.get("TEST_BASH") or shutil.which("bash") or "/bin/bash"
HEALTHY_STATUS = """Cluster name: mo
Node List:
  * Online: [ node1 node2 ]
Full List of Resources:
  * Clone Set: p_drbd-clone [p_drbd] (promotable):
    * Promoted: [ node2 ]
    * Unpromoted: [ node1 ]
  * p_fs (ocf:heartbeat:Filesystem): Started node2
Daemon Status:
  pacemaker: active/enabled
"""
NO_FAILURES = "[PASS] 无 Failed Actions"
UNKNOWN_STATUS = "[FAIL] 不能确认 Failed Actions"
HEALTHY_DRBD = """mo role:Primary
  disk:UpToDate
    replication:Established peer-disk:UpToDate
"""
SYNCING_DRBD = HEALTHY_DRBD.replace(
    "Established peer-disk:UpToDate", "SyncSource peer-disk:Inconsistent done:50.00"
)
HEALTHY_FENCES = """  * fence_node2 (stonith:fence_ipmilan): Started node1
  * fence_node1 (stonith:fence_ipmilan): Started node2
"""

PCS = """#!/bin/sh
case "$*" in
    'status xml') cat pcs.xml ;;
    status)
        count=0
        if [ -f pcs-status-count ]; then read -r count < pcs-status-count; fi
        count=$((count + 1))
        printf '%s\n' "$count" > pcs-status-count
        if [ ! -f pcs-text-queried ]; then
            touch pcs-text-queried
            printf '%s' "$PCS_TEXT"
            printf '%s' "$PCS_STDERR" >&2
            exit "$PCS_EXIT"
        fi
        if [ -n "$PCS_STATUS_TIMEOUTS" ]; then
            n=0
            if [ -f pcs-timeouts ]; then read -r n < pcs-timeouts; fi
            n=$((n + 1))
            printf '%s\n' "$n" > pcs-timeouts
            if [ "$n" -le "$PCS_STATUS_TIMEOUTS" ]; then exit 124; fi
        fi
        if [ "$HANG_QUERY" = pcs ] && [ ! -f pcs-hung ]; then
            touch pcs-hung
            /bin/sleep 3
        fi
        if [ -n "$ALTERNATE_STATUS" ]; then
            if [ -f odd-status ]; then
                rm -f odd-status
                printf '%s' "$ALTERNATE_STATUS"
                exit 0
            fi
            touch odd-status
        fi
        printf '%s' "$HEALTHY_STATUS"
        ;;
    'stonith status') cat fence-status ;;
    'stonith config') cat fence-config ;;
    *) exit 99 ;;
esac
"""


class DeployCheckTest(unittest.TestCase):
    def run_check(
        self, status, *, xml="", stderr="", exit_code=0, volume="fixture-drbd",
        resource_status=HEALTHY_STATUS, fence_status=HEALTHY_FENCES,
        fence_config="pcmk_host_list=node1;node2",
        node1_devices="fence_node1", node2_devices="fence_node2",
        drbd_status=HEALTHY_DRBD, first_drbd_status="",
        check_mo=False, vip="", drbd_samples=(), hang_query="", stall_timeout="1",
        alternate_status="", crm_exit=0, mo_bind_ip="", tcp_timeout_once=False,
        pcs_timeouts=0,
    ):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pcs.xml").write_text(xml)
            (root / "fence-status").write_text(fence_status)
            (root / "fence-config").write_text(fence_config)
            (root / "regular-file").touch()
            for index, sample in enumerate(drbd_samples, 1):
                (root / f"sample-{index}").write_text(sample)
            # Model one block device without mknod, root, or access to a host disk.
            # All other file predicates (including missing devices) use Bash itself.
            (root / "bash-env").write_text("""function [ {
    if [[ $1 == -b && $2 == "$FIXTURE_BLOCK" ]]; then return 0; fi
    builtin [ "$@"
}
function sleep {
    SECONDS=$((SECONDS + $1))
}
""")
            stubs = {
                "drbdadm": """#!/bin/sh
if [ "$HANG_QUERY" = drbd ]; then /bin/sleep 3; fi
if [ -f sample-1 ]; then
    index=0
    if [ -f sample-index ]; then read -r index < sample-index; fi
    index=$((index + 1))
    echo "$index" > sample-index
    if [ -f "sample-$index" ]; then cat "sample-$index"; exit $?; fi
fi
if [ -n "$DRBD_FIRST" ] && [ ! -f drbd-queried ]; then
    touch drbd-queried
    printf '%s' "$DRBD_FIRST"
else
    printf '%s' "$DRBD_STATUS"
fi
""",
                "pcs": PCS,
                "stonith_admin": """#!/bin/sh
case "$*" in
    '--list=node1 --quiet --timeout=10') printf '%s\n' "$NODE1_DEVICES" ;;
    '--list=node2 --quiet --timeout=10') printf '%s\n' "$NODE2_DEVICES" ;;
    *) exit 99 ;;
esac
""",
                "corosync-quorumtool": "#!/bin/sh\necho 'Quorate: Yes'\n",
                "crm_attribute": """#!/bin/sh
if [ "$HANG_QUERY" = crm ]; then /bin/sleep 3; fi
exit "$CRM_EXIT"
""",
            }
            if tcp_timeout_once:
                stubs["bash"] = """#!/bin/sh
if [ "$4" = 192.0.2.20 ]; then
    count=0
    if [ -f tcp-count ]; then read -r count < tcp-count; fi
    count=$((count + 1))
    echo "$count" > tcp-count
    if [ "$count" -gt 1 ]; then exit 0; fi
    exit 124
fi
exit 1
"""
            timeout = shutil.which("timeout") or shutil.which("gtimeout")
            if timeout:
                (root / "timeout").symlink_to(timeout)
            else:
                # Linux uses GNU timeout. This fixture enforces the same deadline on macOS.
                stubs["timeout"] = f"""#!{sys.executable}
import os
import signal
import subprocess
import sys

assert sys.argv[1:3] == ["-k", "1"]
child = subprocess.Popen(sys.argv[4:], start_new_session=True)
try:
    sys.exit(child.wait(timeout=float(sys.argv[3])))
except subprocess.TimeoutExpired:
    os.killpg(child.pid, signal.SIGKILL)
    child.wait()
    sys.exit(124)
"""
            for name, script in stubs.items():
                path = root / name
                path.write_text(script)
                path.chmod(0o700)
            completed = subprocess.run(
                [TEST_BASH, str(DEPLOY_SCRIPT), "--self", "node2", "--peer", "node1",
                 "--stages", "check", "--no-open-ports", "--yes",
                 *([] if check_mo else ["--no-mo"])],
                cwd=root,
                env={
                    "PATH": f"{root}:/usr/bin:/bin",
                    "FIXTURE_BLOCK": str(root / "fixture-drbd"),
                    "BASH_ENV": str(root / "bash-env"),
                    "DRBD_VOLUME": str(root / volume),
                    "PCS_TEXT": status,
                    "PCS_STDERR": stderr,
                    "PCS_EXIT": str(exit_code),
                    "HEALTHY_STATUS": resource_status,
                    "ALTERNATE_STATUS": alternate_status,
                    "NODE1_DEVICES": node1_devices,
                    "NODE2_DEVICES": node2_devices,
                    "DRBD_STATUS": drbd_status,
                    "DRBD_FIRST": first_drbd_status,
                    "DRBD_SYNC_INTERVAL": "1",
                    "DRBD_SYNC_STALL_TIMEOUT": stall_timeout,
                    "CHECK_QUERY_TIMEOUT": "1" if hang_query else "10",
                    "HANG_QUERY": hang_query,
                    "CRM_EXIT": str(crm_exit),
                    "MO_BIND_IP": mo_bind_ip,
                    "MO_PORT": "0",
                    "CHECK_MO_WAIT": "0",
                    "CHECK_SETTLE_SEC": "0",
                    "VIP": vip,
                    "PCS_STATUS_TIMEOUTS": str(pcs_timeouts) if pcs_timeouts else "",
                },
                capture_output=True,
                encoding="utf-8",
                timeout=10,
            )
            count_path = root / "pcs-status-count"
            completed.pcs_status_calls = int(count_path.read_text()) if count_path.exists() else 0
            return completed

    def assert_failed(self, result, reason):
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(reason, result.stdout)
        self.assertNotIn(NO_FAILURES, result.stdout)
        self.assertIn("PASS=8 WARN=0 FAIL=1", result.stdout)

    def test_empty_or_unrecognized_status_fails(self):
        for status in ("", "  \n\t", "fixture unrecognized status", "Cluster name: mo\n"):
            with self.subTest(status=status):
                self.assert_failed(self.run_check(status), UNKNOWN_STATUS)

    def test_truncated_status_fails(self):
        for partial in (
            HEALTHY_STATUS.partition("Full List of Resources:")[0] + "Full List of Resources:",
            HEALTHY_STATUS.partition("Daemon Status:")[0],
            "Cluster name: mo\nFull List of Resources:\nDaemon Status:\n",
        ):
            with self.subTest(partial=partial):
                self.assert_failed(self.run_check(partial), UNKNOWN_STATUS)

    def test_large_xml_failure_is_not_lost(self):
        resources = '<resource id="p_mo"/>\n' * 50000
        xml = f'<crm_mon><resources>\n{resources}</resources><failures><failure op="monitor"/></failures></crm_mon>'
        result = self.run_check(HEALTHY_STATUS, xml=xml)
        self.assert_failed(result, "[FAIL] 存在 1 条 Failed Resource Actions")

    def test_invalid_drbd_volume_fails(self):
        for volume in ("missing-drbd", "regular-file"):
            with self.subTest(volume=volume):
                result = self.run_check(HEALTHY_STATUS, volume=volume)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn("[FAIL] DRBD 逻辑卷", result.stdout)
                self.assertIn(NO_FAILURES, result.stdout)
                self.assertNotIn("[PASS] DRBD 两侧数据已一致", result.stdout)
                self.assertIn("PASS=8 WARN=0 FAIL=1", result.stdout)

    def test_status_must_come_from_stdout(self):
        result = self.run_check("", stderr=HEALTHY_STATUS)
        self.assert_failed(result, UNKNOWN_STATUS)

    def test_xml_without_failures_still_needs_recognizable_text(self):
        result = self.run_check("", xml="<crm_mon><failures/></crm_mon>")
        self.assert_failed(result, UNKNOWN_STATUS)

    def test_recognized_status_without_failures_passes(self):
        for status in (
            HEALTHY_STATUS,
            HEALTHY_STATUS.replace("Full List of Resources", "Full list of resources"),
            "Cluster name: mo\nFull list of resources:\np_fs (ocf::heartbeat:Filesystem): Started node2\nDaemon Status:\n",
            "Cluster name: mo\nOnline: [ node1 node2 ]\nNo resources\nDaemon Status:\n  pacemaker: active/enabled\n",
        ):
            with self.subTest(status=status):
                result = self.run_check(status)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(NO_FAILURES, result.stdout)
                self.assertIn("PASS=9 WARN=0 FAIL=0", result.stdout)

    def test_reported_failures_still_fail(self):
        for heading in ("Failed Actions", "Failed Resource Actions", "Failed Fencing Actions"):
            with self.subTest(heading=heading):
                expected = heading if heading != "Failed Actions" else "Failed Resource Actions"
                result = self.run_check(f"{HEALTHY_STATUS}\n{heading}:\n  * failed operation\n")
                self.assert_failed(result, f"[FAIL] 存在 {expected}")

        result = self.run_check(
            HEALTHY_STATUS, xml='<crm_mon><failures><failure op="monitor"/></failures></crm_mon>'
        )
        self.assert_failed(result, "[FAIL] 存在 1 条 Failed Resource Actions")

    def test_nonzero_status_still_fails(self):
        result = self.run_check(HEALTHY_STATUS, exit_code=2)
        self.assert_failed(result, f"{UNKNOWN_STATUS}：pcs status 退出码 2")

    def test_cluster_property_query_errors_do_not_use_healthy_defaults(self):
        result = self.run_check(HEALTHY_STATUS, crm_exit=2)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] stonith-enabled 查询失败或超时", result.stdout)
        self.assertIn("[FAIL] no-quorum-policy 查询失败或超时", result.stdout)
        self.assertNotIn("[PASS] stonith-enabled=true", result.stdout)

    def test_fencing_requires_started_device_for_each_target(self):
        stopped = HEALTHY_FENCES.replace("Started node2", "Stopped")
        result = self.run_check(HEALTHY_STATUS, fence_status=stopped)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] 节点 node1 没有可用的 fencing 设备", result.stdout)
        self.assertNotIn("[FAIL] 节点 node2", result.stdout)

    def test_fencing_mapping_does_not_count_device_side_identifier(self):
        result = self.run_check(
            HEALTHY_STATUS, fence_config='pcmk_host_map="node2:node1"', node1_devices=""
        )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] 节点 node1 没有可用的 fencing 设备", result.stdout)

    def test_sbd_covers_both_nodes_without_static_mapping(self):
        result = self.run_check(
            HEALTHY_STATUS, fence_status="  * fence_mo (stonith:external/sbd): Started node2\n",
            fence_config="pcmk_delay_max=15s", node1_devices="fence_mo", node2_devices="fence_mo",
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("WARN=0 FAIL=0", result.stdout)

    def test_stopped_deployment_resources_fail_even_with_similar_names(self):
        status = HEALTHY_STATUS.replace("Promoted: [ node2 ]", "Unpromoted: [ node2 ]")
        status = status.replace("Started node2", "Stopped")
        status = status.replace(
            "Daemon Status:", "  * p_fs_history (ocf:heartbeat:Dummy): Started node2\nDaemon Status:"
        )
        result = self.run_check(status, resource_status=status)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] DRBD 未确认唯一 Promoted 节点", result.stdout)
        self.assertIn("[FAIL] p_fs 未 Started", result.stdout)

    def test_drbd_requires_exactly_one_promoted_node_in_its_clone(self):
        for replacement in (
            "Promoted: [ node1 node2 ]",
            "Unpromoted: [ node1 node2 ]\n  * Clone Set: p_other-clone [p_other]:\n"
            "    * Promoted: [ node2 ]",
        ):
            with self.subTest(replacement=replacement):
                status = HEALTHY_STATUS.replace("Promoted: [ node2 ]", replacement)
                result = self.run_check(status, resource_status=status)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn("[FAIL] DRBD 未确认唯一 Promoted 节点", result.stdout)
        legacy = HEALTHY_STATUS.replace("Promoted:", "Masters:").replace("Unpromoted:", "Slaves:")
        legacy = legacy.replace("  * ", "  ")
        result = self.run_check(legacy, resource_status=legacy)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_configured_matrixone_and_vip_must_start(self):
        status = HEALTHY_STATUS.replace(
            "Daemon Status:",
            "  * p_mo (ocf:matrixone:docker-compose): Stopped\n"
            "  * p_vip (ocf:heartbeat:IPaddr2): Stopped\nDaemon Status:",
        )
        result = self.run_check(
            status, resource_status=status, check_mo=True, vip="192.0.2.10/24",
        )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] p_mo 未 Started", result.stdout)
        self.assertIn("[FAIL] VIP 资源 p_vip 未 Started", result.stdout)

    def test_transient_tcp_timeout_retries_primary_address(self):
        status = HEALTHY_STATUS.replace(
            "Daemon Status:",
            "  * p_mo (ocf:matrixone:docker-compose): Started node2\nDaemon Status:",
        )
        result = self.run_check(
            status, resource_status=status, check_mo=True,
            mo_bind_ip="192.0.2.20", tcp_timeout_once=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("[PASS] MO 客户端端口 192.0.2.20:0 已监听", result.stdout)
        self.assertNotIn("MO 客户端端口 192.0.2.20:0 未监听", result.stdout)

    def test_stalled_or_paused_drbd_sync_fails(self):
        for state in (SYNCING_DRBD, SYNCING_DRBD.replace("SyncSource", "PausedSyncS")):
            with self.subTest(state=state):
                result = self.run_check(HEALTHY_STATUS, drbd_status=state)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn("[FAIL] DRBD 同步超过 1 秒没有进展", result.stdout)
                self.assertNotIn("部署检查通过", result.stdout)

    def test_resync_can_finish_and_pass(self):
        result = self.run_check(HEALTHY_STATUS, first_drbd_status=SYNCING_DRBD)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("[SYNC] DRBD 同步进度 50.00%", result.stdout)
        self.assertIn("[PASS] DRBD 两侧数据已一致", result.stdout)

    def test_resource_placement_is_checked_against_promoted_node(self):
        for report in (
            HEALTHY_STATUS.replace("p_fs (ocf:heartbeat:Filesystem): Started node2",
                                   "p_fs (ocf:heartbeat:Filesystem): Started node1"),
            HEALTHY_STATUS.replace("Promoted: [ node2 ]", "Promoted: [ node3 ]"),
        ):
            with self.subTest(report=report):
                result = self.run_check(report, resource_status=report)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertNotIn("部署检查通过", result.stdout)

        standby = HEALTHY_STATUS.replace("Promoted: [ node2 ]", "Promoted: [ node1 ]")
        standby = standby.replace("Unpromoted: [ node1 ]", "Unpromoted: [ node2 ]")
        standby = standby.replace("Started node2", "Started node1")
        result = self.run_check(standby, resource_status=standby)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_maintenance_and_unmanaged_resources_fail(self):
        for report in (
            HEALTHY_STATUS.replace("Node List:", "*** Resource management is DISABLED ***\nNode List:"),
            HEALTHY_STATUS.replace("Started node2", "Started node2 (unmanaged)"),
            HEALTHY_STATUS.replace("(promotable):", "(promotable, unmanaged):"),
        ):
            with self.subTest(report=report):
                result = self.run_check(report, resource_status=report)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertRegex(result.stdout, r"\[FAIL\].*(?:维护模式|未受 Pacemaker 管理)")

    def test_alternating_snapshots_each_with_split_resources_do_not_pass(self):
        first = HEALTHY_STATUS.replace("Started node2", "Started node1")
        second = HEALTHY_STATUS.replace("Promoted: [ node2 ]", "Promoted: [ node1 ]")
        result = self.run_check(first, resource_status=first, alternate_status=second)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("不在同一侧", result.stdout)

    def test_configured_matrixone_and_vip_must_share_the_promoted_node(self):
        status = HEALTHY_STATUS.replace(
            "Daemon Status:",
            "  * p_mo (ocf:matrixone:docker-compose): Started node1\n"
            "  * p_vip (ocf:heartbeat:IPaddr2): Started node1\nDaemon Status:",
        )
        result = self.run_check(status, resource_status=status, check_mo=True, vip="192.0.2.10/24")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] p_mo 与 DRBD Promoted 节点 node2 不在同一侧", result.stdout)
        self.assertIn("[FAIL] VIP 资源 p_vip 与 DRBD Promoted 节点 node2 不在同一侧", result.stdout)

    def test_oscillating_drbd_progress_stalls(self):
        lower = SYNCING_DRBD.replace("50.00", "49.99")
        for first, second in (
            (SYNCING_DRBD, lower),
            (SYNCING_DRBD + " oos:100", SYNCING_DRBD + " oos:101"),
        ):
            with self.subTest(first=first, second=second):
                result = self.run_check(
                    HEALTHY_STATUS, drbd_samples=(first, second) * 3, stall_timeout="2"
                )
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn("[FAIL] DRBD 同步超过 2 秒没有进展", result.stdout)

    def test_new_best_drbd_progress_extends_wait(self):
        result = self.run_check(
            HEALTHY_STATUS, stall_timeout="2",
            drbd_samples=tuple(SYNCING_DRBD + f" oos:{n}" for n in (100, 99, 98, 97)),
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("[PASS] DRBD 两侧数据已一致", result.stdout)

    def test_offline_peer_is_not_ha_ready(self):
        offline = HEALTHY_STATUS.replace(
            "  * Online: [ node1 node2 ]",
            "  * Online: [ node2 ]\n  * OFFLINE: [ node1 ]",
        ).replace("    * Unpromoted: [ node1 ]", "    * Stopped: [ node1 ]")
        listed = HEALTHY_STATUS.replace(
            "  * Online: [ node1 node2 ]",
            "  * Online: [ node2 ]\n  * OFFLINE: [ node1 ]",
        )
        for status in (offline, listed):
            with self.subTest(status=status):
                result = self.run_check(status, resource_status=status)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn("[PASS] DRBD 两侧数据已一致", result.stdout)
                self.assertIn("配置节点 node2 与 node1 必须同时 Online", result.stdout)
                self.assertNotIn("部署检查通过", result.stdout)

    def test_online_nodes_without_managed_standby_are_not_ha_ready(self):
        status = HEALTHY_STATUS.replace("    * Unpromoted: [ node1 ]", "    * Stopped: [ node1 ]")
        result = self.run_check(status, resource_status=status)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] DRBD 备端未处于受管的 Unpromoted/Slave 状态", result.stdout)
        self.assertNotIn("必须同时 Online", result.stdout)
        self.assertNotIn("部署检查通过", result.stdout)

    def test_unrecognized_readiness_snapshot_fails_closed(self):
        malformed = """Cluster name: mo
Node List:
  * Online: [ node1 node2 ]
Clone Set: p_drbd-clone [p_drbd] (promotable):
  * Promoted: [ node2 ]
  * Unpromoted: [ node1 ]
  * p_fs (ocf:heartbeat:Filesystem): Started node2
Daemon Status:
  pacemaker: active/enabled
"""
        self.assert_failed(self.run_check(malformed), UNKNOWN_STATUS)
        result = self.run_check(HEALTHY_STATUS, resource_status=malformed)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(NO_FAILURES, result.stdout)
        self.assertIn("[FAIL] 不能确认 PCS 资源状态", result.stdout)
        self.assertNotIn("部署检查通过", result.stdout)

    def test_readiness_query_timeout_is_retried(self):
        result = self.run_check(HEALTHY_STATUS, hang_query="pcs")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("部署检查通过", result.stdout)
        self.assertNotIn("PCS 资源状态查询超时", result.stdout)
        self.assertGreaterEqual(result.pcs_status_calls, 3)

    def test_repeated_readiness_timeout_stops_at_deadline(self):
        result = self.run_check(HEALTHY_STATUS, pcs_timeouts=1000)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] PCS 资源状态查询超时", result.stdout)
        self.assertNotIn("部署检查通过", result.stdout)
        self.assertGreaterEqual(result.pcs_status_calls, 5)

    def test_unmanaged_filesystem_fails_without_waiting(self):
        status = HEALTHY_STATUS.replace("Started node2", "Started node2 (unmanaged)")
        result = self.run_check(status, resource_status=status)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] p_fs 未受 Pacemaker 管理", result.stdout)
        self.assertNotIn("部署检查通过", result.stdout)
        self.assertLessEqual(result.pcs_status_calls, 3)

    def test_hung_status_queries_fail_with_summary(self):
        for query in ("drbd", "crm"):
            with self.subTest(query=query):
                result = self.run_check(HEALTHY_STATUS, hang_query=query)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                expected = "查询失败或超时" if query == "crm" else "查询超时"
                self.assertIn(expected, result.stdout)
                self.assertIn("FAIL=", result.stdout)


if __name__ == "__main__":
    unittest.main()
