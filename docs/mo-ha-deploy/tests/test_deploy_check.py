"""Exercise the deployment check CLI with isolated cluster status commands."""

from pathlib import Path
import subprocess
import tempfile
import unittest


DEPLOY_SCRIPT = Path(__file__).resolve().parents[1] / "mo-ha-deploy.sh"
HEALTHY_STATUS = """Cluster name: mo
Node List:
  * Online: [ node1 node2 ]
Full List of Resources:
  * Promoted: [ node2 ]
  * p_fs (ocf:heartbeat:Filesystem): Started node2
Daemon Status:
  pacemaker: active/enabled
"""
NO_FAILURES = "[PASS] 无 Failed Actions"
UNKNOWN_STATUS = "[FAIL] 不能确认 Failed Actions"

PCS = """#!/bin/sh
case "$*" in
    'status xml') cat pcs.xml ;;
    status)
        if [ ! -f pcs-text-queried ]; then
            touch pcs-text-queried
            printf '%s' "$PCS_TEXT"
            printf '%s' "$PCS_STDERR" >&2
            exit "$PCS_EXIT"
        fi
        printf '%s' "$HEALTHY_STATUS"
        ;;
    'stonith status') echo 'fence (stonith:fixture): Started node2' ;;
    'stonith config') echo 'pcmk_host_list=node1;node2' ;;
    *) exit 99 ;;
esac
"""


class DeployCheckTest(unittest.TestCase):
    def run_check(self, status, *, xml="", stderr="", exit_code=0, volume="fixture-drbd"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pcs.xml").write_text(xml)
            (root / "regular-file").touch()
            # Model one block device without mknod, root, or access to a host disk.
            # All other file predicates (including missing devices) use Bash itself.
            (root / "bash-env").write_text("""function [ {
    if [[ $1 == -b && $2 == "$FIXTURE_BLOCK" ]]; then return 0; fi
    builtin [ "$@"
}
""")
            stubs = {
                "drbdadm": "#!/bin/sh\necho 'mo role:Primary\n  disk:UpToDate\n    replication:Established peer-disk:UpToDate'\n",
                "pcs": PCS,
                "corosync-quorumtool": "#!/bin/sh\necho 'Quorate: Yes'\n",
                "crm_attribute": "#!/bin/sh\nexit 0\n",
                "sleep": "#!/bin/sh\nexit 99\n",
            }
            for name, script in stubs.items():
                path = root / name
                path.write_text(script)
                path.chmod(0o700)
            return subprocess.run(
                ["bash", str(DEPLOY_SCRIPT), "--self", "node2", "--peer", "node1",
                 "--stages", "check", "--no-mo", "--no-open-ports", "--yes"],
                cwd=root,
                env={
                    "PATH": f"{root}:/usr/bin:/bin",
                    "FIXTURE_BLOCK": str(root / "fixture-drbd"),
                    "BASH_ENV": str(root / "bash-env"),
                    "DRBD_VOLUME": str(root / volume),
                    "PCS_TEXT": status,
                    "PCS_STDERR": stderr,
                    "PCS_EXIT": str(exit_code),
                    "HEALTHY_STATUS": HEALTHY_STATUS,
                },
                capture_output=True,
                encoding="utf-8",
                timeout=10,
            )

    def assert_failed(self, result, reason):
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(reason, result.stdout)
        self.assertNotIn(NO_FAILURES, result.stdout)
        self.assertIn("PASS=9 WARN=0 FAIL=1", result.stdout)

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
                self.assertIn("PASS=9 WARN=0 FAIL=1", result.stdout)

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
                self.assertIn("PASS=10 WARN=0 FAIL=0", result.stdout)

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


if __name__ == "__main__":
    unittest.main()
